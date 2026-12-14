"""
prefect_flows/flow_local_report_excel.py
Pengganti `dags/Local_report_excel.py` untuk Prefect 3.x (100% identik dengan fungsi `src/main.py` di Airflow).

Menghasilkan 14 laporan Excel ke jaringan SMB secara berurutan setiap pukul 07:20 WIB
dengan manajemen memori ketat (`gc.collect()` otomatis di setiap jeda task &
streaming `constant_memory: True` pada file Excel berukuran besar), serta
proteksi `PermissionError` jika file Excel sedang dibuka oleh user lain di jaringan SMB:
 1. ost_ob
 2. ost_do
 3. stock_borken_aging
 4. master_gudang
 5. mini_consigment_sales (2026)
 6. fstok_gudang
 7. md_artikel_size2
 8. summary_stock_artikel
 9. penjualan_by_table (2026)
10. md_status_artikel
11. md_artikel_size_26 (Streaming constant_memory)
12. stock_by_artikel
13. artikel_size_value_26 (Streaming constant_memory)
14. export_tracking_do (DO belum receive + Tgl Buat DO -> Data Tracking Sementara)
"""
import os
import sys
from pathlib import Path
from typing import Optional

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for p in [str(PROJECT_ROOT), str(PROJECT_ROOT / "src"), str(PROJECT_ROOT / "src_opt")]:
    if p not in sys.path:
        sys.path.insert(0, p)

from prefect_flows.monitor import (
    FlowMonitor,
    configure_prefect_runtime,
    get_flow_logger,
    light_flow,
    light_task,
)

configure_prefect_runtime()

# Proteksi otomatis terhadap PermissionError pada pd.DataFrame.to_excel
# jika file .xlsx di SMB Share sedang dibuka oleh user lain di Microsoft Excel.
_ORIG_TO_EXCEL = pd.DataFrame.to_excel


def _safe_to_excel(self, excel_writer, *args, **kwargs):
    try:
        return _ORIG_TO_EXCEL(self, excel_writer, *args, **kwargs)
    except PermissionError as exc:
        if isinstance(excel_writer, (str, os.PathLike)):
            p = Path(excel_writer)
            fallback_path = p.with_name(f"{p.stem}_NEW{p.suffix}")
            print(
                f"⚠️ [FILE LOCKED] '{p.name}' sedang dibuka oleh user lain di jaringan SMB ({exc}). "
                f"Menyimpan hasil terbaru ke: '{fallback_path.name}'"
            )
            return _ORIG_TO_EXCEL(self, str(fallback_path), *args, **kwargs)
        raise


pd.DataFrame.to_excel = _safe_to_excel


@light_task(name="ost_ob", retries=1, retry_delay_seconds=30)
def t_ost_ob():
    from main import ost_ob
    ost_ob()
    return "OK"


@light_task(name="ost_do", retries=1, retry_delay_seconds=30)
def t_ost_do():
    from main import ost_do
    ost_do()
    return "OK"


@light_task(name="stock_borken_aging", retries=1, retry_delay_seconds=30)
def t_stock_borken_aging():
    from main import stock_borken_aging
    stock_borken_aging()
    return "OK"


@light_task(name="master_gudang", retries=1, retry_delay_seconds=30)
def t_master_gudang():
    from main import master_gudang
    master_gudang()
    return "OK"


@light_task(name="mini_consigment_sales", retries=1, retry_delay_seconds=30)
def t_mini_consigment_sales(year: int = 2026):
    from main import mini_consigment_sales
    mini_consigment_sales(year)
    return f"OK ({year})"


@light_task(name="fstok_gudang", retries=1, retry_delay_seconds=30)
def t_fstok_gudang():
    from main import fstok_gudang
    fstok_gudang()
    return "OK"


@light_task(name="md_artikel_size2", retries=1, retry_delay_seconds=30)
def t_md_artikel_size2():
    from main import md_artikel_size2
    md_artikel_size2()
    return "OK"


@light_task(name="summary_stock_artikel", retries=1, retry_delay_seconds=30)
def t_summary_stock_artikel():
    from main import summary_stock_artikel
    summary_stock_artikel()
    return "OK"


@light_task(name="penjualan_by_table", retries=1, retry_delay_seconds=30)
def t_penjualan_by_table(year: int = 2026):
    from main import penjualan_by_table
    penjualan_by_table(year)
    return f"OK ({year})"


@light_task(name="md_status_artikel", retries=1, retry_delay_seconds=30)
def t_md_status_artikel():
    from main import md_status_artikel
    md_status_artikel()
    return "OK"


@light_task(name="md_artikel_size_26", retries=1, retry_delay_seconds=30)
def t_md_artikel_size_26():
    from main import md_artikel_size_26
    md_artikel_size_26()
    return "OK (constant_memory)"


@light_task(name="stock_by_artikel", retries=1, retry_delay_seconds=30)
def t_stock_by_artikel():
    from main import stock_by_artikel
    stock_by_artikel()
    return "OK"


@light_task(name="artikel_size_value_26", retries=1, retry_delay_seconds=30)
def t_artikel_size_value_26():
    from main import artikel_size_value_26
    artikel_size_value_26()
    return "OK (constant_memory)"


@light_task(name="export_tracking_do", retries=1, retry_delay_seconds=30)
def t_export_tracking_do():
    from main import export_tracking_do
    export_tracking_do()
    return "OK"


@light_flow(
    name="local-report-excel",
    description="Pembuatan laporan Excel harian ke SMB Share dengan optimasi RAM & constant_memory streaming.",
    log_prints=True,
)
def flow_local_report_excel(year: int = 2026, only_task: Optional[str] = None, start_from: Optional[str] = None):
    logger = get_flow_logger()
    monitor = FlowMonitor("local-report-excel", schedule_cron="20 7 * * *")

    steps = [
        ("ost_ob", t_ost_ob, {}),
        ("ost_do", t_ost_do, {}),
        ("stock_borken_aging", t_stock_borken_aging, {}),
        ("master_gudang", t_master_gudang, {}),
        ("mini_consigment_sales", t_mini_consigment_sales, {"year": year}),
        ("fstok_gudang", t_fstok_gudang, {}),
        ("md_artikel_size2", t_md_artikel_size2, {}),
        ("summary_stock_artikel", t_summary_stock_artikel, {}),
        ("penjualan_by_table", t_penjualan_by_table, {"year": year}),
        ("md_status_artikel", t_md_status_artikel, {}),
        ("md_artikel_size_26", t_md_artikel_size_26, {}),
        ("stock_by_artikel", t_stock_by_artikel, {}),
        ("artikel_size_value_26", t_artikel_size_value_26, {}),
        ("export_tracking_do", t_export_tracking_do, {}),
    ]

    started = start_from is None
    errors = []

    for name, fn, kwargs in steps:
        if not started:
            if name == start_from:
                started = True
            else:
                continue
        if only_task and name != only_task:
            continue
        try:
            monitor.run_step(name, fn, **kwargs)
        except Exception as exc:
            errors.append(f"{name}: {exc}")
            if only_task:
                monitor.finish(status="FAILED", notes=str(exc))
                raise
            logger.error(f"Task '{name}' mengalami error ({exc}), melanjutkan ke laporan berikutnya...")

    if errors:
        return monitor.finish(status="FAILED", notes="; ".join(errors))

    return monitor.finish(
        notes=f"only={only_task}" if only_task else (f"start_from={start_from}" if start_from else "All 14 Excel reports completed")
    )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Prefect Flow: Local Report Excel")
    parser.add_argument("--year", type=int, default=2026, help="Tahun laporan (default: 2026)")
    parser.add_argument("--only", type=str, default=None, help="Jalankan hanya 1 task tertentu (misal: artikel_size_value_26)")
    parser.add_argument("--start-from", type=str, default=None, help="Lanjutkan mulai dari task tertentu (misal: fstok_gudang)")
    parser.add_argument("--serve", action="store_true", help="Serve flow dengan jadwal Cron 20 7 * * *")
    args = parser.parse_args()

    if args.serve:
        from prefect.client.schemas.schedules import CronSchedule

        flow_local_report_excel.serve(
            name="local-report-excel-deployment",
            schedule=CronSchedule(cron="20 7 * * *", timezone="Asia/Jakarta"),
            tags=["excel", "report", "smb"],
        )
    else:
        flow_local_report_excel(year=args.year, only_task=args.only, start_from=args.start_from)
