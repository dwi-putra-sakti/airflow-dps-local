"""
prefect_flows/flow_sales_thru.py
Pengganti `dags/sales_thru.py` untuk Prefect 3.x (100% identik dengan fungsi `src/main.py` di Airflow).

Menjalankan ETL Sales Thru harian secara berurutan setiap pukul 06:20 WIB:
1. sales_to_sql (2026)
2. sales_bazar (tetap jalan walaupun step 1 gagal / ALL_DONE)
3. sales_consinetto (tetap jalan walaupun step sebelumnya gagal / ALL_DONE)
4. get_last_three_months_including_current ('parquet')
5. stock_and_sales (2026, 2026, 'parquet')
6. count_artikel
7. sales_ptsbz
8. sales_mp
"""
import sys
from pathlib import Path
from typing import Optional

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


@light_task(name="sales_to_sql", retries=1, retry_delay_seconds=60)
def t_sales_to_sql(year: int = 2026):
    from main import sales_to_sql
    sales_to_sql(year)
    return f"OK ({year})"


@light_task(name="sales_bazar", retries=1, retry_delay_seconds=60)
def t_sales_bazar():
    from main import sales_bazar
    sales_bazar()
    return "OK"


@light_task(name="sales_consinetto", retries=1, retry_delay_seconds=60)
def t_sales_consinetto():
    from main import sales_consinetto
    sales_consinetto()
    return "OK"


@light_task(name="get_last_three_months_stock", retries=1, retry_delay_seconds=60)
def t_stock_monthly(typefile: str = "parquet"):
    from main import get_last_three_months_including_current
    get_last_three_months_including_current(typefile)
    return f"OK ({typefile})"


@light_task(name="stock_and_sales", retries=1, retry_delay_seconds=60)
def t_stock_and_sales(start_year: int = 2026, end_year: int = 2026, typefile: str = "parquet"):
    from main import stock_and_sales
    stock_and_sales(start_year, end_year, typefile)
    return f"OK ({start_year}-{end_year})"


@light_task(name="count_artikel", retries=1, retry_delay_seconds=60)
def t_count_artikel():
    from main import count_artikel
    count_artikel()
    return "OK"


@light_task(name="sales_ptsbz", retries=1, retry_delay_seconds=60)
def t_sales_ptsbz():
    from main import sales_ptsbz
    sales_ptsbz()
    return "OK"


@light_task(name="sales_mp", retries=1, retry_delay_seconds=60)
def t_sales_mp():
    from main import sales_mp
    sales_mp()
    return "OK"


@light_flow(
    name="sales-thru-pipeline",
    description="ETL Harian Sales Thru, Stock Rolling 3 Bulan, Bazar, Consinetto, PTS, dan Marketplace.",
    log_prints=True,
)
def flow_sales_thru(year: int = 2026, only_task: Optional[str] = None, start_from: Optional[str] = None):
    logger = get_flow_logger()
    monitor = FlowMonitor("sales-thru-pipeline", schedule_cron="20 6 * * *")
    errors = []

    steps = [
        ("sales_to_sql", t_sales_to_sql, {"year": year}, True),
        ("sales_bazar", t_sales_bazar, {}, True),
        ("sales_consinetto", t_sales_consinetto, {}, False),
        ("get_last_three_months_stock", t_stock_monthly, {"typefile": "parquet"}, False),
        ("stock_and_sales", t_stock_and_sales, {"start_year": year, "end_year": year, "typefile": "parquet"}, False),
        ("count_artikel", t_count_artikel, {}, False),
        ("sales_ptsbz", t_sales_ptsbz, {}, False),
        ("sales_mp", t_sales_mp, {}, False),
    ]

    started = start_from is None
    for name, fn, kw, allow_continue_on_error in steps:
        if not started:
            if name == start_from:
                started = True
            else:
                continue
        if only_task and name != only_task:
            continue
        try:
            monitor.run_step(name, fn, **kw)
        except Exception as exc:
            errors.append(f"{name}: {exc}")
            if allow_continue_on_error and not only_task:
                logger.error(f"{name} mengalami error (lanjut ke step berikutnya sesuai ALL_DONE): {exc}")
            else:
                monitor.finish(status="FAILED", notes="; ".join(errors))
                raise

    if errors:
        return monitor.finish(status="FAILED", notes="; ".join(errors))
    return monitor.finish(
        notes=f"only={only_task}" if only_task else (f"start_from={start_from}" if start_from else "All 8 sales_thru tasks completed")
    )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Prefect Flow: Sales Thru Pipeline")
    parser.add_argument("--year", type=int, default=2026, help="Tahun target pemrosesan (default: 2026)")
    parser.add_argument("--only", type=str, default=None, help="Jalankan hanya 1 task tertentu")
    parser.add_argument("--start-from", type=str, default=None, help="Lanjutkan mulai dari task tertentu")
    parser.add_argument("--serve", action="store_true", help="Serve flow dengan jadwal Cron 20 6 * * *")
    args = parser.parse_args()

    if args.serve:
        from prefect.client.schemas.schedules import CronSchedule

        flow_sales_thru.serve(
            name="sales-thru-deployment",
            schedule=CronSchedule(cron="20 6 * * *", timezone="Asia/Jakarta"),
            tags=["sales", "stock", "etl"],
        )
    else:
        flow_sales_thru(year=args.year, only_task=args.only, start_from=args.start_from)
