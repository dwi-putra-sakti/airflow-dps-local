"""
prefect_flows/flow_daily_stock.py
Pengganti `dags_opt/dag_daily_stock.py` untuk Prefect 3.x.

Menjalankan sinkronisasi stok toko real-time (`trxrt_pb` -> `stock_daily.parquet`)
setiap 2 menit pada jam operasional (07:00 - 21:00 WIB) dengan fitur:
- Smart Change Detection: Hanya menarik seluruh tabel jika COUNT(*) atau SUM(fn_stock) berubah.
- Memory Cleanup (`gc.collect()`) & Monitoring otomatis.
"""
import sys
from pathlib import Path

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


@light_task(
    name="sync_daily_stock",
    description="Sinkronisasi stok real-time dari trxrt_pb ke Parquet jika ada perubahan data.",
    retries=1,
    retry_delay_seconds=30,
)
def task_sync_daily_stock(force: bool = False) -> str:
    logger = get_flow_logger()
    from src_opt.pipelines.stock_pipeline import run_stock_daily

    result = run_stock_daily(force=force, skip_on_no_change=True)
    if result is False or result == "SKIPPED":
        logger.info("Tidak ada perubahan pada sumber data (trxrt_pb). Sinkronisasi di-skip untuk hemat RAM & I/O.")
        return "SKIPPED (No change in trxrt_pb)"
    logger.info(f"Sinkronisasi stok harian selesai: {result}")
    return f"PROCESSED ({result})"


@light_flow(
    name="opt-daily-stock-sync",
    description="High-frequency real-time stock synchronization dengan smart change detection.",
    log_prints=True,
)
def flow_daily_stock(force: bool = False):
    monitor = FlowMonitor("opt-daily-stock-sync", schedule_cron="*/2 7-21 * * *")
    try:
        res = monitor.run_step("sync_daily_stock", task_sync_daily_stock, force=force)
        return monitor.finish(notes=str(res))
    except Exception as exc:
        monitor.finish(status="FAILED", notes=str(exc))
        raise


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Prefect Flow: Daily Stock Sync")
    parser.add_argument("--force", action="store_true", help="Paksa update meskipun tidak ada perubahan di DB")
    parser.add_argument("--serve", action="store_true", help="Serve flow dengan jadwal Cron */2 7-21 * * *")
    args = parser.parse_args()

    if args.serve:
        flow_daily_stock.serve(
            name="opt-daily-stock-deployment",
            schedule=CronSchedule(cron="*/2 7-21 * * *", timezone="Asia/Jakarta"),
            tags=["stock", "real-time", "optimized"],
        )
    else:
        flow_daily_stock(force=args.force)

