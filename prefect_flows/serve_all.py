"""
prefect_flows/serve_all.py
Master Runner & Unified Scheduler untuk kelima Flow DPS di Prefect 3.x.

Keunggulan dibanding Airflow + Docker/WSL2:
- Menjalankan kelima jadwal (Cron Asia/Jakarta) hanya dalam SATU proses scheduler ringan
  (~25-40 MB RAM saat idle, dibandingkan 6-12 GB RAM pada Docker/WSL2 Airflow).
- Setiap flow dijalankan dalam subprocess terisolasi saat waktunya tiba, sehingga
  begitu flow selesai, 100% RAM Pandas/SQLAlchemy langsung dikembalikan ke Windows OS!
- Mendukung `--only <nama_task>` dan `--start-from <nama_task>` untuk mengulang
  hanya task tertentu yang gagal tanpa mengulang dari awal.
"""
import argparse
import gc
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for p in [str(PROJECT_ROOT), str(PROJECT_ROOT / "src"), str(PROJECT_ROOT / "src_opt")]:
    if p not in sys.path:
        sys.path.insert(0, p)

from prefect_flows.monitor import (
    IS_PREFECT_SERVER_ONLINE,
    configure_prefect_runtime,
    generate_html_dashboard,
    get_process_ram_mb,
    print_cli_report,
)

configure_prefect_runtime()


def _trigger_flow_subprocess(flow_key: str) -> None:
    """Menjalankan flow di subprocess terpisah agar 100% RAM kembali ke OS setelah selesai."""
    script_path = str(Path(__file__).resolve())
    cmd = [sys.executable, script_path, "--run", flow_key, "--quiet-status"]
    try:
        subprocess.run(cmd, cwd=str(PROJECT_ROOT), check=False)
    except Exception as exc:
        print(f"[Scheduler Error] Gagal menjalankan subprocess {flow_key}: {exc}")


def run_lightweight_scheduler() -> None:
    """
    Zero-Server Cron Scheduler untuk menjalankan 5 Flow sesuai jadwal WIB
    tanpa membutuhkan `prefect server start` (sangat hemat RAM).
    """
    print("\n[Prefect DPS] Mode: ZERO-SERVER LIGHTWEIGHT CRON SCHEDULER (Subprocess Memory-Isolated)")
    print(f"[Prefect DPS] Penggunaan RAM Scheduler Idle Saat Ini: {get_process_ram_mb()} MB")
    print("  1. sys-cleanup-metadata  -> 00:00 WIB setiap hari         ('0 0 * * *')")
    print("  2. upsert-data-pipeline  -> 06:10 WIB setiap hari         ('10 6 * * *')")
    print("  3. sales-thru-pipeline   -> 06:20 WIB setiap hari         ('20 6 * * *')")
    print("  4. local-report-excel    -> 07:20 WIB setiap hari         ('20 7 * * *')")
    print("  5. opt-daily-stock-sync  -> Setiap 2 menit (07:00-21:58)  ('*/2 7-21 * * *')")
    print("-" * 88)
    print("Tekan Ctrl+C untuk menghentikan scheduler.\n")

    last_triggered: dict[str, str] = {}

    while True:
        now = datetime.now()
        minute_key = now.strftime("%Y-%m-%d %H:%M")
        h, m = now.hour, now.minute

        # 1. Cleanup Metadata: 00:00
        if h == 0 and m == 0 and last_triggered.get("cleanup") != minute_key:
            last_triggered["cleanup"] = minute_key
            _trigger_flow_subprocess("cleanup")
            gc.collect()

        # 2. Upsert Data: 06:10
        if h == 6 and m == 10 and last_triggered.get("upsert") != minute_key:
            last_triggered["upsert"] = minute_key
            _trigger_flow_subprocess("upsert")
            gc.collect()

        # 3. Sales Thru: 06:20
        if h == 6 and m == 20 and last_triggered.get("sales_thru") != minute_key:
            last_triggered["sales_thru"] = minute_key
            _trigger_flow_subprocess("sales_thru")
            gc.collect()

        # 4. Local Report Excel: 07:20
        if h == 7 and m == 20 and last_triggered.get("local_report") != minute_key:
            last_triggered["local_report"] = minute_key
            _trigger_flow_subprocess("local_report")
            gc.collect()

        # 5. Daily Stock Sync: setiap 2 menit pada jam 07:00 s/d 21:58
        if 7 <= h <= 21 and (m % 2 == 0) and last_triggered.get("daily_stock") != minute_key:
            last_triggered["daily_stock"] = minute_key
            _trigger_flow_subprocess("daily_stock")
            gc.collect()

        time.sleep(15)


def serve_all_flows() -> None:
    """Menjalankan kelima deployment dalam satu proses tunggal yang hemat RAM."""
    generate_html_dashboard()
    print_cli_report()

    if not IS_PREFECT_SERVER_ONLINE:
        run_lightweight_scheduler()
        return

    from prefect import serve
    from prefect.client.schemas.schedules import CronSchedule
    from prefect_flows.flow_cleanup_metadata import flow_cleanup_metadata
    from prefect_flows.flow_daily_stock import flow_daily_stock
    from prefect_flows.flow_local_report_excel import flow_local_report_excel
    from prefect_flows.flow_sales_thru import flow_sales_thru
    from prefect_flows.flow_upsert_data import flow_upsert_data

    print("\n[Prefect DPS] Prefect Server terdeteksi aktif di 127.0.0.1:4200.")
    print("[Prefect DPS] Memulai Unified Runner `prefect.serve` untuk 5 Flow (Timezone: Asia/Jakarta)...")

    dep_cleanup = flow_cleanup_metadata.to_deployment(
        name="sys-cleanup-metadata-deployment",
        schedule=CronSchedule(cron="0 0 * * *", timezone="Asia/Jakarta"),
        tags=["system", "maintenance", "cleanup"],
    )
    dep_upsert = flow_upsert_data.to_deployment(
        name="upsert-data-deployment",
        schedule=CronSchedule(cron="10 6 * * *", timezone="Asia/Jakarta"),
        tags=["master", "upsert", "daily"],
    )
    dep_sales = flow_sales_thru.to_deployment(
        name="sales-thru-deployment",
        schedule=CronSchedule(cron="20 6 * * *", timezone="Asia/Jakarta"),
        tags=["sales", "stock", "etl"],
    )
    dep_reports = flow_local_report_excel.to_deployment(
        name="local-report-excel-deployment",
        schedule=CronSchedule(cron="20 7 * * *", timezone="Asia/Jakarta"),
        tags=["excel", "report", "smb"],
    )
    dep_stock = flow_daily_stock.to_deployment(
        name="opt-daily-stock-deployment",
        schedule=CronSchedule(cron="*/2 7-21 * * *", timezone="Asia/Jakarta"),
        tags=["stock", "real-time", "optimized"],
    )

    serve(
        dep_cleanup,
        dep_upsert,
        dep_sales,
        dep_reports,
        dep_stock,
        limit=2,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Unified Prefect Runner & Monitor untuk DPS Pipelines")
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Jalankan semua 5 jadwal flow dalam 1 proses ringan",
    )
    parser.add_argument(
        "--run",
        choices=["cleanup", "daily_stock", "upsert", "sales_thru", "local_report", "all"],
        help="Jalankan salah satu flow atau semua flow secara langsung (on-demand)",
    )
    parser.add_argument(
        "--only",
        type=str,
        default=None,
        help="Jalankan hanya 1 task tertentu di dalam flow (contoh: artikel_size_value_26)",
    )
    parser.add_argument(
        "--start-from",
        type=str,
        default=None,
        help="Jalankan flow mulai dari task tertentu hingga selesai (contoh: stock_borken_aging)",
    )
    parser.add_argument(
        "--year",
        type=int,
        default=2026,
        help="Tahun target pemrosesan (default: 2026)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Khusus `--run daily_stock`: paksa sinkronisasi walaupun data belum berubah",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="Tampilkan tabel monitoring & perbarui logs/dashboard_monitor.html",
    )
    parser.add_argument(
        "--quiet-status",
        action="store_true",
        help="Jangan cetak tabel penuh setelah selesai (untuk pemanggilan internal scheduler)",
    )

    args = parser.parse_args()

    if args.status:
        generate_html_dashboard()
        print_cli_report()
        return

    if args.run:
        if args.run == "all":
            print("\n" + "=" * 88)
            print(" [Prefect DPS] Menjalankan SEMUA 5 Flow secara berurutan...")
            print("=" * 88)
            flows_to_run = ["cleanup", "upsert", "sales_thru", "daily_stock", "local_report"]
            for idx, f_key in enumerate(flows_to_run, 1):
                print(f"\n[{datetime.now().strftime('%H:%M:%S')}] >>> ({idx}/{len(flows_to_run)}) MULAI FLOW: {f_key.upper()}")
                cmd = [sys.executable, str(Path(__file__).resolve()), "--run", f_key, "--quiet-status"]
                if f_key == "daily_stock":
                    cmd.append("--force")
                subprocess.run(cmd, cwd=str(PROJECT_ROOT), check=False)
                gc.collect()
            print("\n" + "=" * 88)
            print(" [Prefect DPS] SEMUA 5 Flow telah selesai dijalankan!")
            print("=" * 88)
            if not args.quiet_status:
                print_cli_report()
            return
        elif args.run == "cleanup":
            from prefect_flows.flow_cleanup_metadata import flow_cleanup_metadata
            flow_cleanup_metadata()
        elif args.run == "daily_stock":
            from prefect_flows.flow_daily_stock import flow_daily_stock
            flow_daily_stock(force=args.force)
        elif args.run == "upsert":
            from prefect_flows.flow_upsert_data import flow_upsert_data
            flow_upsert_data(only_task=args.only, start_from=args.start_from)
        elif args.run == "sales_thru":
            from prefect_flows.flow_sales_thru import flow_sales_thru
            flow_sales_thru(year=args.year, only_task=args.only, start_from=args.start_from)
        elif args.run == "local_report":
            from prefect_flows.flow_local_report_excel import flow_local_report_excel
            flow_local_report_excel(year=args.year, only_task=args.only, start_from=args.start_from)
        if not args.quiet_status:
            print_cli_report()
        return

    serve_all_flows()


if __name__ == "__main__":
    main()
