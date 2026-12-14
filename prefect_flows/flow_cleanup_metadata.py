"""
prefect_flows/flow_cleanup_metadata.py
Pengganti `dags_opt/dag_cleanup_metadata.py` untuk Prefect 3.x.

Menjaga agar penyimpanan lokal & RAM Prefect tetap super ringan:
1. Menghapus riwayat flow_run & task_run frekuensi tinggi (`opt-daily-stock-sync`)
   yang lebih tua dari 1 hari di database SQLite Prefect (`~/.prefect/prefect.db`),
   serta riwayat flow lain yang lebih tua dari 14 hari.
2. Menjalankan `VACUUM` pada SQLite Prefect agar ukuran file DB tetap kecil.
3. Membersihkan sisa file log lama di folder `logs/` jika ada.
Jadwal: Setiap tengah malam (`0 0 * * *` Asia/Jakarta).
"""
import os
import shutil
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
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


@light_task(name="prune_prefect_sqlite_db", retries=1, retry_delay_seconds=10)
def task_prune_prefect_sqlite(days_stock_keep: int = 1, days_general_keep: int = 14) -> str:
    """Membersihkan metadata run lama di SQLite Prefect (~/.prefect/prefect.db) dan melakukan VACUUM."""
    logger = get_flow_logger()
    prefect_home = Path(os.environ.get("PREFECT_HOME", Path.home() / ".prefect"))
    db_path = prefect_home / "prefect.db"

    if not db_path.exists():
        msg = f"Database Prefect belum ditemukan di {db_path} (SKIPPED)"
        logger.info(msg)
        return msg

    size_before_mb = round(db_path.stat().st_size / (1024 * 1024), 2)
    cutoff_stock = (datetime.now(timezone.utc) - timedelta(days=days_stock_keep)).isoformat()
    cutoff_general = (datetime.now(timezone.utc) - timedelta(days=days_general_keep)).isoformat()

    deleted_flows = 0
    deleted_tasks = 0
    deleted_logs = 0

    try:
        conn = sqlite3.connect(str(db_path), timeout=30.0)
        cur = conn.cursor()

        # 1. Hapus flow_run frekuensi tinggi (daily stock) > 1 hari & flow umum > 14 hari (status terminal)
        cur.execute(
            """
            DELETE FROM flow_run
            WHERE state_type IN ('COMPLETED', 'FAILED', 'CANCELLED', 'CRASHED')
              AND (
                  (name LIKE '%stock%' AND start_time < ?)
                  OR (start_time < ?)
              )
            """,
            (cutoff_stock, cutoff_general),
        )
        deleted_flows = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

        # 2. Hapus task_run yatim atau yang sudah lewat batas waktu
        cur.execute(
            """
            DELETE FROM task_run
            WHERE start_time < ?
               OR flow_run_id NOT IN (SELECT id FROM flow_run)
            """,
            (cutoff_general,),
        )
        deleted_tasks = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

        # 3. Hapus log internal Prefect yang sudah lewat batas waktu
        cur.execute(
            """
            DELETE FROM log
            WHERE timestamp < ?
               OR flow_run_id NOT IN (SELECT id FROM flow_run)
            """,
            (cutoff_stock,),
        )
        deleted_logs = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

        conn.commit()
        conn.isolation_level = None
        cur.execute("VACUUM")
        conn.close()
    except Exception as exc:
        logger.warning(f"Peringatan saat optimasi SQLite Prefect: {exc}")
        return f"Warning: {exc}"

    size_after_mb = round(db_path.stat().st_size / (1024 * 1024), 2)
    summary = (
        f"Deleted {deleted_flows} flow_runs, {deleted_tasks} task_runs, {deleted_logs} logs. "
        f"DB size: {size_before_mb} MB -> {size_after_mb} MB"
    )
    logger.info(summary)
    return summary


@light_task(name="cleanup_old_log_files")
def task_cleanup_old_log_files() -> str:
    """Membersihkan folder log Airflow lama (jika masih ada) agar tidak memenuhi disk."""
    logger = get_flow_logger()
    logs_dir = PROJECT_ROOT / "logs"
    if not logs_dir.exists():
        return "Folder logs tidak ditemukan"

    removed_files = 0
    freed_bytes = 0
    cutoff_ts = (datetime.now() - timedelta(days=2)).timestamp()

    for target_sub in ["dag_id=opt_daily_stock_sync", "scheduler"]:
        sub_dir = logs_dir / target_sub
        if sub_dir.exists():
            for root, dirs, files in os.walk(sub_dir, topdown=False):
                for fname in files:
                    fpath = Path(root) / fname
                    try:
                        if fpath.stat().st_mtime < cutoff_ts:
                            sz = fpath.stat().st_size
                            fpath.unlink()
                            removed_files += 1
                            freed_bytes += sz
                    except Exception:
                        pass
                for dname in dirs:
                    dpath = Path(root) / dname
                    try:
                        if not any(dpath.iterdir()):
                            dpath.rmdir()
                    except Exception:
                        pass

    freed_mb = round(freed_bytes / (1024 * 1024), 2)
    msg = f"Removed {removed_files} old log files ({freed_mb} MB freed)"
    logger.info(msg)
    return msg


@light_flow(
    name="sys-cleanup-metadata",
    description="Pembersihan otomatis database SQLite Prefect & file log lama agar disk dan RAM tetap ringan.",
    log_prints=True,
)
def flow_cleanup_metadata(days_stock_keep: int = 1, days_general_keep: int = 14):
    monitor = FlowMonitor("sys-cleanup-metadata", schedule_cron="0 0 * * *")
    try:
        res_db = monitor.run_step(
            "prune_prefect_sqlite_db",
            task_prune_prefect_sqlite,
            days_stock_keep=days_stock_keep,
            days_general_keep=days_general_keep,
        )
        res_logs = monitor.run_step("cleanup_old_log_files", task_cleanup_old_log_files)
        return monitor.finish(notes=f"{res_db} | {res_logs}")
    except Exception as exc:
        monitor.finish(status="FAILED", notes=str(exc))
        raise


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Prefect Flow: Cleanup Metadata")
    parser.add_argument("--serve", action="store_true", help="Serve flow dengan jadwal Cron 0 0 * * *")
    args = parser.parse_args()

    if args.serve:
        flow_cleanup_metadata.serve(
            name="sys-cleanup-metadata-deployment",
            schedule=CronSchedule(cron="0 0 * * *", timezone="Asia/Jakarta"),
            tags=["system", "maintenance", "cleanup"],
        )
    else:
        flow_cleanup_metadata()

