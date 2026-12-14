"""
prefect_flows/flow_upsert_data.py
Pengganti `dags/upsert_data.py` untuk Prefect 3.x (100% identik dengan fungsi `src/main.py` di Airflow).

Menjalankan sinkronisasi data master secara berurutan setiap pukul 06:10 WIB:
1. upsert_customers_pb
2. upsert_artikel_pb
3. upsert_tgl_so_sa
4. upsert_whtype
5. upsert_master
6. aging_gudang_pb
7. upsert_expedition_tracking
8. ingest_customers_pb_bq  (salin gis_local.customers_pb ke BigQuery Bronze untuk dim_customers)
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
    light_flow,
    light_task,
)

configure_prefect_runtime()


@light_task(name="upsert_customers_pb", retries=1, retry_delay_seconds=60)
def t_upsert_customers_pb():
    from main import upsert_customers_pb
    upsert_customers_pb()
    return "OK"


@light_task(name="upsert_artikel_pb", retries=1, retry_delay_seconds=60)
def t_upsert_artikel_pb():
    from main import upsert_artikel_pb
    upsert_artikel_pb()
    return "OK"


@light_task(name="upsert_tgl_so_sa", retries=1, retry_delay_seconds=60)
def t_upsert_tgl_so_sa():
    from main import upsert_tgl_so_sa
    upsert_tgl_so_sa()
    return "OK"


@light_task(name="upsert_whtype", retries=1, retry_delay_seconds=60)
def t_upsert_whtype():
    from main import upsert_whtype
    upsert_whtype()
    return "OK"


@light_task(name="upsert_master", retries=1, retry_delay_seconds=60)
def t_upsert_master():
    from main import upsert_master
    upsert_master()
    return "OK"


@light_task(name="aging_gudang_pb", retries=1, retry_delay_seconds=60)
def t_aging_gudang_pb():
    from main import aging_gudang_pb
    aging_gudang_pb()
    return "OK"


@light_task(name="upsert_expedition_tracking", retries=1, retry_delay_seconds=60)
def t_upsert_expedition_tracking():
    from main import upsert_expedition_tracking
    upsert_expedition_tracking()
    return "OK"


@light_task(name="ingest_customers_pb_bq", retries=1, retry_delay_seconds=120)
def t_ingest_customers_pb_bq():
    """Salin gis_local.customers_pb ke BigQuery Bronze `lakehouse_dps.raw_customers_pb`.

    Memakai loader di repo gis-nrt-lakehouse (venv-nya sudah punya google-cloud-bigquery
    dan ADC), supaya venv Prefect tidak perlu paket GCP. dbt `stg_customers_pb` ->
    `dim_customers` membacanya pada build berikutnya.
    Path bisa diganti lewat env LAKEHOUSE_REPO dan LAKEHOUSE_PYTHON.
    """
    import os
    import subprocess

    repo = Path(os.getenv("LAKEHOUSE_REPO", str(Path.home() / "projects" / "gis-nrt-lakehouse")))
    python_exe = Path(os.getenv("LAKEHOUSE_PYTHON", str(repo / ".venv" / "Scripts" / "python.exe")))
    script = repo / "scripts" / "load_customers_pb_to_bigquery.py"
    for required in (python_exe, script):
        if not required.exists():
            raise FileNotFoundError(f"Loader BigQuery tidak ditemukan: {required}")

    proc = subprocess.run(
        [str(python_exe), str(script)],
        cwd=str(repo),
        capture_output=True,
        text=True,
        timeout=600,
    )
    output = (proc.stdout + proc.stderr).strip()
    print(output[-2000:])
    if proc.returncode != 0:
        raise RuntimeError(f"Ingest customers_pb ke BigQuery gagal (exit {proc.returncode})")
    loaded = [line for line in output.splitlines() if "Berhasil memuat" in line]
    return loaded[-1].split("] ", 1)[-1] if loaded else "OK"


@light_flow(
    name="upsert-data-pipeline",
    description="Sinkronisasi harian data master (Customer, Artikel, SO/SA, Warehouse, Aging, Expedition Tracking).",
    log_prints=True,
)
def flow_upsert_data(only_task: Optional[str] = None, start_from: Optional[str] = None):
    monitor = FlowMonitor("upsert-data-pipeline", schedule_cron="10 6 * * *")
    steps = [
        ("upsert_customers_pb", t_upsert_customers_pb),
        ("upsert_artikel_pb", t_upsert_artikel_pb),
        ("upsert_tgl_so_sa", t_upsert_tgl_so_sa),
        ("upsert_whtype", t_upsert_whtype),
        ("upsert_master", t_upsert_master),
        ("aging_gudang_pb", t_aging_gudang_pb),
        ("upsert_expedition_tracking", t_upsert_expedition_tracking),
        ("ingest_customers_pb_bq", t_ingest_customers_pb_bq),
    ]

    started = start_from is None
    try:
        for name, fn in steps:
            if not started:
                if name == start_from:
                    started = True
                else:
                    continue
            if only_task and name != only_task:
                continue
            monitor.run_step(name, fn)
        return monitor.finish(
            notes=f"only={only_task}" if only_task else (f"start_from={start_from}" if start_from else "All 8 master tasks completed")
        )
    except Exception as exc:
        monitor.finish(status="FAILED", notes=str(exc))
        raise


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Prefect Flow: Upsert Data Master")
    parser.add_argument("--only", type=str, default=None, help="Jalankan hanya 1 task tertentu")
    parser.add_argument("--start-from", type=str, default=None, help="Lanjutkan mulai dari task tertentu")
    parser.add_argument("--serve", action="store_true", help="Serve flow dengan jadwal Cron 10 6 * * *")
    args = parser.parse_args()

    if args.serve:
        from prefect.client.schemas.schedules import CronSchedule

        flow_upsert_data.serve(
            name="upsert-data-deployment",
            schedule=CronSchedule(cron="10 6 * * *", timezone="Asia/Jakarta"),
            tags=["master", "upsert", "daily"],
        )
    else:
        flow_upsert_data(only_task=args.only, start_from=args.start_from)
