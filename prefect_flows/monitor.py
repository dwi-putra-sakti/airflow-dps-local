"""
prefect_flows/monitor.py
Lightweight Execution & Memory Monitor for DPS Prefect Flows.

Dirancang khusus agar hemat RAM (0 MB background overhead):
1. Mencatat durasi, status (SUCCESS / SKIPPED / FAILED), dan penggunaan RAM (MB)
   sebelum & sesudah setiap task, sekaligus menjalankan gc.collect() otomatis.
2. Menyimpan riwayat eksekusi ke `logs/prefect_monitor.json` (dibatasi maks 200 run).
3. Menghasilkan dashboard HTML statis ringan di `logs/dashboard_monitor.html`
   yang bisa langsung dibuka di browser tanpa perlu menjalankan web server berat.
4. Membuat Prefect Markdown Artifact otomatis jika dijalankan di dalam konteks Prefect.
5. Dapat dijalankan langsung via CLI (`python prefect_flows/monitor.py`) untuk melihat
   ringkasan status kelima flow di terminal.
"""
import gc
import json
import os
import socket
import sys
import time
import traceback
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import psutil


def configure_prefect_runtime() -> bool:
    """
    Mengamankan encoding UTF-8 di Windows PowerShell dan mendeteksi otomatis apakah
    Prefect Server (127.0.0.1:4200) sedang aktif.
    Jika tidak aktif, otomatis beralih ke Ephemeral Mode (tanpa perlu server background)
    sehingga sangat hemat RAM dan tidak pernah gagal karena WinError 10061.
    Returns True jika Prefect Server (port 4200) aktif, False jika Ephemeral Mode.
    """
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")
    os.environ.setdefault("PYTHONUTF8", "1")
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass

    server_running = False
    try:
        with socket.create_connection(("127.0.0.1", 4200), timeout=0.3):
            server_running = True
    except OSError:
        server_running = False

    if not server_running:
        # Matikan PREFECT_API_URL dari profiles.toml agar menggunakan Ephemeral Mode
        os.environ["PREFECT_API_URL"] = ""
        os.environ["PREFECT_SERVER_ALLOW_EPHEMERAL_MODE"] = "true"
        import logging
        logging.getLogger("prefect._internal.concurrency").setLevel(logging.CRITICAL)
    return server_running


# Panggil langsung saat modul monitor di-import
IS_PREFECT_SERVER_ONLINE = configure_prefect_runtime()


class _SimpleLogger:
    def info(self, msg: str) -> None:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] [INFO] {msg}")

    def warning(self, msg: str) -> None:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] [WARN] {msg}")

    def error(self, msg: str) -> None:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] [ERROR] {msg}")


def get_flow_logger():
    """Mengambil logger Prefect jika server aktif, atau logger konsol ringan jika mode langsung."""
    if IS_PREFECT_SERVER_ONLINE:
        try:
            from prefect import get_run_logger
            return get_run_logger()
        except Exception:
            pass
    return _SimpleLogger()


def light_task(name: Optional[str] = None, retries: int = 0, retry_delay_seconds: int = 10, **kwargs):
    """
    Decorator @task adaptif:
    - Jika Prefect Server (port 4200) aktif -> gunakan `@prefect.task` penuh.
    - Jika tidak aktif -> jalankan fungsi Python secara langsung (0 overhead server/uvicorn)
      dengan dukungan retry otomatis.
    """
    if IS_PREFECT_SERVER_ONLINE:
        from prefect import task as prefect_task
        return prefect_task(name=name, retries=retries, retry_delay_seconds=retry_delay_seconds, **kwargs)

    def decorator(fn: Callable):
        from functools import wraps

        @wraps(fn)
        def wrapper(*a, **kw):
            last_exc = None
            for attempt in range(retries + 1):
                try:
                    return fn(*a, **kw)
                except Exception as exc:
                    last_exc = exc
                    if attempt < retries:
                        print(
                            f"[{datetime.now().strftime('%H:%M:%S')}] [RETRY] Task '{name or fn.__name__}' "
                            f"gagal ({exc}), mencoba ulang ({attempt + 1}/{retries}) dalam {retry_delay_seconds}s..."
                        )
                        time.sleep(retry_delay_seconds)
                    else:
                        raise last_exc

        return wrapper

    return decorator


def light_flow(name: Optional[str] = None, **kwargs):
    """
    Decorator @flow adaptif:
    - Jika Prefect Server (port 4200) aktif -> gunakan `@prefect.flow` penuh.
    - Jika tidak aktif -> jalankan langsung tanpa menyalakan temporary uvicorn server (~0 MB overhead).
    """
    if IS_PREFECT_SERVER_ONLINE:
        from prefect import flow as prefect_flow
        return prefect_flow(name=name, **kwargs)

    def decorator(fn: Callable):
        from functools import wraps

        @wraps(fn)
        def wrapper(*a, **kw):
            flow_title = name or fn.__name__
            print(f"\n[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] ▶ MULAI FLOW: {flow_title}")
            try:
                res = fn(*a, **kw)
                print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] ✔ SELESAI FLOW: {flow_title}")
                return res
            except Exception as exc:
                print(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] ✖ GAGAL FLOW: {flow_title} -> {exc}")
                raise

        return wrapper

    return decorator

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LOGS_DIR = PROJECT_ROOT / "logs"
MONITOR_JSON_PATH = LOGS_DIR / "prefect_monitor.json"
DASHBOARD_HTML_PATH = LOGS_DIR / "dashboard_monitor.html"
MAX_HISTORY_RUNS = 200


def get_process_ram_mb() -> float:
    """Mengambil penggunaan RAM RSS dari proses Python saat ini dalam MB."""
    try:
        proc = psutil.Process(os.getpid())
        return round(proc.memory_info().rss / (1024 * 1024), 2)
    except Exception:
        return 0.0


def get_system_ram_info() -> Dict[str, float]:
    """Mengambil informasi RAM sistem secara keseluruhan dalam GB / persen."""
    try:
        vm = psutil.virtual_memory()
        return {
            "total_gb": round(vm.total / (1024 ** 3), 2),
            "used_gb": round(vm.used / (1024 ** 3), 2),
            "available_gb": round(vm.available / (1024 ** 3), 2),
            "percent": round(vm.percent, 1),
        }
    except Exception:
        return {"total_gb": 0.0, "used_gb": 0.0, "available_gb": 0.0, "percent": 0.0}


class FlowMonitor:
    """Pelacak eksekusi per-Flow dan per-Task dengan pembersihan memori otomatis."""

    def __init__(self, flow_name: str, schedule_cron: str = "-"):
        self.flow_name = flow_name
        self.schedule_cron = schedule_cron
        self.start_time = time.perf_counter()
        self.started_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self.ram_start_mb = get_process_ram_mb()
        self.tasks: List[Dict[str, Any]] = []
        self.status = "RUNNING"
        self.notes = ""

    @contextmanager
    def track_task(self, task_name: str):
        """Context manager untuk membungkus eksekusi setiap task."""
        gc.collect()
        ram_before = get_process_ram_mb()
        t0 = time.perf_counter()
        started_str = datetime.now().strftime("%H:%M:%S")
        task_record: Dict[str, Any] = {
            "task_name": task_name,
            "started_at": started_str,
            "status": "RUNNING",
            "duration_s": 0.0,
            "ram_before_mb": ram_before,
            "ram_peak_mb": ram_before,
            "ram_after_gc_mb": ram_before,
            "detail": "",
        }
        try:
            yield task_record
            if task_record["status"] == "RUNNING":
                task_record["status"] = "SUCCESS"
        except Exception as exc:
            task_record["status"] = "FAILED"
            task_record["detail"] = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            ram_peak = get_process_ram_mb()
            gc.collect()
            ram_after = get_process_ram_mb()
            task_record["duration_s"] = round(time.perf_counter() - t0, 2)
            task_record["ram_peak_mb"] = max(ram_before, ram_peak)
            task_record["ram_after_gc_mb"] = ram_after
            self.tasks.append(task_record)

    def run_step(self, task_name: str, fn: Callable, *args, **kwargs) -> Any:
        """Helper untuk menjalankan fungsi di dalam track_task dan mencatat hasilnya."""
        with self.track_task(task_name) as rec:
            result = fn(*args, **kwargs)
            if isinstance(result, str) and result.upper().startswith("SKIPPED"):
                rec["status"] = "SKIPPED"
                rec["detail"] = result
            elif isinstance(result, dict) and result.get("status") == "SKIPPED":
                rec["status"] = "SKIPPED"
                rec["detail"] = result.get("reason", "No change detected")
            elif result is not None and isinstance(result, (str, int, float)):
                rec["detail"] = str(result)[:120]
            return result

    def finish(self, status: Optional[str] = None, notes: str = "") -> Dict[str, Any]:
        """Menyelesaikan monitoring flow, menyimpan JSON, HTML, dan Prefect Artifact."""
        gc.collect()
        total_duration = round(time.perf_counter() - self.start_time, 2)
        ram_end_mb = get_process_ram_mb()
        ram_peak_mb = max(
            [self.ram_start_mb, ram_end_mb] + [t.get("ram_peak_mb", 0.0) for t in self.tasks]
        )

        if status:
            self.status = status
        else:
            failed = any(t["status"] == "FAILED" for t in self.tasks)
            all_skipped = len(self.tasks) > 0 and all(t["status"] == "SKIPPED" for t in self.tasks)
            if failed:
                self.status = "FAILED"
            elif all_skipped:
                self.status = "SKIPPED"
            else:
                self.status = "SUCCESS"

        if notes:
            self.notes = notes

        summary = {
            "flow_name": self.flow_name,
            "schedule_cron": self.schedule_cron,
            "started_at": self.started_at,
            "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "duration_s": total_duration,
            "status": self.status,
            "ram_start_mb": self.ram_start_mb,
            "ram_peak_mb": ram_peak_mb,
            "ram_end_mb": ram_end_mb,
            "system_ram": get_system_ram_info(),
            "notes": self.notes,
            "tasks": self.tasks,
        }

        _save_run_summary(summary)
        _publish_prefect_artifact(summary)
        return summary


def _load_history() -> List[Dict[str, Any]]:
    if not MONITOR_JSON_PATH.exists():
        return []
    try:
        with open(MONITOR_JSON_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, list) else []
    except Exception:
        return []


def _save_run_summary(summary: Dict[str, Any]) -> None:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    history = _load_history()
    # Dedup beruntun jika flow yang sama berstatus SKIPPED agar tidak menimpa history flow harian lain
    if (
        history
        and summary["status"] == "SKIPPED"
        and history[-1].get("flow_name") == summary["flow_name"]
        and history[-1].get("status") == "SKIPPED"
    ):
        prev_skips = history[-1].get("consecutive_skips", 1)
        summary["consecutive_skips"] = prev_skips + 1
        summary["notes"] = f"{summary.get('notes', '')} (Consecutive skips: {summary['consecutive_skips']})".strip()
        history[-1] = summary
    else:
        history.append(summary)

    # Prune history secara cerdas:
    # opt-daily-stock-sync berjalan tiap 2 menit, batasi maks 30 run agar tidak menimpa flow harian
    daily_stock_runs = [r for r in history if r.get("flow_name") == "opt-daily-stock-sync"]
    other_runs = [r for r in history if r.get("flow_name") != "opt-daily-stock-sync"]
    if len(daily_stock_runs) > 30:
        daily_stock_runs = daily_stock_runs[-30:]
    if len(other_runs) > 100:
        other_runs = other_runs[-100:]
    history = sorted(daily_stock_runs + other_runs, key=lambda x: x.get("started_at", ""))
    try:
        with open(MONITOR_JSON_PATH, "w", encoding="utf-8") as f:
            json.dump(history, f, indent=2, ensure_ascii=False)
    except Exception as e:
        print(f"[Monitor] Warning gagal menyimpan JSON: {e}")

    try:
        generate_html_dashboard(history)
    except Exception as e:
        print(f"[Monitor] Warning gagal membuat HTML dashboard: {e}")


def _publish_prefect_artifact(summary: Dict[str, Any]) -> None:
    """Membuat Markdown Artifact di Prefect jika dijalankan dalam Prefect Flow."""
    if not IS_PREFECT_SERVER_ONLINE:
        return
    try:
        from prefect.artifacts import create_markdown_artifact

        rows = []
        for idx, t in enumerate(summary["tasks"], 1):
            rows.append(
                f"| {idx} | `{t['task_name']}` | **{t['status']}** | {t['duration_s']}s | "
                f"{t['ram_before_mb']} -> {t['ram_peak_mb']} (GC: {t['ram_after_gc_mb']}) MB | {t.get('detail', '')} |"
            )
        tasks_table = "\n".join(rows) if rows else "| - | Tidak ada task | - | - | - | - |"

        md = (
            f"### Ringkasan Eksekusi: `{summary['flow_name']}`\n"
            f"- **Status**: `{summary['status']}`\n"
            f"- **Waktu Mulai**: {summary['started_at']} | **Selesai**: {summary['finished_at']}\n"
            f"- **Total Durasi**: `{summary['duration_s']} detik`\n"
            f"- **RAM Proses**: Start `{summary['ram_start_mb']} MB` | Peak `{summary['ram_peak_mb']} MB` | Akhir (Post-GC) `{summary['ram_end_mb']} MB`\n\n"
            f"| # | Task | Status | Durasi | RAM (Before -> Peak -> Post-GC) | Keterangan |\n"
            f"|---|------|--------|--------|---------------------------------|------------|\n"
            f"{tasks_table}\n"
        )
        key = summary["flow_name"].lower().replace("_", "-").replace(" ", "-")
        create_markdown_artifact(
            key=f"monitor-{key}",
            markdown=md,
            description=f"Monitoring {summary['flow_name']} ({summary['started_at']})",
        )
    except Exception:
        # Abaikan jika tidak sedang berada di dalam Prefect runtime context
        pass


def generate_html_dashboard(history: Optional[List[Dict[str, Any]]] = None) -> Path:
    """Menghasilkan dashboard HTML statis ringan untuk memantau seluruh flow."""
    if history is None:
        history = _load_history()

    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    sys_ram = get_system_ram_info()
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # Ambil run terakhir per flow_name
    latest_by_flow: Dict[str, Dict[str, Any]] = {}
    for item in history:
        latest_by_flow[item["flow_name"]] = item

    def badge(status: str) -> str:
        colors = {
            "SUCCESS": "#16a34a",
            "SKIPPED": "#0284c7",
            "FAILED": "#dc2626",
            "RUNNING": "#d97706",
        }
        bg = colors.get(status, "#64748b")
        return f'<span style="background:{bg};color:#fff;padding:3px 10px;border-radius:12px;font-size:12px;font-weight:600;">{status}</span>'

    flow_cards_html = ""
    for flow_name, run in sorted(latest_by_flow.items()):
        tasks_rows = ""
        for t in run.get("tasks", []):
            tasks_rows += f"""
            <tr>
                <td><code>{t['task_name']}</code></td>
                <td>{badge(t['status'])}</td>
                <td>{t['duration_s']}s</td>
                <td>{t['ram_peak_mb']} MB <small style="color:#64748b;">(GC: {t['ram_after_gc_mb']} MB)</small></td>
                <td style="color:#475569;font-size:12px;">{t.get('detail', '')}</td>
            </tr>
            """
        flow_cards_html += f"""
        <div class="card">
            <div class="card-header">
                <div>
                    <h3 style="margin:0;font-size:16px;">{flow_name}</h3>
                    <small style="color:#64748b;">Jadwal Cron: <code>{run.get('schedule_cron', '-')}</code> | Run Terakhir: {run['finished_at']}</small>
                </div>
                <div>{badge(run['status'])}</div>
            </div>
            <div class="metrics">
                <div><strong>Durasi Total:</strong> {run['duration_s']} detik</div>
                <div><strong>Peak RAM Proses:</strong> {run['ram_peak_mb']} MB</div>
                <div><strong>RAM Akhir (Post-GC):</strong> {run['ram_end_mb']} MB</div>
            </div>
            <table>
                <thead>
                    <tr>
                        <th>Task</th>
                        <th>Status</th>
                        <th>Durasi</th>
                        <th>Peak RAM (Post-GC)</th>
                        <th>Detail</th>
                    </tr>
                </thead>
                <tbody>
                    {tasks_rows}
                </tbody>
            </table>
        </div>
        """

    recent_runs_rows = ""
    for run in reversed(history[-30:]):
        recent_runs_rows += f"""
        <tr>
            <td>{run['started_at']}</td>
            <td><strong>{run['flow_name']}</strong></td>
            <td>{badge(run['status'])}</td>
            <td>{run['duration_s']}s</td>
            <td>{run['ram_peak_mb']} MB -> {run['ram_end_mb']} MB</td>
            <td>{len(run.get('tasks', []))} task</td>
        </tr>
        """

    html = f"""<!DOCTYPE html>
<html lang="id">
<head>
    <meta charset="UTF-8">
    <meta http-equiv="refresh" content="60">
    <title>DPS Prefect Lightweight Monitor</title>
    <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #f1f5f9; color: #0f172a; margin: 0; padding: 24px; }}
        .container {{ max-width: 1200px; margin: 0 auto; }}
        .top-bar {{ display: flex; justify-content: space-between; align-items: center; background: #1e293b; color: #fff; padding: 16px 24px; border-radius: 10px; margin-bottom: 20px; }}
        .card {{ background: #fff; border-radius: 10px; padding: 18px 20px; margin-bottom: 16px; box-shadow: 0 1px 3px rgba(0,0,0,0.08); }}
        .card-header {{ display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid #e2e8f0; padding-bottom: 10px; margin-bottom: 12px; }}
        .metrics {{ display: flex; gap: 24px; font-size: 13px; color: #334155; margin-bottom: 12px; background: #f8fafc; padding: 8px 12px; border-radius: 6px; }}
        table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
        th, td {{ text-align: left; padding: 8px 10px; border-bottom: 1px solid #f1f5f9; }}
        th {{ color: #475569; font-weight: 600; background: #f8fafc; }}
        code {{ background: #f1f5f9; padding: 2px 6px; border-radius: 4px; font-size: 12px; }}
    </style>
</head>
<body>
<div class="container">
    <div class="top-bar">
        <div>
            <h2 style="margin:0;font-size:20px;">DPS Prefect Pipeline Monitor (Zero-Overhead Dashboard)</h2>
            <small style="color:#94a3b8;">Auto-refresh setiap 60 detik | Diperbarui: {now_str}</small>
        </div>
        <div style="text-align:right;font-size:13px;">
            <div><strong>System RAM:</strong> {sys_ram['used_gb']} GB / {sys_ram['total_gb']} GB ({sys_ram['percent']}%)</div>
            <div style="color:#38bdf8;">Tersedia: {sys_ram['available_gb']} GB</div>
        </div>
    </div>

    <h3 style="margin-bottom:12px;">Status Terakhir per Flow</h3>
    {flow_cards_html or '<div class="card">Belum ada riwayat eksekusi flow.</div>'}

    <h3 style="margin-top:28px;margin-bottom:12px;">30 Riwayat Eksekusi Terakhir</h3>
    <div class="card">
        <table>
            <thead>
                <tr>
                    <th>Waktu Mulai</th>
                    <th>Nama Flow</th>
                    <th>Status</th>
                    <th>Durasi</th>
                    <th>Peak -> End RAM</th>
                    <th>Jumlah Task</th>
                </tr>
            </thead>
            <tbody>
                {recent_runs_rows or '<tr><td colspan="6">Belum ada riwayat eksekusi.</td></tr>'}
            </tbody>
        </table>
    </div>
</div>
</body>
</html>
"""
    with open(DASHBOARD_HTML_PATH, "w", encoding="utf-8") as f:
        f.write(html)
    return DASHBOARD_HTML_PATH


def print_cli_report() -> None:
    """Menampilkan ringkasan monitoring di terminal."""
    history = _load_history()
    sys_ram = get_system_ram_info()
    print("=" * 88)
    print(" DPS PREFECT LIGHTWEIGHT MONITOR")
    print(f" System RAM : {sys_ram['used_gb']} GB / {sys_ram['total_gb']} GB ({sys_ram['percent']}% used, {sys_ram['available_gb']} GB free)")
    print(f" HTML Report: {DASHBOARD_HTML_PATH}")
    print("=" * 88)

    if not history:
        print(" Belum ada riwayat eksekusi di logs/prefect_monitor.json.")
        print("=" * 88)
        return

    latest_by_flow: Dict[str, Dict[str, Any]] = {}
    for item in history:
        latest_by_flow[item["flow_name"]] = item

    print(f"{'FLOW NAME':<28} | {'STATUS':<9} | {'LAST RUN':<19} | {'DUR (s)':<8} | {'PEAK/END RAM (MB)'}")
    print("-" * 88)
    for fname, run in sorted(latest_by_flow.items()):
        ram_str = f"{run['ram_peak_mb']} -> {run['ram_end_mb']} MB"
        print(
            f"{fname:<28} | {run['status']:<9} | {run['finished_at']:<19} | "
            f"{run['duration_s']:<8} | {ram_str}"
        )
    print("=" * 88)


if __name__ == "__main__":
    generate_html_dashboard()
    print_cli_report()
