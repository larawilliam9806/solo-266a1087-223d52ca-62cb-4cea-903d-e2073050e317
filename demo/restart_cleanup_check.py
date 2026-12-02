#!/usr/bin/env python3
"""Process-level verification of resumable old-volume cache cleanup.

Builds a deliberately over-limit SQLite volume (2000 synthetic local days
per seed site), starts the REAL uvicorn entrypoint as a subprocess, waits
until the background janitor has committed a couple of batches, then
SIGKILLs the server (hard interruption).  It then starts a fresh server on
the same data file and verifies the cleanup completes to the 8-day cap,
that day/segment rows stay co-consistent, and the legacy dispatches survive.

This complements tests/test_cache_cap.py (which covers the same invariants
in-process) and is safe to run repeatedly.

Usage:
    .venv/bin/python demo/restart_cleanup_check.py [db_path] [port] [days]
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import time
import urllib.request
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.db import Database  # noqa: E402

SEED_SITES = [
    ("ny-fallback", "America/New_York", "01:30", "02:30"),
    ("eu-fallback", "Europe/London", "01:15", "02:15"),
    ("sh-fixed", "Asia/Shanghai", "02:00", "03:00"),
    ("ny-skip", "America/New_York", "02:10", "02:50"),
]
CAP = 8


def log(msg: str) -> None:
    print(f"[restart-check] {msg}", flush=True)


def http_get(url: str, timeout: float = 5.0):
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def wait_health(port: int, deadline_s: float = 40.0) -> None:
    deadline = time.time() + deadline_s
    last = None
    while time.time() < deadline:
        try:
            http_get(f"http://127.0.0.1:{port}/health", timeout=2)
            return
        except Exception as exc:  # server still booting
            last = exc
            time.sleep(0.2)
    raise RuntimeError(f"server on port {port} never became healthy: {last}")


def wait_condition(port: int, predicate, timeout_s: float = 30.0):
    deadline = time.time() + timeout_s
    last_stats = None
    while time.time() < deadline:
        stats = http_get(f"http://127.0.0.1:{port}/cache/stats", timeout=5)
        last_stats = stats
        if predicate(stats):
            return stats
        time.sleep(0.1)
    raise RuntimeError(f"condition not reached; last stats: {json.dumps(last_stats)[:800]}")


def build_bloated_volume(path: Path, days: int) -> None:
    if path.exists():
        for suffix in ("", "-wal", "-shm"):
            p = Path(str(path) + suffix)
            if p.exists():
                p.unlink()
    db = Database(str(path))
    db.init()
    start = date(2024, 1, 1)
    with db.connection() as conn:
        site_ids = []
        for code, tz, ws, we in SEED_SITES:
            cur = conn.execute(
                """
                INSERT INTO sites
                    (code, name, timezone, start_min, end_min, window_ver, updated_at)
                VALUES (?, ?, ?, ?, ?, 1, '2026-01-01T00:00:00Z')
                """,
                (code, code, tz, int(ws[:2]) * 60 + int(ws[3:]),
                 int(we[:2]) * 60 + int(we[3:])),
            )
            sid = cur.lastrowid
            site_ids.append((sid, code))
            day_rows = []
            seg_rows = []
            for i in range(days):
                d = (start + timedelta(days=i)).isoformat()
                day_rows.append((sid, d, 1, "open"))
                seg_rows.append((sid, d, 0, f"{d}T02:00:00Z", f"{d}T03:00:00Z"))
            conn.executemany(
                "INSERT INTO daily_windows (site_id, local_date, window_ver, status) "
                "VALUES (?, ?, ?, ?)",
                day_rows,
            )
            conn.executemany(
                "INSERT INTO window_segments "
                "(site_id, local_date, seg_index, start_utc, end_utc) "
                "VALUES (?, ?, ?, ?, ?)",
                seg_rows,
            )
            # One legacy dispatch on a date that cleanup will evict.
            conn.execute(
                """
                INSERT INTO dispatches
                    (site_id, local_date, dispatched_utc, start_min, end_min)
                VALUES (?, ?, ?, ?, ?)
                """,
                (sid, "2024-01-10", "2024-01-10T02:30:00Z", 120, 180),
            )
    log(f"built bloated volume {path}: {days} days/site -> {days * 4} daily rows")


def start_server(path: Path, port: int, batch: int, interval: str, log_path: Path):
    env = {
        **os.environ,
        "BACKUP_DB_PATH": str(path),
        "SCHEDULE_CACHE_MAX_DAYS": str(CAP),
        "CACHE_CLEANUP_BATCH_DAYS": str(batch),
        "CACHE_SWEEP_INTERVAL_SECONDS": interval,
        "PYTHONPATH": str(ROOT),
    }
    log_f = open(log_path, "wb")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT), env=env, stdout=log_f, stderr=subprocess.STDOUT,
    )
    return proc, log_f


def db_counts(path: Path) -> dict:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        per_site = dict(conn.execute(
            "SELECT site_id, COUNT(*) FROM daily_windows GROUP BY site_id").fetchall())
        segments = conn.execute("SELECT COUNT(*) FROM window_segments").fetchone()[0]
        dispatches = conn.execute("SELECT COUNT(*) FROM dispatches").fetchone()[0]
        orphans = conn.execute(
            """SELECT COUNT(*) FROM window_segments ws
               LEFT JOIN daily_windows dw
                 ON dw.site_id = ws.site_id AND dw.local_date = ws.local_date
               WHERE dw.site_id IS NULL""").fetchone()[0]
    finally:
        conn.close()
    return {"per_site": per_site, "segments": segments,
            "dispatches": dispatches, "orphans": orphans}


def main() -> int:
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "data" / "restart-check.db"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 8015
    days = int(sys.argv[3]) if len(sys.argv) > 3 else 2000
    path.parent.mkdir(parents=True, exist_ok=True)

    build_bloated_volume(path, days)
    initial = db_counts(path)
    log(f"initial counts: {initial}")

    # ---- first generation: small batches, hard kill after 2+ sweeps ----
    proc1, logf1 = start_server(path, port, batch=50, interval="0.2",
                                log_path=path.parent / "restart-check-server1.log")
    try:
        wait_health(port)
        partial = wait_condition(
            port,
            lambda d: d["janitor"]["sweeps"] >= 2
            and any(s["over_limit"] for s in d["sites"]),
            timeout_s=20,
        )
        log(f"pre-kill stats: sweeps={partial['janitor']['sweeps']} "
            f"deleted={partial['janitor']['days_deleted']}")
        proc1.kill()  # SIGKILL: no graceful janitor stop
        proc1.wait(timeout=10)
    finally:
        logf1.close()
    time.sleep(0.5)
    mid = db_counts(path)
    log(f"durable counts right after SIGKILL: {mid}")
    if all(n == days for n in mid["per_site"].values()):
        raise AssertionError("cleanup did not make any durable progress before kill")
    if mid["orphans"] != 0:
        raise AssertionError("orphan segments after interrupted batch")

    # ---- second generation: restart on the same volume, finish cleanup ----
    proc2, logf2 = start_server(path, port, batch=1000, interval="0.2",
                                log_path=path.parent / "restart-check-server2.log")
    try:
        wait_health(port)
        settled = wait_condition(
            port,
            lambda d: all(not s["over_limit"] for s in d["sites"]),
            timeout_s=40,
        )
        log(f"post-restart settled: janitor deleted total "
            f"{settled['janitor']['days_deleted']}")
        dispatches = http_get(f"http://127.0.0.1:{port}/dispatches")
        legacy = [d for d in dispatches if d["local_date"] == "2024-01-10"]
        if len(legacy) != 4:
            raise AssertionError(f"expected 4 legacy dispatches, got {len(legacy)}")
    finally:
        proc2.terminate()
        try:
            proc2.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc2.kill()
        logf2.close()

    final = db_counts(path)
    log(f"final counts: {final}")
    assert all(n == CAP for n in final["per_site"].values()), final
    assert final["orphans"] == 0, final
    assert final["dispatches"] == 4, final
    assert final["segments"] == CAP * 4, final  # synthetic one segment/day

    print("\nPASS: hard-kill mid-cleanup + restart completed the 8-day cap;")
    print(f"      partial after kill={mid['per_site']}; final={final['per_site']}")
    print("      4 legacy dispatches queryable; zero orphan segments.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
