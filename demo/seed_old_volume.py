#!/usr/bin/env python3
"""Seed an OLD-style SQLite volume with an unbounded schedule cache.

Simulates a deployment that has run many historical drill dates: the four
demo sites each accumulate ``SEED_CACHE_DAYS`` local days of
``daily_windows`` + ``window_segments`` (computed with the real DST rules,
so fall-back days carry two segments and spring-forward days may be
``skipped``), plus one old ``dispatches`` row per site.

The new 8-day-per-site cap + background janitor must then drain this volume
on startup while keeping claims working, and the seeded dispatches must stay
queryable.

Usage:
    python demo/seed_old_volume.py [days] [db_path]
Environment:
    SEED_CACHE_DAYS       number of historical local days per site (default 60)
    BACKUP_DB_PATH        SQLite path (default ./data/backups.db)

Inside the Compose image the script lives at /app/demo/seed_old_volume.py
and the service environment already points BACKUP_DB_PATH at /data/backups.db
on the named volume.
"""

from __future__ import annotations

import os
import sqlite3
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

# Make `import app...` work both from a checkout (repo root is the parent of
# demo/) and inside the image where the script is copied to /app/demo.
_ROOT = Path(__file__).resolve().parents[1]
if not (_ROOT / "app" / "__init__.py").exists():
    _ROOT = Path("/app")
sys.path.insert(0, str(_ROOT))

from app.db import Database  # noqa: E402
from app.scheduling import (  # noqa: E402
    compute_segments,
    format_utc,
    get_timezone,
    parse_hhmm,
)

SEED_SITES = [
    # code, name, IANA zone, window start, window end
    ("ny-fallback", "New York vault", "America/New_York", "01:30", "02:30"),
    ("eu-fallback", "London vault", "Europe/London", "01:15", "02:15"),
    ("sh-fixed", "Shanghai vault", "Asia/Shanghai", "02:00", "03:00"),
    ("ny-skip", "New York gap vault", "America/New_York", "02:10", "02:50"),
]


def main() -> int:
    days = int(sys.argv[1]) if len(sys.argv) > 1 else int(
        os.environ.get("SEED_CACHE_DAYS", "60")
    )
    db_path = sys.argv[2] if len(sys.argv) > 2 else os.environ.get(
        "BACKUP_DB_PATH", "./data/backups.db"
    )
    if days < 9:
        print(f"SEED_CACHE_DAYS={days} is not over the 8-day cap; nothing to prove")
        return 0

    db = Database(db_path)
    db.init()

    # Seed historical days ending YESTERDAY in real wall-clock terms, so the
    # volume also contains no row for the real current local day (the pin is
    # exercised separately by the test suite).  A few dates around DST
    # transitions are included naturally by the day range.
    end_day = date.today() - timedelta(days=1)

    with db.connection() as conn:
        existing = {
            row["code"]: row
            for row in conn.execute("SELECT * FROM sites").fetchall()
        }
        for code, name, tz_name, start_s, end_s in SEED_SITES:
            if code not in existing:
                start_min, end_min = parse_hhmm(start_s), parse_hhmm(end_s)
                conn.execute(
                    """
                    INSERT INTO sites
                        (code, name, timezone, start_min, end_min,
                         window_ver, updated_at)
                    VALUES (?, ?, ?, ?, ?, 1, ?)
                    """,
                    (code, name, tz_name, start_min, end_min,
                     format_utc(
                         datetime.now(tz=timezone.utc).replace(microsecond=0)
                     )),
                )
        sites = conn.execute("SELECT * FROM sites ORDER BY id").fetchall()

        for site in sites:
            tz = get_timezone(site["timezone"])
            start_min, end_min = site["start_min"], site["end_min"]
            for offset in range(days):
                day = end_day - timedelta(days=days - 1 - offset)
                day_str = day.isoformat()
                present = conn.execute(
                    "SELECT 1 FROM daily_windows WHERE site_id = ? AND local_date = ?",
                    (site["id"], day_str),
                ).fetchone()
                if present:
                    continue
                segments = compute_segments(tz, day, start_min, end_min)
                status = "open" if segments else "skipped"
                conn.execute(
                    """
                    INSERT INTO daily_windows
                        (site_id, local_date, window_ver, status)
                    VALUES (?, ?, ?, ?)
                    """,
                    (site["id"], day_str, site["window_ver"], status),
                )
                for seg_index, seg_start, seg_end in segments:
                    conn.execute(
                        """
                        INSERT INTO window_segments
                            (site_id, local_date, seg_index, start_utc, end_utc)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            site["id"], day_str, seg_index,
                            format_utc(seg_start), format_utc(seg_end),
                        ),
                    )

            # One dispatched task on an old day that the demo timeline never
            # touches; cache eviction must not remove it.
            dispatch_day = (end_day - timedelta(days=days - 2)).isoformat()
            has_dispatch = conn.execute(
                "SELECT 1 FROM dispatches WHERE site_id = ? AND local_date = ?",
                (site["id"], dispatch_day),
            ).fetchone()
            if not has_dispatch:
                conn.execute(
                    """
                    INSERT INTO dispatches
                        (site_id, local_date, dispatched_utc,
                         start_min, end_min)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        site["id"],
                        dispatch_day,
                        f"{dispatch_day}T02:30:00Z",
                        start_min,
                        end_min,
                    ),
                )

        print("== seeded old volume ==")
        print(f"db: {db_path}  days/site: {days}  range ending: {end_day}")
        for table in ("sites", "daily_windows", "window_segments", "dispatches"):
            n = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            print(f"  {table:16s} {n} rows")
        print("Next: docker compose up -d  (or run uvicorn with BACKUP_DB_PATH)")
        print("Then: BASE_URL=http://localhost:8000 ./demo/cleanup_watch.sh")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
