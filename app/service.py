"""Business logic: window materialization, claiming, window edits."""

from __future__ import annotations

import sqlite3
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

from .db import Database
from .scheduling import (
    compute_segments,
    format_utc,
    get_timezone,
    hhmm,
    local_date_at,
    parse_hhmm,
)

UTC = timezone.utc
WINDOW_FLOOR_MIN = 1  # a window must contain at least one minute

# The materialized schedule is a disposable cache: every (site, local day)
# row in daily_windows plus its window_segments can be recomputed from the
# site's current window and the IANA timezone.  The cache is bounded to this
# many local days PER SITE so long drill histories cannot grow SQLite without
# limit.  Eviction is oldest-local-date first, with the site's real current
# local day pinned (drills using an arbitrary ?at= must never evict it).
DEFAULT_CACHE_MAX_DAYS = 8
# Old-volume cleanup runs in small committed batches: one batch deletes at
# most this many excess days per site per transaction, so live claims keep
# running and an interrupted sweep simply resumes from the rows left behind.
DEFAULT_CLEANUP_BATCH_DAYS = 25


def now_utc() -> datetime:
    return datetime.now(tz=UTC).replace(microsecond=0)


def parse_utc_instant(value: str) -> datetime:
    """Parse an ISO-8601 instant; treat a missing offset as UTC."""
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, AttributeError) as exc:
        raise ValueError(f"invalid UTC instant: {value!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).replace(microsecond=0)


def validate_window(start_min: int, end_min: int) -> None:
    if not (0 <= start_min < end_min <= 24 * 60):
        raise ValueError(
            "window must satisfy 0 <= start < end <= 24:00 and not cross midnight"
        )
    if end_min - start_min < WINDOW_FLOOR_MIN:
        raise ValueError("window must be at least one minute long")


class Service:
    def __init__(
        self,
        db: Database,
        cache_max_days: int = DEFAULT_CACHE_MAX_DAYS,
        cleanup_batch_days: int = DEFAULT_CLEANUP_BATCH_DAYS,
    ):
        self.db = db
        self.cache_max_days = max(1, int(cache_max_days))
        self.cleanup_batch_days = max(1, int(cleanup_batch_days))

    # ------------------------------------------------------------------ sites

    def create_site(
        self, code: str, name: str, timezone_name: str, start: str, end: str
    ) -> dict:
        tz = get_timezone(timezone_name)  # raises ValueError on unknown zone
        start_min, end_min = parse_hhmm(start), parse_hhmm(end)
        validate_window(start_min, end_min)
        ts = format_utc(now_utc())
        with self.db.lock, self.db.connection() as conn:
            try:
                cur = conn.execute(
                    """
                    INSERT INTO sites
                        (code, name, timezone, start_min, end_min, window_ver,
                         updated_at)
                    VALUES (?, ?, ?, ?, ?, 1, ?)
                    """,
                    (code, name, timezone_name, start_min, end_min, ts),
                )
            except sqlite3.IntegrityError as exc:
                raise ValueError(f"site code {code!r} already exists") from exc
            site_id = cur.lastrowid
        return self.get_site(site_id)

    def list_sites(self) -> list[dict]:
        with self.db.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM sites ORDER BY code"
            ).fetchall()
        return [_site_dict(row) for row in rows]

    def get_site(self, site_id: int) -> dict:
        with self.db.connection() as conn:
            row = conn.execute(
                "SELECT * FROM sites WHERE id = ?", (site_id,)
            ).fetchone()
        if row is None:
            raise KeyError(f"site {site_id} not found")
        return _site_dict(row)

    def update_window(self, site_id: int, start: str, end: str) -> dict:
        """Commit a new minute-granular window.

        Already dispatched tasks are untouched.  Materialized days from the
        current local day onward are invalidated so the next claim (or
        schedule view) regenerates them from the new window; past days keep
        the segments that were in force at the time.
        """
        start_min, end_min = parse_hhmm(start), parse_hhmm(end)
        validate_window(start_min, end_min)
        ts = format_utc(now_utc())
        with self.db.lock, self.db.connection() as conn:
            row = conn.execute(
                "SELECT * FROM sites WHERE id = ?", (site_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"site {site_id} not found")
            conn.execute(
                """
                UPDATE sites
                   SET start_min = ?, end_min = ?,
                       window_ver = window_ver + 1, updated_at = ?
                 WHERE id = ?
                """,
                (start_min, end_min, ts, site_id),
            )
            today = local_date_at(
                now_utc(), get_timezone(row["timezone"])
            ).isoformat()
            conn.execute(
                "DELETE FROM window_segments WHERE site_id = ? AND local_date >= ?",
                (site_id, today),
            )
            conn.execute(
                "DELETE FROM daily_windows WHERE site_id = ? AND local_date >= ?",
                (site_id, today),
            )
        return self.get_site(site_id)

    # ------------------------------------------------------------- materialize

    def ensure_day(
        self, conn: sqlite3.Connection, site: sqlite3.Row, day: date
    ) -> sqlite3.Row:
        """Make sure (site, day) is materialized for the current window ver."""
        day_str = day.isoformat()
        row = conn.execute(
            "SELECT * FROM daily_windows WHERE site_id = ? AND local_date = ?",
            (site["id"], day_str),
        ).fetchone()
        if row is not None and row["window_ver"] == site["window_ver"]:
            # Keep the bounded cache honest even when this day was already
            # materialized (e.g. a legacy over-limit volume before the
            # background sweep catches up).  The requested day is protected.
            self.enforce_cache_cap(conn, site, keep_dates=(day_str,))
            return row

        tz = get_timezone(site["timezone"])
        segments = compute_segments(
            tz, day, site["start_min"], site["end_min"]
        )
        if row is not None:  # stale version: replace
            conn.execute(
                "DELETE FROM window_segments WHERE site_id = ? AND local_date = ?",
                (site["id"], day_str),
            )
            conn.execute(
                "DELETE FROM daily_windows WHERE site_id = ? AND local_date = ?",
                (site["id"], day_str),
            )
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
                    site["id"],
                    day_str,
                    seg_index,
                    format_utc(seg_start),
                    format_utc(seg_end),
                ),
            )
        row = conn.execute(
            "SELECT * FROM daily_windows WHERE site_id = ? AND local_date = ?",
            (site["id"], day_str),
        ).fetchone()
        # The day just (re)generated must survive this request even when
        # inserting it overflowed the cap; the real local today is pinned
        # inside enforce_cache_cap as well.
        self.enforce_cache_cap(conn, site, keep_dates=(day_str,))
        return row

    def ensure_current_days(self, conn: sqlite3.Connection, at: datetime) -> None:
        """Materialize today's local window for every site (set-based claim)."""
        sites = conn.execute("SELECT * FROM sites").fetchall()
        for site in sites:
            tz = get_timezone(site["timezone"])
            day = local_date_at(at, tz)
            self.ensure_day(conn, site, day)

    # ------------------------------------------------------------- cache cap

    def real_local_date(
        self, site: sqlite3.Row, now: datetime | None = None
    ) -> date:
        """The site's REAL current local calendar date from the wall clock.

        This deliberately uses real UTC now, never the ``at`` override of a
        drill request, so historical/future drill access cannot redefine the
        pinned "today" that must not be evicted.
        """
        instant = now or now_utc()
        return local_date_at(instant, get_timezone(site["timezone"]))

    def cache_stats(self, now: datetime | None = None) -> dict:
        """Per-site retained-day counts and cap status (observability/demo)."""
        instant = now or now_utc()
        with self.db.connection() as conn:
            sites = conn.execute("SELECT * FROM sites ORDER BY id").fetchall()
            site_stats: list[dict] = []
            for site in sites:
                counts = conn.execute(
                    """
                    SELECT COUNT(*) AS days,
                           MIN(local_date) AS oldest,
                           MAX(local_date) AS newest
                      FROM daily_windows
                     WHERE site_id = ?
                    """,
                    (site["id"],),
                ).fetchone()
                seg_count = conn.execute(
                    "SELECT COUNT(*) AS n FROM window_segments WHERE site_id = ?",
                    (site["id"],),
                ).fetchone()["n"]
                pinned = self.real_local_date(site, instant).isoformat()
                days = counts["days"]
                site_stats.append(
                    {
                        "site_id": site["id"],
                        "code": site["code"],
                        "timezone": site["timezone"],
                        "cached_days": days,
                        "segment_rows": seg_count,
                        "oldest_local_date": counts["oldest"],
                        "newest_local_date": counts["newest"],
                        "real_today_local_date": pinned,
                        "max_days": self.cache_max_days,
                        "over_limit": days > self.cache_max_days,
                    }
                )
        return {
            "max_days_per_site": self.cache_max_days,
            "utc_now": format_utc(instant),
            "sites": site_stats,
        }

    def cache_days(self, site_id: int) -> dict:
        """List the local days currently retained in the cache for a site
        (oldest first), together with per-day segment counts."""
        with self.db.connection() as conn:
            site = conn.execute(
                "SELECT * FROM sites WHERE id = ?", (site_id,)
            ).fetchone()
            if site is None:
                raise KeyError(f"site {site_id} not found")
            rows = conn.execute(
                """
                SELECT dw.local_date, dw.status,
                       (SELECT COUNT(*) FROM window_segments ws
                         WHERE ws.site_id = dw.site_id
                           AND ws.local_date = dw.local_date) AS seg_count
                  FROM daily_windows dw
                 WHERE dw.site_id = ?
                 ORDER BY dw.local_date ASC
                """,
                (site_id,),
            ).fetchall()
        return {
            "site_id": site["id"],
            "code": site["code"],
            "timezone": site["timezone"],
            "max_days": self.cache_max_days,
            "cached_days": len(rows),
            "days": [
                {
                    "local_date": r["local_date"],
                    "status": r["status"],
                    "segment_rows": r["seg_count"],
                }
                for r in rows
            ],
        }

    @staticmethod
    def _delete_cache_days(
        conn: sqlite3.Connection, site_id: int, dates: list[str]
    ) -> int:
        """Evict whole local days: each ``daily_windows`` row and all of its
        ``window_segments`` rows are deleted together in the caller's
        transaction (co-atomic retention/eviction).  ``dispatches`` is never
        touched — dispatched tasks stay queryable forever."""
        if not dates:
            return 0
        marks = ",".join("?" for _ in dates)
        params: list = [site_id, *dates]
        conn.execute(
            f"DELETE FROM window_segments "
            f"WHERE site_id = ? AND local_date IN ({marks})",
            params,
        )
        conn.execute(
            f"DELETE FROM daily_windows "
            f"WHERE site_id = ? AND local_date IN ({marks})",
            params,
        )
        return len(dates)

    @staticmethod
    def _eviction_candidates(
        conn: sqlite3.Connection,
        site_id: int,
        *,
        protected: tuple[str, ...] | list[str],
        limit: int,
    ) -> list[str]:
        """Oldest local dates available for eviction, excluding protected
        dates (real today pin and/or the day currently being served)."""
        protected = tuple(dict.fromkeys(d for d in protected if d))
        if protected:
            marks = ",".join("?" for _ in protected)
            rows = conn.execute(
                f"""
                SELECT local_date FROM daily_windows
                 WHERE site_id = ?
                   AND local_date NOT IN ({marks})
                 ORDER BY local_date ASC
                 LIMIT ?
                """,
                [site_id, *protected, limit],
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT local_date FROM daily_windows
                 WHERE site_id = ?
                 ORDER BY local_date ASC
                 LIMIT ?
                """,
                (site_id, limit),
            ).fetchall()
        return [r["local_date"] for r in rows]

    def enforce_cache_cap(
        self,
        conn: sqlite3.Connection,
        site: sqlite3.Row,
        *,
        keep_dates: tuple[str, ...] | list[str] = (),
        now: datetime | None = None,
    ) -> list[str]:
        """Trim one site's cache to at most ``cache_max_days`` inside the
        caller's transaction.

        Eviction is oldest-local-date first.  The site's real current local
        day is always pinned and ``keep_dates`` (the day the current request
        is reading/materializing) is exempt, so a schedule query or claim can
        never lose the day it just produced.  Returns the evicted dates.
        """
        total = conn.execute(
            "SELECT COUNT(*) AS c FROM daily_windows WHERE site_id = ?",
            (site["id"],),
        ).fetchone()["c"]
        if total <= self.cache_max_days:
            return []
        pinned = self.real_local_date(site, now).isoformat()
        protected = [pinned, *keep_dates]
        dates = self._eviction_candidates(
            conn,
            site["id"],
            protected=protected,
            limit=total - self.cache_max_days,
        )
        self._delete_cache_days(conn, site["id"], dates)
        return dates

    def cleanup_sweep(
        self,
        *,
        batch_days: int | None = None,
        now: datetime | None = None,
    ) -> dict:
        """One resumable cleanup pass over all sites.

        For each over-cap site a single oldest-first batch of at most
        ``batch_days`` excess days is deleted in its own
        ``BEGIN IMMEDIATE`` transaction.  Because every batch is committed
        independently and the next pass re-derives what is still over limit,
        a process interruption / restart simply continues the cleanup.  Short
        batches plus the process write lock let concurrent claims proceed.
        """
        batch = (
            self.cleanup_batch_days
            if batch_days is None
            else max(1, int(batch_days))
        )
        instant = now or now_utc()
        result: dict = {
            "sites_checked": 0,
            "sites_over_limit": 0,
            "days_deleted": 0,
            "sites": [],
        }
        with self.db.connection() as conn:
            sites = conn.execute("SELECT * FROM sites ORDER BY id").fetchall()
        for site in sites:
            result["sites_checked"] += 1
            with self.db.lock, self.db.write_transaction() as conn:
                total = conn.execute(
                    "SELECT COUNT(*) AS c FROM daily_windows WHERE site_id = ?",
                    (site["id"],),
                ).fetchone()["c"]
                if total <= self.cache_max_days:
                    continue
                result["sites_over_limit"] += 1
                pinned = self.real_local_date(site, instant).isoformat()
                take = min(batch, total - self.cache_max_days)
                dates = self._eviction_candidates(
                    conn, site["id"], protected=[pinned], limit=take
                )
                deleted = self._delete_cache_days(conn, site["id"], dates)
                result["days_deleted"] += deleted
                result["sites"].append(
                    {
                        "site_id": site["id"],
                        "code": site["code"],
                        "evicted_dates": dates,
                        "cached_days_after": total - deleted,
                    }
                )
        return result

    def cleanup_until_settled(
        self,
        *,
        batch_days: int | None = None,
        now: datetime | None = None,
        max_rounds: int = 10000,
    ) -> dict:
        """Repeat batched sweeps until every site is within the cap.

        Used by tests, verification scripts and optional operators; the
        running service performs one sweep per janitor tick instead.
        """
        aggregate: dict = {"rounds": 0, "days_deleted": 0, "sweeps": []}
        for _ in range(max_rounds):
            sweep = self.cleanup_sweep(batch_days=batch_days, now=now)
            aggregate["rounds"] += 1
            aggregate["days_deleted"] += sweep["days_deleted"]
            aggregate["sweeps"].append(sweep)
            if sweep["sites_over_limit"] == 0:
                break
        else:  # pragma: no cover - defensive
            raise RuntimeError("cache cleanup did not settle within max_rounds")
        aggregate["stats"] = self.cache_stats(now=now)
        return aggregate

    # ------------------------------------------------------------------ claim

    def claim(self, at: datetime | None = None) -> dict | None:
        """Hand out one task: an in-window site not dispatched on its local day.

        The selection itself is one indexed SQL query over materialized
        segments — no per-site scanning by the caller.  A single
        ``BEGIN IMMEDIATE`` transaction plus the UNIQUE(site_id, local_date)
        index makes concurrent claims safe; losing the race (or finding
        nothing) returns ``None``.
        """
        instant = (at or now_utc()).astimezone(UTC).replace(microsecond=0)
        now_str = format_utc(instant)
        # Manual transaction control (BEGIN IMMEDIATE), so the connection is
        # opened explicitly and closed in finally instead of via the context
        # manager, which would double-manage the transaction.
        with self.db.lock:
            conn = self.db.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    self.ensure_current_days(conn, instant)
                    row = conn.execute(
                        """
                        SELECT s.id AS site_id, s.code, s.name, s.timezone,
                               s.start_min, s.end_min, ws.local_date,
                               ws.seg_index, ws.start_utc, ws.end_utc
                          FROM window_segments ws
                          JOIN sites s ON s.id = ws.site_id
                         WHERE ws.start_utc <= ? AND ? < ws.end_utc
                           AND NOT EXISTS (
                                 SELECT 1 FROM dispatches d
                                  WHERE d.site_id = ws.site_id
                                    AND d.local_date = ws.local_date
                           )
                         ORDER BY ws.start_utc, ws.site_id, ws.seg_index
                         LIMIT 1
                        """,
                        (now_str, now_str),
                    ).fetchone()
                    if row is None:
                        conn.execute("COMMIT")
                        return None
                    try:
                        conn.execute(
                            """
                            INSERT INTO dispatches
                                (site_id, local_date, dispatched_utc,
                                 start_min, end_min)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (
                                row["site_id"],
                                row["local_date"],
                                now_str,
                                row["start_min"],
                                row["end_min"],
                            ),
                        )
                    except sqlite3.IntegrityError:
                        # Another worker won the race (e.g. separate process).
                        conn.execute("ROLLBACK")
                        return None
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
            finally:
                conn.close()
        return {
            "site_id": row["site_id"],
            "site_code": row["code"],
            "site_name": row["name"],
            "timezone": row["timezone"],
            "local_date": row["local_date"],
            "segment_index": row["seg_index"],
            "window_start": hhmm(row["start_min"]),
            "window_end": hhmm(row["end_min"]),
            "segment_start_utc": row["start_utc"],
            "segment_end_utc": row["end_utc"],
            "dispatched_at_utc": now_str,
        }

    # ------------------------------------------------------------------ views

    def list_dispatches(
        self, site_id: int | None = None, local_date: str | None = None
    ) -> list[dict]:
        clauses, params = [], []
        if site_id is not None:
            clauses.append("d.site_id = ?")
            params.append(site_id)
        if local_date is not None:
            # validate format
            date.fromisoformat(local_date)
            clauses.append("d.local_date = ?")
            params.append(local_date)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self.db.connection() as conn:
            rows = conn.execute(
                f"""
                SELECT d.*, s.code AS site_code, s.name AS site_name,
                       s.timezone
                  FROM dispatches d
                  JOIN sites s ON s.id = d.site_id
                {where}
                 ORDER BY d.dispatched_utc, d.id
                """,
                params,
            ).fetchall()
        return [
            {
                "dispatch_id": r["id"],
                "site_id": r["site_id"],
                "site_code": r["site_code"],
                "site_name": r["site_name"],
                "timezone": r["timezone"],
                "local_date": r["local_date"],
                "dispatched_at_utc": r["dispatched_utc"],
                "window_start": hhmm(r["start_min"]),
                "window_end": hhmm(r["end_min"]),
            }
            for r in rows
        ]

    def day_schedule(self, site_id: int, day: date) -> dict:
        """Inspect the materialized window for one site/local day (for demos)."""
        with self.db.lock, self.db.connection() as conn:
            site = conn.execute(
                "SELECT * FROM sites WHERE id = ?", (site_id,)
            ).fetchone()
            if site is None:
                raise KeyError(f"site {site_id} not found")
            dw = self.ensure_day(conn, site, day)
            segs = conn.execute(
                """
                SELECT seg_index, start_utc, end_utc
                  FROM window_segments
                 WHERE site_id = ? AND local_date = ?
                 ORDER BY seg_index
                """,
                (site_id, day.isoformat()),
            ).fetchall()
        return {
            "site_id": site["id"],
            "site_code": site["code"],
            "timezone": site["timezone"],
            "local_date": day.isoformat(),
            "window_start": hhmm(site["start_min"]),
            "window_end": hhmm(site["end_min"]),
            "window_version": site["window_ver"],
            "status": dw["status"],
            "segments": [
                {
                    "segment_index": r["seg_index"],
                    "start_utc": r["start_utc"],
                    "end_utc": r["end_utc"],
                }
                for r in segs
            ],
        }


def _site_dict(row: sqlite3.Row) -> dict:
    return {
        "id": row["id"],
        "code": row["code"],
        "name": row["name"],
        "timezone": row["timezone"],
        "window_start": hhmm(row["start_min"]),
        "window_end": hhmm(row["end_min"]),
        "window_version": row["window_ver"],
        "updated_at": row["updated_at"],
    }
