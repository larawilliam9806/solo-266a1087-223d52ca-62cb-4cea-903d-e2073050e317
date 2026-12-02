"""Tests for the per-site 8-local-day schedule cache cap.

Covers:
* cap enforcement on the materialization path (newest 8 days retained);
* a day's daily_windows row and its window_segments evicted together;
* the site's REAL current local day pinned against future drill dates;
* evicted days recomputed on schedule query / ?at= claim with unchanged DST;
* dispatches untouched and the (site, local_date) uniqueness preserved;
* old unbounded volumes drained in resumable batches, including across a
  simulated process restart, while claims keep succeeding.
"""

from __future__ import annotations

import sqlite3
import time
from datetime import date, datetime, timedelta, timezone

from fastapi.testclient import TestClient

from app.db import Database
from app.main import create_app
from app.service import Service
from app.scheduling import compute_segments, get_timezone, parse_hhmm

UTC = timezone.utc

SEED_SITES = [
    ("ny-fallback", "New York vault", "America/New_York", "01:30", "02:30"),
    ("eu-fallback", "London vault", "Europe/London", "01:15", "02:15"),
    ("sh-fixed", "Shanghai vault", "Asia/Shanghai", "02:00", "03:00"),
    ("ny-skip", "New York gap vault", "America/New_York", "02:10", "02:50"),
]
SEED_CODES = {code for code, *_ in SEED_SITES}


def utc(y, mo, d, h, mi=0):
    return f"{y:04d}-{mo:02d}-{d:02d}T{h:02d}:{mi:02d}:00Z"


def make_app(path, **kwargs):
    return create_app(db_path=str(path), **kwargs)


def create_utc_site(client: TestClient, code: str, start="02:00", end="03:00") -> int:
    r = client.post(
        "/sites",
        json={
            "code": code,
            "name": f"{code} vault",
            "timezone": "UTC",
            "window_start": start,
            "window_end": end,
        },
    )
    assert r.status_code == 201, r.text
    return r.json()["id"]


def raw_counts(path) -> dict:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        days = dict(
            conn.execute(
                "SELECT site_id, COUNT(*) FROM daily_windows GROUP BY site_id"
            ).fetchall()
        )
        segs = conn.execute("SELECT COUNT(*) FROM window_segments").fetchone()[0]
        dispatches = conn.execute("SELECT COUNT(*) FROM dispatches").fetchone()[0]
        orphans = conn.execute(
            """
            SELECT COUNT(*) FROM window_segments ws
             LEFT JOIN daily_windows dw
               ON dw.site_id = ws.site_id AND dw.local_date = ws.local_date
            WHERE dw.site_id IS NULL
            """
        ).fetchone()[0]
    finally:
        conn.close()
    return {"days": days, "segments": segs, "dispatches": dispatches, "orphans": orphans}


def build_old_volume(path, days: int = 80) -> None:
    """Create a database shaped like one written by the unbounded old version:
    the four seed sites with ``days`` historical local days each, realistic
    DST-aware segments, and one old dispatch per site."""
    db = Database(str(path))
    db.init()
    end_day = date.today() - timedelta(days=1)
    with db.connection() as conn:
        for code, name, tz_name, ws, we in SEED_SITES:
            start_min, end_min = parse_hhmm(ws), parse_hhmm(we)
            cur = conn.execute(
                """
                INSERT INTO sites
                    (code, name, timezone, start_min, end_min, window_ver, updated_at)
                VALUES (?, ?, ?, ?, ?, 1, '2026-01-01T00:00:00Z')
                """,
                (code, name, tz_name, start_min, end_min),
            )
            site_id = cur.lastrowid
            tz = get_timezone(tz_name)
            for offset in range(days):
                day = end_day - timedelta(days=days - 1 - offset)
                day_str = day.isoformat()
                segments = compute_segments(tz, day, start_min, end_min)
                conn.execute(
                    """
                    INSERT INTO daily_windows
                        (site_id, local_date, window_ver, status)
                    VALUES (?, ?, 1, ?)
                    """,
                    (site_id, day_str, "open" if segments else "skipped"),
                )
                for seg_index, seg_start, seg_end in segments:
                    conn.execute(
                        """
                        INSERT INTO window_segments
                            (site_id, local_date, seg_index, start_utc, end_utc)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            site_id,
                            day_str,
                            seg_index,
                            seg_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                            seg_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        ),
                    )
            dispatch_day = (end_day - timedelta(days=days - 2)).isoformat()
            conn.execute(
                """
                INSERT INTO dispatches
                    (site_id, local_date, dispatched_utc, start_min, end_min)
                VALUES (?, ?, ?, ?, ?)
                """,
                (site_id, dispatch_day, f"{dispatch_day}T02:30:00Z",
                 start_min, end_min),
            )


# ----------------------------------------------------------------- cap basics

def test_cap_keeps_newest_eight_and_evicts_day_and_segments_together(tmp_path):
    app = make_app(tmp_path / "cap1.db", cache_max_days=8, sweep_interval_seconds=3600)
    with TestClient(app) as client:
        sid = create_utc_site(client, "cap-utc")
        for i in range(1, 13):
            r = client.get(
                f"/sites/{sid}/schedule",
                params={"local_date": f"2026-01-{i:02d}"},
            )
            assert r.status_code == 200

        cache = client.get(f"/sites/{sid}/cache").json()
        assert cache["cached_days"] == 8
        assert [d["local_date"] for d in cache["days"]] == [
            f"2026-01-{i:02d}" for i in range(5, 13)
        ]
        assert all(d["segment_rows"] == 1 for d in cache["days"])

        stats = client.get("/cache/stats").json()
        assert stats["max_days_per_site"] == 8
        site_stats = next(s for s in stats["sites"] if s["site_id"] == sid)
        assert site_stats["cached_days"] == 8
        assert site_stats["segment_rows"] == 8
        assert site_stats["oldest_local_date"] == "2026-01-05"
        assert site_stats["newest_local_date"] == "2026-01-12"
        assert site_stats["over_limit"] is False

    # Physical consistency after the app is closed: no orphan segments and the
    # four evicted days are gone from BOTH cache tables.
    counts = raw_counts(tmp_path / "cap1.db")
    assert counts["orphans"] == 0
    conn = sqlite3.connect(f"file:{tmp_path / 'cap1.db'}?mode=ro", uri=True)
    try:
        for day in ("2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"):
            assert conn.execute(
                "SELECT COUNT(*) FROM daily_windows WHERE local_date=?", (day,)
            ).fetchone()[0] == 0
            assert conn.execute(
                "SELECT COUNT(*) FROM window_segments WHERE local_date=?", (day,)
            ).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM daily_windows").fetchone()[0] == 8
        assert conn.execute("SELECT COUNT(*) FROM window_segments").fetchone()[0] == 8
    finally:
        conn.close()


def test_cap_is_configurable_to_three_days(tmp_path):
    app = make_app(tmp_path / "cap3.db", cache_max_days=3, sweep_interval_seconds=3600)
    with TestClient(app) as client:
        sid = create_utc_site(client, "cap3")
        for i in range(1, 7):
            client.get(
                f"/sites/{sid}/schedule",
                params={"local_date": f"2026-05-{i:02d}"},
            )
        cache = client.get(f"/sites/{sid}/cache").json()
        assert cache["cached_days"] == 3
        assert [d["local_date"] for d in cache["days"]] == [
            "2026-05-04", "2026-05-05", "2026-05-06"
        ]
        assert client.get("/cache/stats").json()["max_days_per_site"] == 3


# ------------------------------------------------- recompute / claim / dispatch

def test_evicted_day_recomputes_and_claim_works_with_once_per_day(tmp_path):
    app = make_app(tmp_path / "recompute.db", cache_max_days=8,
                   sweep_interval_seconds=3600)
    with TestClient(app) as client:
        sid = create_utc_site(client, "recompute-utc")
        for i in range(1, 11):  # 2026-02-01 .. 02-10 -> keeps 02-03..02-10
            r = client.get(
                f"/sites/{sid}/schedule",
                params={"local_date": f"2026-02-{i:02d}"},
            )
            assert r.status_code == 200

        # The evicted 2026-02-01 is transparently recomputed from the current
        # window (UTC site: one [02:00,03:00) segment).
        schedule = client.get(
            f"/sites/{sid}/schedule", params={"local_date": "2026-02-01"}
        ).json()
        assert schedule["status"] == "open"
        assert schedule["segments"] == [
            {
                "segment_index": 0,
                "start_utc": "2026-02-01T02:00:00Z",
                "end_utc": "2026-02-01T03:00:00Z",
            }
        ]

        r1 = client.post(f"/claims?at={utc(2026, 2, 1, 2, 30)}")
        assert r1.status_code == 200, r1.text
        task = r1.json()
        assert task["site_code"] == "recompute-utc"
        assert task["local_date"] == "2026-02-01"
        assert task["window_start"] == "02:00"

        # Same site + same local day still dispatches exactly once.
        r2 = client.post(f"/claims?at={utc(2026, 2, 1, 2, 31)}")
        assert r2.status_code == 409

        found = client.get(
            "/dispatches", params={"site_id": sid, "local_date": "2026-02-01"}
        ).json()
        assert len(found) == 1
        assert found[0]["window_start"] == "02:00"
        assert found[0]["window_end"] == "03:00"

        # Cache stayed bounded despite the re-materialization and claim.
        assert client.get(f"/sites/{sid}/cache").json()["cached_days"] == 8

    counts = raw_counts(tmp_path / "recompute.db")
    assert counts["orphans"] == 0
    assert counts["dispatches"] == 1


def test_dst_segments_remain_correct_after_eviction(tmp_path):
    app = make_app(tmp_path / "dst.db", cache_max_days=8, sweep_interval_seconds=3600)
    with TestClient(app) as client:
        sid = next(
            s["id"] for s in client.get("/sites").json()
            if s["code"] == "ny-fallback"
        )
        # The fall-back day initially has two segments.
        before = client.get(
            f"/sites/{sid}/schedule", params={"local_date": "2026-11-01"}
        ).json()
        assert len(before["segments"]) == 2

        # Nine later days push 2026-11-01 out of the newest-8 window.
        for day in range(10, 19):
            r = client.get(
                f"/sites/{sid}/schedule",
                params={"local_date": f"2026-11-{day:02d}"},
            )
            assert r.status_code == 200
        retained = [d["local_date"] for d in client.get(f"/sites/{sid}/cache").json()["days"]]
        assert "2026-11-01" not in retained
        assert len(retained) == 8

        # Re-query the evicted DST day: fold round-trip rules unchanged.
        again = client.get(
            f"/sites/{sid}/schedule", params={"local_date": "2026-11-01"}
        ).json()
        assert [(s["start_utc"], s["end_utc"]) for s in again["segments"]] == [
            ("2026-11-01T05:30:00Z", "2026-11-01T06:00:00Z"),
            ("2026-11-01T06:30:00Z", "2026-11-01T07:30:00Z"),
        ]

        # Both repeated periods are still claimable in principle, but the
        # site is dispatched only once for the local day.
        r1 = client.post(f"/claims?at={utc(2026, 11, 1, 5, 45)}")
        assert r1.status_code == 200, r1.text
        assert r1.json()["site_code"] == "ny-fallback"
        assert r1.json()["segment_index"] == 0
        r2 = client.post(f"/claims?at={utc(2026, 11, 1, 6, 45)}")
        assert r2.status_code == 409

        dispatches = client.get(
            "/dispatches", params={"site_id": sid, "local_date": "2026-11-01"}
        ).json()
        assert len(dispatches) == 1


# ------------------------------------------------------------- real-today pin

def test_real_current_local_day_pinned_against_future_drills(tmp_path, monkeypatch):
    frozen = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
    monkeypatch.setattr("app.service.now_utc", lambda: frozen)

    app = make_app(tmp_path / "pin.db", cache_max_days=8, sweep_interval_seconds=3600)
    with TestClient(app) as client:
        sid = create_utc_site(client, "pin-utc")

        # The genuinely current real local day is materialized first.
        assert client.get(
            f"/sites/{sid}/schedule", params={"local_date": "2026-12-02"}
        ).status_code == 200

        # Nine FUTURE drill dates (newer than real today) try to crowd it out.
        future_days = [
            (date(2027, 1, 1) + timedelta(days=i)).isoformat() for i in range(9)
        ]
        for day in future_days:
            assert client.get(
                f"/sites/{sid}/schedule", params={"local_date": day}
            ).status_code == 200

        cache = client.get(f"/sites/{sid}/cache").json()
        dates = [d["local_date"] for d in cache["days"]]
        assert cache["cached_days"] == 8
        # Real today is pinned; the two oldest future drills are evicted.
        assert dates == [
            "2026-12-02",
            "2027-01-03", "2027-01-04", "2027-01-05", "2027-01-06",
            "2027-01-07", "2027-01-08", "2027-01-09",
        ]
        today_entry = next(d for d in cache["days"] if d["local_date"] == "2026-12-02")
        assert today_entry["segment_rows"] == 1

        stats = next(
            s for s in client.get("/cache/stats").json()["sites"]
            if s["site_id"] == sid
        )
        assert stats["real_today_local_date"] == "2026-12-02"
        assert stats["over_limit"] is False


# --------------------------------------------- old volume: batches + restart

def test_old_volume_cleanup_batches_are_resumable_and_dispatches_survive(tmp_path):
    path = tmp_path / "old.db"
    build_old_volume(path, days=30)
    before = raw_counts(path)
    assert all(n == 30 for n in before["days"].values())
    assert before["dispatches"] == 4

    # First process generation: one small batch per site.
    svc = Service(Database(str(path)), cache_max_days=8, cleanup_batch_days=5)
    sweep1 = svc.cleanup_sweep(batch_days=5)
    assert sweep1["sites_checked"] == 4
    assert sweep1["sites_over_limit"] == 4
    assert sweep1["days_deleted"] == 20  # 5 days x 4 sites
    mid = raw_counts(path)
    assert all(n == 25 for n in mid["days"].values())
    assert mid["orphans"] == 0
    assert mid["dispatches"] == 4  # cleanup never touches dispatches

    # Simulate interruption + restart: a brand-new Service/Database handle on
    # the same file finishes the job in further committed batches.
    svc2 = Service(Database(str(path)), cache_max_days=8, cleanup_batch_days=7)
    agg = svc2.cleanup_until_settled(batch_days=7)
    assert agg["days_deleted"] == 68  # (25 -> 8) x 4
    assert all(s["cached_days"] <= 8 for s in agg["stats"]["sites"])

    after = raw_counts(path)
    assert all(n == 8 for n in after["days"].values())
    assert after["orphans"] == 0
    assert after["dispatches"] == 4
    # Seeded dispatch dates were among the evicted oldest days but remain
    # queryable through the service.
    dispatch_day = (date.today() - timedelta(days=1) - timedelta(days=28)).isoformat()
    found = svc2.list_dispatches(local_date=dispatch_day)
    assert len(found) == 4
    assert {d["site_code"] for d in found} == SEED_CODES


def test_janitor_api_cleans_old_volume_while_claims_continue(tmp_path):
    path = tmp_path / "live-old.db"
    build_old_volume(path, days=80)

    app = make_app(
        path,
        cache_max_days=8,
        sweep_interval_seconds=0.02,
        cleanup_batch_days=4,
    )
    with TestClient(app) as client:
        stats = client.get("/cache/stats").json()
        seed_stats = [s for s in stats["sites"] if s["code"] in SEED_CODES]
        assert all(s["cached_days"] > 8 for s in seed_stats)
        assert stats["janitor"]["state"] == "running"

        # A brand-new site claims normally while the old cache is draining.
        live_id = create_utc_site(client, "live-during-cleanup", "12:00", "13:00")
        r1 = client.post(f"/claims?at={utc(2026, 6, 15, 12, 30)}")
        assert r1.status_code == 200, r1.text
        assert r1.json()["site_code"] == "live-during-cleanup"
        r2 = client.post(f"/claims?at={utc(2026, 6, 15, 12, 31)}")
        assert r2.status_code == 409

        # Wait for the background sweep (+ write-path cap) to settle.
        settled = None
        deadline = time.time() + 20
        while time.time() < deadline:
            st = client.get("/cache/stats").json()
            seeds = [s for s in st["sites"] if s["code"] in SEED_CODES]
            if all(s["cached_days"] <= 8 for s in seeds):
                settled = st
                break
            time.sleep(0.05)
        assert settled is not None, "janitor did not settle the old volume"
        assert settled["janitor"]["days_deleted"] > 0

        # Old dispatched tasks from the volume are still there and queryable.
        all_dispatches = client.get("/dispatches").json()
        seed_dispatch_codes = {
            d["site_code"] for d in all_dispatches if d["site_code"] in SEED_CODES
        }
        assert seed_dispatch_codes == SEED_CODES
        live_dispatch = client.get(
            "/dispatches", params={"site_id": live_id, "local_date": "2026-06-15"}
        ).json()
        assert len(live_dispatch) == 1

    counts = raw_counts(path)
    assert counts["orphans"] == 0
    assert counts["dispatches"] == 5  # 4 legacy + 1 live


def test_cleanup_resumes_after_process_restart(tmp_path):
    path = tmp_path / "restart-old.db"
    build_old_volume(path, days=120)

    # First process generation: let the janitor delete a few batches, then
    # shut the app down abruptly-ish via lifespan shutdown.
    app_a = make_app(
        path,
        cache_max_days=8,
        sweep_interval_seconds=0.05,
        cleanup_batch_days=3,
    )
    with TestClient(app_a) as client_a:
        partial = None
        deadline = time.time() + 10
        while time.time() < deadline:
            st = client_a.get("/cache/stats").json()
            seeds = [s for s in st["sites"] if s["code"] in SEED_CODES]
            if (
                st["janitor"]["sweeps"] >= 3
                and any(s["cached_days"] > 8 for s in seeds)
            ):
                partial = st
                break
            time.sleep(0.02)
        assert partial is not None, "janitor never made partial progress"
        assert sum(s["cached_days"] for s in partial["sites"]
                   if s["code"] in SEED_CODES) < 4 * 120

    # Process restart: a fresh app/janitor on the same volume finishes cleanup.
    app_b = make_app(
        path,
        cache_max_days=8,
        sweep_interval_seconds=0.05,
        cleanup_batch_days=3,
    )
    with TestClient(app_b) as client_b:
        settled = None
        deadline = time.time() + 20
        while time.time() < deadline:
            st = client_b.get("/cache/stats").json()
            seeds = [s for s in st["sites"] if s["code"] in SEED_CODES]
            if all(s["cached_days"] <= 8 for s in seeds):
                settled = st
                break
            time.sleep(0.05)
        assert settled is not None, "cleanup did not complete after restart"
        assert all(s["cached_days"] == 8 for s in settled["sites"]
                   if s["code"] in SEED_CODES)
        dispatches = client_b.get("/dispatches").json()
        assert len([d for d in dispatches if d["site_code"] in SEED_CODES]) == 4

    counts = raw_counts(path)
    assert all(n == 8 for code_id, n in counts["days"].items()
               if code_id <= 4)
    assert counts["orphans"] == 0
    assert counts["dispatches"] == 4


# ------------------------------------------------------------------- endpoints

def test_cache_stats_and_cleanup_endpoint(tmp_path):
    app = make_app(tmp_path / "endpoints.db")
    with TestClient(app) as client:
        stats = client.get("/cache/stats")
        assert stats.status_code == 200
        body = stats.json()
        assert body["max_days_per_site"] == 8
        assert len(body["sites"]) == 4
        assert body["janitor"]["state"] == "running"

        cleanup = client.post("/cache/cleanup")
        assert cleanup.status_code == 200
        assert cleanup.json()["sweep"]["sites_over_limit"] == 0

        assert client.get("/sites/999/cache").status_code == 404
        # Unknown site schedule still 404 as before.
        assert client.get("/sites/999/schedule", params={"local_date": "2026-01-01"}).status_code == 404
