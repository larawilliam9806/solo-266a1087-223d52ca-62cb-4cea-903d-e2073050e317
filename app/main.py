"""FastAPI dispatch API for daily snapshot backups.

Endpoints
---------
GET  /health
GET  /sites
POST /sites
PATCH /sites/{id}/window
POST /claims                       ?at=2026-11-01T06:45:00Z (demo override)
GET  /dispatches                   ?site_id=&local_date=
GET  /sites/{id}/schedule          ?local_date=2026-11-01 (segment inspection)
GET  /sites/{id}/cache             list the local days currently retained
GET  /cache/stats                  per-site retained-day counts vs the cap
POST /cache/cleanup                run one resumable cache-sweep batch now
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from datetime import date

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .cache import CacheJanitor
from .db import Database
from .service import (
    DEFAULT_CACHE_MAX_DAYS,
    DEFAULT_CLEANUP_BATCH_DAYS,
    Service,
    now_utc,
    parse_utc_instant,
)
from .scheduling import format_utc

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("app.main")

# Container images set BACKUP_DB_PATH=/data explicitly (see Dockerfile);
# a relative default keeps local runs and the test suite writable.
DB_PATH = os.environ.get("BACKUP_DB_PATH", "./data/backups.db")


def _env_int(name: str, default: int, *, minimum: int = 1) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        logger.warning("invalid %s=%r; falling back to %s", name, raw, default)
        return default


CACHE_MAX_DAYS = _env_int("SCHEDULE_CACHE_MAX_DAYS", DEFAULT_CACHE_MAX_DAYS)
CACHE_BATCH_DAYS = _env_int("CACHE_CLEANUP_BATCH_DAYS", DEFAULT_CLEANUP_BATCH_DAYS)
try:
    CACHE_SWEEP_INTERVAL = float(os.environ.get("CACHE_SWEEP_INTERVAL_SECONDS", "1.0"))
    if CACHE_SWEEP_INTERVAL <= 0:
        CACHE_SWEEP_INTERVAL = 1.0
except ValueError:
    logger.warning(
        "invalid CACHE_SWEEP_INTERVAL_SECONDS=%r; falling back to 1.0",
        os.environ.get("CACHE_SWEEP_INTERVAL_SECONDS"),
    )
    CACHE_SWEEP_INTERVAL = 1.0

SEED_SITES = [
    # code, name, IANA zone, window start, window end
    ("ny-fallback", "New York vault", "America/New_York", "01:30", "02:30"),
    ("eu-fallback", "London vault", "Europe/London", "01:15", "02:15"),
    ("sh-fixed", "Shanghai vault", "Asia/Shanghai", "02:00", "03:00"),
    ("ny-skip", "New York gap vault", "America/New_York", "02:10", "02:50"),
]


# --------------------------------------------------------------------- models

class SiteCreate(BaseModel):
    code: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._-]+$")
    name: str = Field(min_length=1, max_length=128)
    timezone: str = Field(min_length=1, max_length=64)
    window_start: str = Field(description="Local wall clock HH:MM")
    window_end: str = Field(description="Local wall clock HH:MM, same local day")


class WindowUpdate(BaseModel):
    window_start: str
    window_end: str


# ---------------------------------------------------------------- app wiring

def create_app(
    db_path: str = DB_PATH,
    *,
    cache_max_days: int | None = None,
    cleanup_batch_days: int | None = None,
    sweep_interval_seconds: float | None = None,
) -> FastAPI:
    db = Database(db_path)
    db.init()
    service = Service(
        db,
        cache_max_days=CACHE_MAX_DAYS if cache_max_days is None else cache_max_days,
        cleanup_batch_days=(
            CACHE_BATCH_DAYS if cleanup_batch_days is None else cleanup_batch_days
        ),
    )
    janitor = CacheJanitor(
        service,
        interval_seconds=(
            CACHE_SWEEP_INTERVAL
            if sweep_interval_seconds is None
            else sweep_interval_seconds
        ),
        batch_days=cleanup_batch_days,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # Seed demo sites only on an empty database; restarts (including an
        # old unbounded-volume upgrade) keep all existing state.
        if not service.list_sites():
            for code, name, tz, start, end in SEED_SITES:
                service.create_site(code, name, tz, start, end)
        # Drain over-limit legacy cache in resumable background batches while
        # the API keeps serving claims.
        janitor.start()
        try:
            yield
        finally:
            janitor.stop()

    app = FastAPI(
        title="Daily snapshot dispatch API",
        version="1.1.0",
        lifespan=lifespan,
    )
    app.state.service = service
    app.state.janitor = janitor

    @app.get("/health")
    def health():
        return {"status": "ok", "utc_now": format_utc(now_utc())}

    @app.get("/sites")
    def list_sites():
        return service.list_sites()

    @app.post("/sites", status_code=201)
    def create_site(payload: SiteCreate):
        try:
            return service.create_site(
                payload.code,
                payload.name,
                payload.timezone,
                payload.window_start,
                payload.window_end,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.patch("/sites/{site_id}/window")
    def update_window(site_id: int, payload: WindowUpdate):
        try:
            return service.update_window(
                site_id, payload.window_start, payload.window_end
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/claims")
    def claim(at: str | None = Query(default=None, description="UTC instant override for demos")):
        try:
            instant = parse_utc_instant(at) if at is not None else None
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        task = service.claim(instant)
        if task is None:
            raise HTTPException(
                status_code=409,
                detail="no site is currently inside an unclaimed daily window",
            )
        return task

    @app.get("/dispatches")
    def list_dispatches(
        site_id: int | None = None,
        local_date: str | None = Query(default=None, description="YYYY-MM-DD local date"),
    ):
        if local_date is not None:
            try:
                date.fromisoformat(local_date)
            except ValueError as exc:
                raise HTTPException(
                    status_code=400, detail="local_date must be YYYY-MM-DD"
                ) from exc
        try:
            return service.list_dispatches(site_id, local_date)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/sites/{site_id}/schedule")
    def day_schedule(
        site_id: int,
        local_date: str = Query(description="YYYY-MM-DD local date"),
    ):
        try:
            day = date.fromisoformat(local_date)
        except ValueError as exc:
            raise HTTPException(
                status_code=400, detail="local_date must be YYYY-MM-DD"
            ) from exc
        try:
            return service.day_schedule(site_id, day)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/cache/stats")
    def cache_stats():
        """Per-site retained local-day counts versus the 8-day cap, plus
        background janitor progress (used by the cache-cap demo)."""
        return {
            **service.cache_stats(),
            "janitor": janitor.status(),
        }

    @app.get("/sites/{site_id}/cache")
    def site_cache(site_id: int):
        """List the local days currently retained for one site."""
        try:
            return service.cache_days(site_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/cache/cleanup")
    def cache_cleanup():
        """Run one resumable cleanup batch pass immediately (the background
        janitor runs these on its own tick).  Returns the pass result and
        fresh cache stats."""
        sweep = service.cleanup_sweep()
        return {"sweep": sweep, "stats": service.cache_stats(), "janitor": janitor.status()}

    return app


app = create_app()
