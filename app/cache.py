"""Background schedule-cache cleanup.

The per-request write path already enforces the per-site day cap while
materializing days.  This janitor additionally drains OLD volumes written by
earlier, unbounded versions: on startup it begins sweeping the over-limit
``daily_windows`` / ``window_segments`` cache in small committed batches.

Properties required by the rollout:

* current claims keep being served while cleanup runs — each batch is a short
  ``BEGIN IMMEDIATE`` transaction and batches are spaced by an interval;
* progress is durable per batch — a crash or container restart leaves a
  consistent, partially trimmed cache, and the next startup sweeps again
  until every site is at or below the cap (the sweep re-derives counts from
  the tables instead of remembering a cursor).
"""

from __future__ import annotations

import logging
import threading

from .service import Service, now_utc
from .scheduling import format_utc

logger = logging.getLogger("app.cache")


class CacheJanitor:
    def __init__(
        self,
        service: Service,
        *,
        interval_seconds: float = 1.0,
        batch_days: int | None = None,
    ):
        self.service = service
        self.interval_seconds = max(0.05, float(interval_seconds))
        self.batch_days = batch_days
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._stats_lock = threading.Lock()
        self._stats: dict = {
            "state": "idle",
            "sweeps": 0,
            "days_deleted": 0,
            "last_sweep_at": None,
            "last_deleted_days": 0,
            "last_over_limit_sites": 0,
            "last_error": None,
        }

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run,
            name="schedule-cache-janitor",
            daemon=True,
        )
        self._thread.start()
        logger.info(
            "schedule cache janitor started (interval=%ss, cap=%s days/site)",
            self.interval_seconds,
            self.service.cache_max_days,
        )

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout)
        with self._stats_lock:
            self._stats["state"] = "stopped"

    def status(self) -> dict:
        with self._stats_lock:
            return dict(self._stats)

    def _record(self, **updates) -> None:
        with self._stats_lock:
            self._stats.update(updates)

    def _record_sweep(self, result: dict) -> None:
        with self._stats_lock:
            self._stats["sweeps"] += 1
            self._stats["days_deleted"] += result["days_deleted"]
            self._stats["last_sweep_at"] = format_utc(now_utc())
            self._stats["last_deleted_days"] = result["days_deleted"]
            self._stats["last_over_limit_sites"] = result["sites_over_limit"]
            self._stats["last_error"] = None

    def _run(self) -> None:
        self._record(state="running")
        # The first sweep runs immediately so an old volume starts draining
        # as soon as the process is up; the event wait also makes shutdown
        # responsive.
        while not self._stop.is_set():
            try:
                result = self.service.cleanup_sweep(batch_days=self.batch_days)
                self._record_sweep(result)
                if result["days_deleted"]:
                    logger.info(
                        "cache sweep deleted %s day(s) from %s over-cap "
                        "site(s); cumulative %s",
                        result["days_deleted"],
                        result["sites_over_limit"],
                        self.status()["days_deleted"],
                    )
            except Exception as exc:  # keep the loop alive across failures
                logger.exception("cache sweep failed; retrying on next tick")
                self._record(last_error=repr(exc))
            self._stop.wait(self.interval_seconds)
        self._record(state="stopped")
