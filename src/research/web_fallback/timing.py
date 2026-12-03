"""Bounded, in-memory timing for the durable WEB worker."""

from __future__ import annotations

import asyncio
import json
import logging
from collections import Counter, deque
from contextvars import ContextVar
from functools import wraps
from math import ceil
from time import perf_counter
from typing import Any

_logger = logging.getLogger(__name__)
_SAMPLE_CAPACITY = 256
_EMIT_INTERVAL_SECONDS = 60.0
_STAGES = (
    "lease_total",
    "candidate",
    "exhaustion",
    "preflight",
    "collect",
    "reconcile",
    "fail",
    "process",
    "enqueue_remaining",
    "resume",
    "retry_delay",
    "status_count",
    "retry_wait",
    "work_cycle",
)
_TIER_LABELS = tuple(
    f"{era}_{category}"
    for era in ("all", "recent", "old")
    for category in ("all", "comment", "regular", "ip_only")
)
_KNOWN_STATUSES = frozenset(
    {
        "completed",
        "completed_with_absent_fields",
        "partially_completed",
        "unsupported_by_source",
        "not_applicable",
        "failed_retryable",
        "failed_final",
        "blocked",
        "needs_login",
        "stop_requested",
        "no_eligible_task",
        "waiting",
        "cancelled",
        "error",
        "other",
    }
)
_KNOWN_REASONS = frozenset(
    {
        "already_satisfied",
        "stop_requested",
        "lease_expired",
        "lease_token_stale",
        "run_cancelled",
        "scope_generation_changed",
        "comment_scope_generation_changed",
        "target_observed_at_changed",
        "target_row_missing",
        "task_not_found",
        "transport_reset",
        "web_worker_target_failed",
    }
)
_EVENTS = (
    "preflight_skip",
    "lease_empty",
    "lease_error",
    "candidate_empty",
    "exhaustion_empty",
)

_active_timing: ContextVar[WebWorkerTiming | None] = ContextVar("web_worker_timing", default=None)


class WebWorkerTiming:
    """Store only a bounded rolling sample of aggregate, non-identifying timings."""

    def __init__(self) -> None:
        self.samples: deque[dict[str, Any]] = deque(maxlen=_SAMPLE_CAPACITY)
        self.current: dict[str, Any] | None = None
        self.cycle_started: float | None = None
        self.last_emit = perf_counter()

    def start_cycle(self) -> None:
        if self.current is not None:
            self.finish_cycle("other")
        self.current = {
            "durations_ms": {},
            "query_counts": {"candidate": 0, "exhaustion": 0},
            "tier_queries": Counter(),
            "tier_empty": Counter(),
            "tier_ms": Counter(),
            "statuses": Counter(),
            "events": Counter(),
            "reasons": Counter(),
        }
        self.samples.append(self.current)
        self.cycle_started = perf_counter()

    def record_stage(self, stage: str, started: float | None) -> None:
        if self.current is None or started is None or stage not in _STAGES:
            return
        elapsed_ms = max(0.0, (perf_counter() - started) * 1000)
        durations = self.current["durations_ms"]
        durations[stage] = durations.get(stage, 0.0) + elapsed_ms

    def record_query(
        self,
        query: str,
        started: float | None,
        *,
        tier: str | None = None,
        empty: bool | None = None,
        failed: bool = False,
    ) -> None:
        if self.current is None or started is None or query not in {"candidate", "exhaustion"}:
            return
        elapsed_ms = max(0.0, (perf_counter() - started) * 1000)
        self.current["query_counts"][query] += 1
        durations = self.current["durations_ms"]
        durations[query] = durations.get(query, 0.0) + elapsed_ms
        if failed:
            self.current["query_errors"] = self.current.get("query_errors", 0) + 1
        if empty is True:
            self.record_event(f"{query}_empty")
        if query == "candidate" and tier in _TIER_LABELS:
            self.current["tier_queries"][tier] += 1
            self.current["tier_ms"][tier] += elapsed_ms
            if empty is True:
                self.current["tier_empty"][tier] += 1

    def record_event(self, event: str, reason: str | None = None) -> None:
        if self.current is None or event not in _EVENTS:
            return
        self.current["events"][event] += 1
        if reason is not None:
            bucket = reason if reason in _KNOWN_REASONS else "other"
            self.current["reasons"][bucket] += 1

    def finish_cycle(self, status: str) -> None:
        if self.current is None:
            return
        if self.cycle_started is not None:
            durations = self.current["durations_ms"]
            durations["work_cycle"] = max(0.0, (perf_counter() - self.cycle_started) * 1000)
        bucket = status if status in _KNOWN_STATUSES else "other"
        self.current["statuses"][bucket] += 1
        self.current = None
        self.cycle_started = None
        self.flush_if_due()

    @staticmethod
    def _stats(values: list[float]) -> dict[str, Any]:
        if not values:
            return {"count": 0, "state": "not_run", "p50_ms": None, "p95_ms": None}
        ordered = sorted(values)
        return {
            "count": len(ordered),
            "state": "measured",
            "p50_ms": round(ordered[(len(ordered) - 1) // 2], 3),
            "p95_ms": round(ordered[max(0, ceil(0.95 * len(ordered)) - 1)], 3),
        }

    def flush_if_due(self) -> None:
        if perf_counter() - self.last_emit >= _EMIT_INTERVAL_SECONDS:
            try:
                self.flush(force=True)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass

    def flush(self, *, force: bool = False) -> None:
        if not self.samples or (not force and perf_counter() - self.last_emit < _EMIT_INTERVAL_SECONDS):
            return
        stage_values: dict[str, list[float]] = {stage: [] for stage in _STAGES}
        tier_values: dict[str, list[float]] = {tier: [] for tier in _TIER_LABELS}
        query_counts = Counter()
        tier_queries = Counter()
        tier_empty = Counter()
        statuses = Counter()
        events = Counter()
        reasons = Counter()
        query_errors = 0
        for sample in self.samples:
            for stage, elapsed_ms in sample["durations_ms"].items():
                if stage in stage_values:
                    stage_values[stage].append(elapsed_ms)
            for tier, elapsed_ms in sample["tier_ms"].items():
                if tier in tier_values:
                    tier_values[tier].append(elapsed_ms)
            query_counts.update(sample["query_counts"])
            tier_queries.update(sample["tier_queries"])
            tier_empty.update(sample["tier_empty"])
            statuses.update(sample["statuses"])
            events.update(sample["events"])
            reasons.update(sample["reasons"])
            query_errors += sample.get("query_errors", 0)
        payload = {
            "event": "web_worker_timing",
            "sample_capacity": _SAMPLE_CAPACITY,
            "sample_count": len(self.samples),
            "stages_ms": {name: self._stats(values) for name, values in stage_values.items()},
            "query_counts": {
                "candidate": query_counts["candidate"],
                "exhaustion": query_counts["exhaustion"],
                "errors": query_errors,
            },
            "tiers": {
                name: {
                    "queries": tier_queries[name],
                    "empty": tier_empty[name],
                    "state": "measured" if tier_queries[name] else "not_run",
                    "p50_ms": self._stats(tier_values[name])["p50_ms"],
                    "p95_ms": self._stats(tier_values[name])["p95_ms"],
                }
                for name in _TIER_LABELS
            },
            "statuses": dict(sorted(statuses.items())),
            "events": {name: events[name] for name in _EVENTS},
            "preflight_skip_reasons": dict(sorted(reasons.items())),
            "timing_notes": {
                "lease_total": "includes candidate/exhaustion queries and transaction exit",
                "process": "encloses preflight, collect and reconcile/fail stages",
                "work_cycle": "includes queue-loop handling; do not add overlapping stages",
            },
        }
        _logger.info("WEB worker timing %s", json.dumps(payload, sort_keys=True, separators=(",", ":")))
        self.samples.clear()
        self.last_emit = perf_counter()


def current_web_worker_timing() -> WebWorkerTiming | None:
    return _active_timing.get()


async def timed_web_call(stage: str, awaitable: Any) -> Any:
    timing = current_web_worker_timing()
    started = perf_counter() if timing is not None else None
    try:
        return await awaitable
    except BaseException:
        if timing is not None and stage == "lease_total":
            timing.record_event("lease_error")
        raise
    finally:
        if timing is not None:
            timing.record_stage(stage, started)


def timed_web_worker(function):
    """Own and flush one timer for a worker; nested drain reuses the live timer."""

    @wraps(function)
    async def wrapped(*args, **kwargs):
        if _active_timing.get() is not None:
            return await function(*args, **kwargs)
        timing = WebWorkerTiming()
        token = _active_timing.set(timing)
        try:
            return await function(*args, **kwargs)
        except asyncio.CancelledError:
            timing.finish_cycle("cancelled")
            raise
        except Exception:
            timing.finish_cycle("error")
            raise
        finally:
            try:
                try:
                    timing.finish_cycle("other")
                    timing.flush(force=True)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    pass
            finally:
                _active_timing.reset(token)

    return wrapped
