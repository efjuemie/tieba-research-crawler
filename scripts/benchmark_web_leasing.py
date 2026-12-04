"""Isolated rollback benchmark for the P0 web-task leasing work."""

from __future__ import annotations

import argparse
import asyncio
import copy
import hashlib
import ipaddress
import json
import os
import sys
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from sqlalchemy import event, func, select, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.research.models import (  # noqa: E402
    ResearchWebEnrichmentAttempt,
    ResearchWebEnrichmentTask,
)
from src.research.web_fallback.tasks import (  # noqa: E402
    lease_web_enrichment_tasks,
)
from src.research.web_fallback.timing import (  # noqa: E402
    WebWorkerTiming,
    _active_timing,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from sqlalchemy.ext.asyncio import AsyncConnection

DATABASE_URL_ENV = "TIEBA_P0_LEASE_TEST_DATABASE_URL"
PGDATA_ENV = "TIEBA_P0_LEASE_TEST_PGDATA"
EXPECTED_TEST_PORT = 55432
STRATEGIES = ("baseline",)
EXHAUSTED_INDEX_NAME = "ix_rwt_exhausted_sweep_p0"
EXHAUSTED_INDEX_SQL = f"""
CREATE INDEX CONCURRENTLY {EXHAUSTED_INDEX_NAME}
ON research_web_enrichment_task (run_id, lease_until)
WHERE attempts >= max_attempts
  AND status IN ('pending_web', 'failed_retryable', 'running')
"""
EXHAUSTED_CONDITIONS = (
    ResearchWebEnrichmentTask.attempts >= ResearchWebEnrichmentTask.max_attempts,
    ResearchWebEnrichmentTask.status.in_(("pending_web", "failed_retryable", "running")),
    ResearchWebEnrichmentTask.lease_until.is_(None)
    | (ResearchWebEnrichmentTask.lease_until <= func.now()),
)


class BenchmarkSafetyError(ValueError):
    """Raised when a benchmark target is not the dedicated local test clone."""


def _positive_int(value: str) -> int:
    try:
        result = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be a positive integer") from error
    if result < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url-env", choices=(DATABASE_URL_ENV,), required=True)
    parser.add_argument("--pgdata-env", choices=(PGDATA_ENV,), required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--now", required=True, help="fixed ISO-8601 time with an offset")
    parser.add_argument("--samples", type=_positive_int, required=True)
    parser.add_argument("--strategy", choices=STRATEGIES, required=True)
    parser.add_argument("--output", type=Path)
    return parser


def validate_database_url(value: str) -> URL:
    try:
        parsed = make_url(value)
    except Exception as error:
        raise BenchmarkSafetyError("invalid benchmark database URL") from error
    if parsed.drivername != "postgresql+asyncpg":
        raise BenchmarkSafetyError("benchmark database must use postgresql+asyncpg")
    if parsed.host != "127.0.0.1" or parsed.port != EXPECTED_TEST_PORT:
        raise BenchmarkSafetyError("benchmark database must use the local P0 test port")
    if not parsed.database or not parsed.database.endswith("_lease_test"):
        raise BenchmarkSafetyError("benchmark database name must end with _lease_test")
    if parsed.password is not None:
        raise BenchmarkSafetyError("test URL must not contain a password")
    if parsed.query:
        raise BenchmarkSafetyError("test URL query parameters are not allowed")
    return parsed


def resolve_database_url(
    env_name: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> tuple[str, URL]:
    if env_name != DATABASE_URL_ENV:
        raise BenchmarkSafetyError("only the dedicated P0 test URL variable is allowed")
    values = os.environ if environ is None else environ
    raw_url = values.get(DATABASE_URL_ENV)
    if not raw_url:
        raise BenchmarkSafetyError(f"required environment variable {DATABASE_URL_ENV} is missing")
    return raw_url, validate_database_url(raw_url)


def resolve_pgdata(
    env_name: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path:
    if env_name != PGDATA_ENV:
        raise BenchmarkSafetyError("only the dedicated P0 data directory variable is allowed")
    values = os.environ if environ is None else environ
    raw_path = values.get(PGDATA_ENV)
    if not raw_path:
        raise BenchmarkSafetyError(f"required environment variable {PGDATA_ENV} is missing")
    path = Path(raw_path)
    if not path.is_absolute() or not path.is_dir():
        raise BenchmarkSafetyError("P0 data directory must be an existing absolute directory")
    if "\\.local\\postgresql\\" in str(path).casefold():
        raise BenchmarkSafetyError("the original PostgreSQL data directory is not a test target")
    return path.resolve()


def _normalized_path(value: str | Path) -> str:
    return os.path.normcase(os.path.normpath(str(Path(value).resolve())))


def validate_database_identity(
    *,
    actual_database: str,
    actual_port: int,
    actual_data_directory: str,
    actual_schema: str,
    expected_url: URL,
    expected_data_directory: str | Path,
) -> None:
    if actual_database != expected_url.database or not actual_database.endswith("_lease_test"):
        raise BenchmarkSafetyError("connected database does not match the isolated URL target")
    if actual_port != EXPECTED_TEST_PORT:
        raise BenchmarkSafetyError("connected PostgreSQL port is not the dedicated P0 test port")
    if _normalized_path(actual_data_directory) != _normalized_path(expected_data_directory):
        raise BenchmarkSafetyError("connected PostgreSQL data directory is not the dedicated clone")
    if actual_schema != "public":
        raise BenchmarkSafetyError("benchmark search schema must resolve to public")


async def validate_engine_identity(
    engine: AsyncEngine,
    expected_url: URL,
    expected_data_directory: str | Path,
) -> dict[str, Any]:
    async with engine.connect() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT current_database(), inet_server_addr()::text, inet_server_port(), "
                    "current_setting('data_directory'), current_schema(), version()"
                )
            )
        ).one()
        await connection.rollback()
    try:
        address = ipaddress.ip_interface(row[1]).ip
    except ValueError as error:
        raise BenchmarkSafetyError("connected PostgreSQL address is not local") from error
    if not address.is_loopback:
        raise BenchmarkSafetyError("benchmark connection is not loopback")
    validate_database_identity(
        actual_database=str(row[0]),
        actual_port=int(row[2]),
        actual_data_directory=str(row[3]),
        actual_schema=str(row[4]),
        expected_url=expected_url,
        expected_data_directory=expected_data_directory,
    )
    return {
        "database": str(row[0]),
        "server_port": int(row[2]),
        "schema": str(row[4]),
        "postgres_version": str(row[5]).splitlines()[0],
        "data_directory_matches": True,
    }


def cutoff_for_year(year: int) -> datetime:
    if not 1990 <= year <= 2100:
        raise ValueError("priority year must be between 1990 and 2100")
    return datetime(year, 1, 1, tzinfo=ZoneInfo("Asia/Shanghai"))


def _canonical(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _canonical(item) for key, item in sorted(value.items())}
    if isinstance(value, (tuple, list)):
        return [_canonical(item) for item in value]
    return value


async def _rows_for_keys(connection: AsyncConnection, task_keys: Sequence[str]) -> dict[str, Any]:
    keys = sorted(set(task_keys))
    if not keys:
        return {"tasks": [], "attempts": []}
    task = ResearchWebEnrichmentTask
    attempt = ResearchWebEnrichmentAttempt
    task_result = await connection.execute(
        select(*task.__table__.columns)
        .where(task.task_key.in_(keys))
        .order_by(task.task_key)
    )
    attempt_result = await connection.execute(
        select(*attempt.__table__.columns)
        .where(attempt.task_key.in_(keys))
        .order_by(attempt.task_key, attempt.lease_generation)
    )
    return {
        "tasks": [dict(row._mapping) for row in task_result],
        "attempts": [dict(row._mapping) for row in attempt_result],
    }


def _row_digest(rows: Mapping[str, Any]) -> str:
    payload = json.dumps(_canonical(dict(rows)), sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _row_summary(rows: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "task_rows": len(rows["tasks"]),
        "attempt_rows": len(rows["attempts"]),
        "sha256": _row_digest(rows),
    }


def _inside_business_digest(rows: Mapping[str, Any], leases: Sequence[Any]) -> str:
    normalized = copy.deepcopy(dict(rows))
    selected = {lease.task_key: lease.lease_generation for lease in leases}
    for row in normalized["tasks"]:
        if row["task_key"] in selected:
            for field in ("lease_token", "lease_owner"):
                if field in row:
                    row[field] = "<active-lease>"
    for row in normalized["attempts"]:
        if selected.get(row["task_key"]) == row["lease_generation"]:
            for field in ("lease_token", "lease_owner"):
                if field in row:
                    row[field] = "<active-lease>"
    return _row_digest(normalized)


async def _committed_snapshot(engine: AsyncEngine, task_keys: Sequence[str]) -> dict[str, Any]:
    async with engine.connect() as connection:
        transaction = await connection.begin()
        try:
            await connection.exec_driver_sql(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
            )
            rows = await _rows_for_keys(connection, task_keys)
            return rows
        finally:
            await transaction.rollback()


async def _counts(connection: AsyncConnection, run_id: str) -> dict[str, int]:
    task_count = await connection.scalar(
        select(func.count())
        .select_from(ResearchWebEnrichmentTask)
        .where(ResearchWebEnrichmentTask.run_id == run_id)
    )
    attempt_count = await connection.scalar(
        select(func.count())
        .select_from(ResearchWebEnrichmentAttempt)
        .join(
            ResearchWebEnrichmentTask,
            ResearchWebEnrichmentAttempt.task_key == ResearchWebEnrichmentTask.task_key,
        )
        .where(ResearchWebEnrichmentTask.run_id == run_id)
    )
    return {"tasks": int(task_count or 0), "attempts": int(attempt_count or 0)}


async def _exhausted_task_keys(
    connection: AsyncConnection,
    run_id: str,
    now: datetime,
) -> list[str]:
    statement = select(ResearchWebEnrichmentTask.task_key).where(
        ResearchWebEnrichmentTask.run_id == run_id,
        *EXHAUSTED_CONDITIONS[:2],
        ResearchWebEnrichmentTask.lease_until.is_(None)
        | (ResearchWebEnrichmentTask.lease_until <= now),
    )
    keys = sorted((await connection.scalars(statement)).all())
    if len(keys) > 10_000:
        raise BenchmarkSafetyError("sample would snapshot more than 10000 exhausted tasks")
    return keys


def _classify_statement(statement: str) -> str:
    normalized = " ".join(statement.upper().split())
    if normalized.startswith(
        (
            "SET LOCAL PLAN_CACHE_MODE",
            "SELECT CURRENT_SETTING('PLAN_CACHE_MODE')",
            "SELECT SET_CONFIG('PLAN_CACHE_MODE'",
        )
    ):
        return "plan_control"
    if (
        normalized.startswith("SELECT")
        and "ATTEMPTS >= " in normalized
        and "MAX_ATTEMPTS" in normalized
    ):
        return "exhaustion"
    if normalized.startswith("SELECT") and "FOR UPDATE" in normalized:
        return "candidate"
    if normalized.startswith(("INSERT", "UPDATE", "DELETE")):
        return "write"
    return "other"


def _execute_literal(value: Any, type_name: str) -> str:
    normalized_type = " ".join(type_name.split())
    if value is None:
        return f"NULL::{normalized_type}"
    if normalized_type.endswith("[]"):
        item_type = normalized_type[:-2]
        values = value if isinstance(value, (list, tuple)) else [value]
        items = ", ".join(_execute_literal(item, item_type) for item in values)
        return f"ARRAY[{items}]::{normalized_type}"
    if isinstance(value, bool):
        return f"{'TRUE' if value else 'FALSE'}::{normalized_type}"
    if isinstance(value, (int, float)):
        return f"{value}::{normalized_type}"
    if isinstance(value, datetime):
        value = value.isoformat(sep=" ")
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'::{normalized_type}"


async def _prepared_plan_on_connection(
    connection: AsyncConnection,
    captured: Mapping[str, Any],
) -> dict[str, Any]:
    statement = str(captured["statement"])
    statement_md5 = hashlib.md5(statement.encode("utf-8")).hexdigest()
    prepared = (
        await connection.execute(
            text(
                "SELECT pg_backend_pid(), current_setting('plan_cache_mode'), name, "
                "parameter_types, generic_plans, custom_plans "
                "FROM pg_prepared_statements WHERE md5(statement) = :statement_md5 "
                "ORDER BY generic_plans DESC, custom_plans DESC LIMIT 1"
            ),
            {"statement_md5": statement_md5},
        )
    ).one_or_none()
    if prepared is None:
        raise RuntimeError("captured lease SQL is not a prepared statement on its execution connection")
    pid, plan_cache_mode, name, parameter_types, generic_plans, custom_plans = prepared
    prepared_name = '"' + str(name).replace('"', '""') + '"'
    parameters = captured["parameters"]
    if len(parameter_types) != len(parameters):
        raise RuntimeError("captured parameter count does not match the prepared statement")
    arguments = ", ".join(
        _execute_literal(value, str(type_name))
        for value, type_name in zip(parameters, parameter_types, strict=True)
    )
    result = await connection.exec_driver_sql(
        "EXPLAIN (ANALYZE, BUFFERS, WAL, SETTINGS, FORMAT JSON) "
        f"EXECUTE {prepared_name}({arguments})"
    )
    raw_plan = result.scalar_one()
    plan = json.loads(raw_plan) if isinstance(raw_plan, str) else raw_plan
    if isinstance(plan, list) and len(plan) == 1:
        plan = plan[0]
    return {
        "backend_pid": int(pid),
        "plan_cache_mode": str(plan_cache_mode),
        "statement_md5": statement_md5,
        "parameter_types": [str(item) for item in parameter_types],
        "generic_plans_before_explain": int(generic_plans),
        "custom_plans_before_explain": int(custom_plans),
        "plan": plan,
    }


def _attach_timing(
    engine: AsyncEngine,
    tracker: dict[str, Any],
    captured_sql: list[dict[str, Any]] | None = None,
) -> tuple[Any, Any]:
    starts: dict[int, float] = {}

    def before(connection: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool) -> None:
        if connection.info.get("_p0_benchmark_tracker") is tracker:
            starts[id(context)] = time.perf_counter()
            kind = _classify_statement(statement)
            if captured_sql is not None and kind in {"candidate", "exhaustion"}:
                captured_sql.append(
                    {
                        "kind": kind,
                        "statement": statement,
                        "parameters": copy.deepcopy(parameters),
                    }
                )

    def after(connection: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool) -> None:
        if connection.info.get("_p0_benchmark_tracker") is not tracker:
            return
        elapsed = (time.perf_counter() - starts.pop(id(context), time.perf_counter())) * 1000
        kind = _classify_statement(statement)
        tracker["timings_ms"][kind] += elapsed
        tracker["queries"][kind] += 1
        tracker["queries"]["total"] += 1

    event.listen(engine.sync_engine, "before_cursor_execute", before)
    event.listen(engine.sync_engine, "after_cursor_execute", after)
    return before, after


def _detach_timing(engine: AsyncEngine, listeners: tuple[Any, Any]) -> None:
    event.remove(engine.sync_engine, "before_cursor_execute", listeners[0])
    event.remove(engine.sync_engine, "after_cursor_execute", listeners[1])


async def run_sample(
    engine: AsyncEngine,
    *,
    expected_url: URL,
    expected_data_directory: str | Path,
    run_id: str,
    strategy: str,
    lease_fn: Any,
    now: datetime,
    sample_index: int,
    known_exhausted_task_keys: Sequence[str] | None = None,
    captured_sql: list[dict[str, Any]] | None = None,
    inspect_prepared_plan: bool = False,
) -> dict[str, Any]:
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("benchmark now must include an explicit timezone offset")
    await validate_engine_identity(engine, expected_url, expected_data_directory)
    current_time = now.astimezone(UTC)
    cutoff = cutoff_for_year(2021)
    tracker: dict[str, Any] = {
        "timings_ms": {
            "candidate": 0.0,
            "exhaustion": 0.0,
            "write": 0.0,
            "plan_control": 0.0,
            "other": 0.0,
        },
        "queries": {
            "candidate": 0,
            "exhaustion": 0,
            "write": 0,
            "plan_control": 0,
            "other": 0,
            "total": 0,
        },
    }
    selected_keys: list[str] = []
    leases: list[Any] = []
    total_ms = 0.0
    effective_exhaustion_ms: float | None = None
    candidate_tier_queries: dict[str, int] = {}
    listeners: tuple[Any, Any] | None = None
    prepared_plan_diagnostic: dict[str, Any] | None = None
    async with engine.connect() as connection:
        outer_transaction = await connection.begin()
        try:
            backend_pid = int(await connection.scalar(text("SELECT pg_backend_pid()")))
            exhausted_keys = (
                list(known_exhausted_task_keys)
                if known_exhausted_task_keys is not None
                else await _exhausted_task_keys(connection, run_id, current_time)
            )
            maker = async_sessionmaker(
                bind=connection,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            )
            connection.sync_connection.info["_p0_benchmark_tracker"] = tracker
            listeners = _attach_timing(engine, tracker, captured_sql)
            worker_id = f"p0-benchmark-{sample_index}"
            started = time.perf_counter()
            worker_timing = WebWorkerTiming()
            worker_timing.start_cycle()
            timing_token = _active_timing.set(worker_timing)
            try:
                leases = await lease_fn(
                    maker,
                    run_id,
                    worker_id=worker_id,
                    limit=1,
                    task_keys=None,
                    now=current_time,
                    priority_min_thread_create_time=cutoff,
                    prioritize_comments=True,
                    newest_first=False,
                )
                total_ms = (time.perf_counter() - started) * 1000
                selected_keys = [lease.task_key for lease in leases]
            finally:
                try:
                    if worker_timing.current is not None:
                        effective_exhaustion_ms = worker_timing.current["durations_ms"].get(
                            "exhaustion"
                        )
                        candidate_tier_queries = dict(worker_timing.current["tier_queries"])
                    worker_timing.finish_cycle("completed")
                finally:
                    _active_timing.reset(timing_token)
                    connection.sync_connection.info.pop("_p0_benchmark_tracker", None)
                    _detach_timing(engine, listeners)
                    listeners = None

            tracked_keys = [*selected_keys, *exhausted_keys]
            inside = await _rows_for_keys(connection, tracked_keys)
            inside_tasks = {row["task_key"]: row for row in inside["tasks"]}
            inside_attempts = {
                (row["task_key"], row["lease_generation"]): row for row in inside["attempts"]
            }
            if len(inside_attempts) != len(inside["attempts"]):
                raise RuntimeError("duplicate task/generation attempt rows were observed")
            for lease in leases:
                task_row = inside_tasks.get(lease.task_key)
                attempt_row = inside_attempts.get((lease.task_key, lease.lease_generation))
                if (
                    task_row is None
                    or task_row["status"] != "running"
                    or task_row["lease_token"] != lease.lease_token
                    or task_row["lease_owner"] != worker_id
                    or attempt_row is None
                    or attempt_row["status"] != "running"
                ):
                    raise RuntimeError("lease task/attempt was not written inside the savepoint")
            if any(inside_tasks.get(key, {}).get("status") != "failed_final" for key in exhausted_keys):
                raise RuntimeError("exhausted task state did not match the original cleanup behavior")
            inside_business_digest = _inside_business_digest(inside, leases)

            if inspect_prepared_plan:
                statements = [
                    item for item in captured_sql or [] if item.get("kind") == "exhaustion"
                ]
                if not statements:
                    raise RuntimeError("no lease exhaustion statement was captured for plan inspection")
                prepared_plan_diagnostic = await _prepared_plan_on_connection(
                    connection, statements[-1]
                )

            before = await _committed_snapshot(engine, tracked_keys)
            before_summary = _row_summary(before)
            await outer_transaction.rollback()
            after = await _rows_for_keys(connection, tracked_keys)
            after_summary = _row_summary(after)
            exact_match = before == after
            if not exact_match:
                raise RuntimeError("task/attempt rows changed after outer rollback")
            await connection.rollback()
        finally:
            if listeners is not None:
                connection.sync_connection.info.pop("_p0_benchmark_tracker", None)
                _detach_timing(engine, listeners)
            if outer_transaction.is_active:
                await outer_transaction.rollback()
            if connection.in_transaction():
                await connection.rollback()

    selected_digest = hashlib.sha256("\n".join(selected_keys).encode("utf-8")).hexdigest()
    exhausted_digest = hashlib.sha256("\n".join(sorted(exhausted_keys)).encode("utf-8")).hexdigest()
    return {
        "sample_index": sample_index,
        "backend_pid": backend_pid,
        "prepared_plan_diagnostic": prepared_plan_diagnostic,
        "strategy": strategy,
        "now": current_time.isoformat(),
        "priority_cutoff": cutoff.isoformat(),
        "limit": 1,
        "task_key_filter_count": None,
        "rows": len(selected_keys),
        "selected_key_set_sha256": selected_digest,
        "inside_business_state_sha256": inside_business_digest,
        "exhausted_key_count": len(exhausted_keys),
        "exhausted_key_set_sha256": exhausted_digest,
        "candidate_ms": round(tracker["timings_ms"]["candidate"], 3),
        "exhaustion_query_ms": round(tracker["timings_ms"]["exhaustion"], 3),
        "exhaustion_effective_ms": (
            round(effective_exhaustion_ms, 3) if effective_exhaustion_ms is not None else None
        ),
        "candidate_tier_queries": candidate_tier_queries,
        "plan_control_queries": tracker["queries"]["plan_control"],
        "plan_control_ms": round(tracker["timings_ms"]["plan_control"], 3),
        "write_ms": round(tracker["timings_ms"]["write"], 3),
        "other_sql_ms": round(tracker["timings_ms"]["other"], 3),
        "query_counts": tracker["queries"],
        "lease_total_ms": round(total_ms, 3),
        "rollback": {
            "exact_rows_match_before_snapshot": exact_match,
            "before": before_summary,
            "after": after_summary,
        },
    }


async def explain_captured_statement(
    engine: AsyncEngine,
    captured: Mapping[str, Any],
) -> dict[str, Any]:
    if captured.get("kind") not in {"candidate", "exhaustion"}:
        raise ValueError("only captured candidate/exhaustion statements can be explained")
    async with engine.connect() as connection:
        transaction = await connection.begin()
        try:
            await connection.exec_driver_sql("SET LOCAL statement_timeout = '15min'")
            await connection.exec_driver_sql("SET LOCAL lock_timeout = '5s'")
            result = await connection.exec_driver_sql(
                "EXPLAIN (ANALYZE, BUFFERS, WAL, SETTINGS, FORMAT JSON) "
                + str(captured["statement"]),
                captured["parameters"],
            )
            raw_plan = result.scalar_one()
            plan = json.loads(raw_plan) if isinstance(raw_plan, str) else raw_plan
            if isinstance(plan, list) and len(plan) == 1:
                plan = plan[0]
            return {
                "kind": captured["kind"],
                "sql_sha256": hashlib.sha256(
                    str(captured["statement"]).encode("utf-8")
                ).hexdigest(),
                "plan": plan,
            }
        finally:
            await transaction.rollback()


def _percentile(values: Sequence[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def summarize(samples: Sequence[Mapping[str, Any]], metric: str) -> dict[str, Any]:
    values = [float(sample[metric]) for sample in samples]
    return {
        "sample_count": len(values),
        "p50": _percentile(values, 0.50),
        "p95": _percentile(values, 0.95),
        "max": max(values) if values else None,
    }


async def run_interleaved(
    *,
    engine_by_strategy: Mapping[str, AsyncEngine],
    lease_fn_by_strategy: Mapping[str, Any],
    expected_url_by_strategy: Mapping[str, URL],
    expected_data_directory: str | Path,
    run_id: str,
    pairs: int,
    now: datetime,
    index_state_by_strategy: Mapping[str, str],
) -> dict[str, Any]:
    strategies = tuple(engine_by_strategy)
    if not strategies or set(strategies) != set(lease_fn_by_strategy):
        raise ValueError("engine and lease callable strategy names must match")
    if set(strategies) != set(expected_url_by_strategy) or set(strategies) != set(index_state_by_strategy):
        raise ValueError("each strategy needs an expected URL and index-state label")
    if pairs < 1:
        raise ValueError("pairs must be positive")

    identities: dict[str, dict[str, Any]] = {}
    counts_before: dict[str, dict[str, int]] = {}
    exhausted_by_engine: dict[int, list[str]] = {}
    for strategy in strategies:
        engine = engine_by_strategy[strategy]
        identity = await validate_engine_identity(
            engine, expected_url_by_strategy[strategy], expected_data_directory
        )
        identities[strategy] = identity
        database = identity["database"]
        if database not in counts_before:
            async with engine.connect() as connection:
                counts_before[database] = await _counts(connection, run_id)
                exhausted_by_engine[id(engine)] = await _exhausted_task_keys(
                    connection, run_id, now.astimezone(UTC)
                )

    samples: list[dict[str, Any]] = []
    for pair_index in range(1, pairs + 1):
        order = strategies if pair_index % 2 else tuple(reversed(strategies))
        for order_index, strategy in enumerate(order, start=1):
            sample_index = (pair_index - 1) * len(strategies) + order_index
            result = await run_sample(
                engine_by_strategy[strategy],
                expected_url=expected_url_by_strategy[strategy],
                expected_data_directory=expected_data_directory,
                run_id=run_id,
                strategy=strategy,
                lease_fn=lease_fn_by_strategy[strategy],
                now=now,
                sample_index=sample_index,
                known_exhausted_task_keys=exhausted_by_engine[id(engine_by_strategy[strategy])],
            )
            result.update(
                {
                    "pair_index": pair_index,
                    "order_index": order_index,
                    "database": identities[strategy]["database"],
                    "index_state": index_state_by_strategy[strategy],
                }
            )
            samples.append(result)

    counts_after: dict[str, dict[str, int]] = {}
    for strategy in strategies:
        engine = engine_by_strategy[strategy]
        database = identities[strategy]["database"]
        if database not in counts_after:
            async with engine.connect() as connection:
                counts_after[database] = await _counts(connection, run_id)
    counts_match = counts_before == counts_after
    pair_groups: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for sample in samples:
        pair_groups[sample["pair_index"]].append(sample)
    pair_keys_match = all(
        len(group) == len(strategies)
        and len({sample["selected_key_set_sha256"] for sample in group}) == 1
        for group in pair_groups.values()
    )
    pair_business_states_match = all(
        len(group) == len(strategies)
        and len({sample["inside_business_state_sha256"] for sample in group}) == 1
        for group in pair_groups.values()
    )
    all_rollback_match = all(
        sample["rollback"]["exact_rows_match_before_snapshot"] for sample in samples
    )
    by_strategy = {
        strategy: {
            "lease_total_ms": summarize(
                [sample for sample in samples if sample["strategy"] == strategy], "lease_total_ms"
            ),
            "candidate_ms": summarize(
                [sample for sample in samples if sample["strategy"] == strategy], "candidate_ms"
            ),
            "exhaustion_query_ms": summarize(
                [sample for sample in samples if sample["strategy"] == strategy],
                "exhaustion_query_ms",
            ),
            "exhaustion_effective_ms": summarize(
                [sample for sample in samples if sample["strategy"] == strategy],
                "exhaustion_effective_ms",
            ),
            "plan_control_query_count": sum(
                sample["plan_control_queries"]
                for sample in samples
                if sample["strategy"] == strategy
            ),
        }
        for strategy in strategies
    }
    return {
        "run_id": run_id,
        "now": now.astimezone(UTC).isoformat(),
        "priority_min_thread_year": 2021,
        "prioritize_comments": True,
        "limit": 1,
        "task_key_filter": None,
        "pair_count": pairs,
        "strategies": list(strategies),
        "identities": identities,
        "index_state_by_strategy": dict(index_state_by_strategy),
        "run_counts_before": counts_before,
        "run_counts_after": counts_after,
        "run_counts_match": counts_match,
        "all_exact_rollback_checks_match": all_rollback_match,
        "all_pair_selected_keys_match": pair_keys_match,
        "all_pair_inside_business_states_match": pair_business_states_match,
        "summary_by_strategy": by_strategy,
        "samples": samples,
    }


def lease_callable_for_strategy(strategy: str) -> Any:
    if strategy == "baseline":
        return lease_web_enrichment_tasks
    raise ValueError("unknown benchmark strategy")


def _parse_now(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an ISO-8601 timestamp") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise argparse.ArgumentTypeError("timestamp must include an explicit offset")
    return parsed.astimezone(UTC)


async def run_cli(args: argparse.Namespace) -> dict[str, Any]:
    raw_url, expected_url = resolve_database_url(args.database_url_env)
    expected_data_directory = resolve_pgdata(args.pgdata_env)
    engine = create_async_engine(raw_url, pool_pre_ping=True)
    try:
        identity = await validate_engine_identity(engine, expected_url, expected_data_directory)
        now = _parse_now(args.now)
        group = await run_interleaved(
            engine_by_strategy={args.strategy: engine},
            lease_fn_by_strategy={args.strategy: lease_callable_for_strategy(args.strategy)},
            expected_url_by_strategy={args.strategy: expected_url},
            expected_data_directory=expected_data_directory,
            run_id=args.run_id,
            pairs=args.samples,
            now=now,
            index_state_by_strategy={args.strategy: "current isolated clone"},
        )
    finally:
        await engine.dispose()
    return {"identity": identity, **group}


def main() -> None:
    args = build_parser().parse_args()
    try:
        result = asyncio.run(run_cli(args))
    except (BenchmarkSafetyError, ValueError, RuntimeError) as error:
        raise SystemExit(f"benchmark refused or failed: {error}") from error
    serialized = json.dumps(result, ensure_ascii=False, indent=2, default=str)
    if args.output:
        args.output.write_text(serialized + "\n", encoding="utf-8")
    else:
        print(serialized)


if __name__ == "__main__":
    main()
