"""Rollback-only PostgreSQL timing harness for web task leasing."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import String, and_, case, cast, event, exists, func, insert, or_, select, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from tiebameow.models.orm import Thread

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.core.models import ResearchRun  # noqa: E402
from src.research.models import (  # noqa: E402
    ResearchWebEnrichmentAttempt,
    ResearchWebEnrichmentTask,
)
from src.research.web_fallback.tasks import (  # noqa: E402
    lease_web_enrichment_tasks,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

DATABASE_URL_ENV = "TIEBA_LEASE_TEST_DATABASE_URL"
STRATEGIES = ("tiered", "priority-keys")
EXPERIMENT_STRATEGIES = (*STRATEGIES, "priority-preaggregated-old-tids")
SCENARIOS = (
    "slow_empty_layers_ip_nonempty",
    "comment_nonempty",
    "old_era_nonempty",
    "full_empty_key_filter",
    "retry_dominant",
    "unknown_year",
)
V2_INDEX_NAME = "ix_rwt_active_lease_default_v2"
V2_INDEX_SQL = f"""
CREATE INDEX CONCURRENTLY {V2_INDEX_NAME}
ON research_web_enrichment_task
(run_id, attempts ASC, priority DESC, target_type ASC, tid ASC,
 parent_post_pid ASC, target_id ASC, created_at ASC, task_key ASC)
WHERE status IN ('pending_web', 'failed_retryable', 'running')
  AND attempts < max_attempts
"""
_TOKEN_COLUMNS = (
    ResearchWebEnrichmentTask.task_key,
    ResearchWebEnrichmentTask.target_type,
    ResearchWebEnrichmentTask.target_id,
    ResearchWebEnrichmentTask.tid,
    ResearchWebEnrichmentTask.pid,
    ResearchWebEnrichmentTask.cid,
    ResearchWebEnrichmentTask.parent_post_pid,
    ResearchWebEnrichmentTask.status,
    ResearchWebEnrichmentTask.attempts,
    ResearchWebEnrichmentTask.max_attempts,
    ResearchWebEnrichmentTask.lease_generation,
    ResearchWebEnrichmentTask.lease_owner,
    ResearchWebEnrichmentTask.lease_until,
    ResearchWebEnrichmentTask.leased_at,
    ResearchWebEnrichmentTask.next_retry_at,
    ResearchWebEnrichmentTask.last_error_type,
    ResearchWebEnrichmentTask.updated_at,
    ResearchWebEnrichmentTask.completed_at,
    ResearchWebEnrichmentTask.lease_token,
)
_ATTEMPT_COLUMNS = (
    ResearchWebEnrichmentAttempt.task_key,
    ResearchWebEnrichmentAttempt.lease_generation,
    ResearchWebEnrichmentAttempt.started_at,
    ResearchWebEnrichmentAttempt.status,
    ResearchWebEnrichmentAttempt.finished_at,
)


class BenchmarkSafetyError(ValueError):
    """Raised when a benchmark target is not an explicitly isolated PG clone."""


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be a positive integer") from error
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--database-url-env",
        choices=(DATABASE_URL_ENV,),
        required=True,
        help="environment variable containing the isolated clone URL",
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--priority-min-thread-year", type=int, required=True)
    parser.add_argument("--prioritize-comments", action="store_true", required=True)
    parser.add_argument("--samples", type=_positive_int, required=True)
    parser.add_argument("--strategy", choices=STRATEGIES, required=True)
    return parser


def resolve_database_url(
    database_url_env: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> str:
    if database_url_env != DATABASE_URL_ENV:
        raise BenchmarkSafetyError("only the isolated benchmark URL variable is allowed")
    values = os.environ if environ is None else environ
    value = values.get(DATABASE_URL_ENV)
    if not value:
        raise BenchmarkSafetyError(f"required environment variable {DATABASE_URL_ENV} is missing")
    validate_database_url(value)
    return value


def validate_database_url(value: str) -> URL:
    try:
        parsed = make_url(value)
    except Exception as error:
        raise BenchmarkSafetyError("benchmark URL is not a valid SQLAlchemy URL") from error
    if parsed.drivername != "postgresql+asyncpg":
        raise BenchmarkSafetyError("benchmark URL must use postgresql+asyncpg")
    if not parsed.database or not parsed.database.endswith("_lease_test"):
        raise BenchmarkSafetyError("benchmark database name must end with _lease_test")
    return parsed


def validate_database_identity(actual_database: str, expected_url: URL) -> None:
    if (
        not actual_database.endswith("_lease_test")
        or actual_database != expected_url.database
    ):
        raise BenchmarkSafetyError("connected database does not match the isolated URL target")


def cutoff_for_year(year: int) -> datetime:
    if not 1990 <= year <= 2100:
        raise ValueError("priority year must be between 1990 and 2100")
    return datetime(year, 1, 1, tzinfo=ZoneInfo("Asia/Shanghai"))


def temporary_unknown_year_fixture(now: datetime) -> dict[str, Any]:
    """Build a single rollback-only run/task pair with no matching base thread."""
    run_id = str(uuid4())
    task_key = hashlib.sha256(f"web-lease-unknown-year:{run_id}".encode()).hexdigest()
    scope_key = hashlib.sha256(f"web-lease-unknown-scope:{run_id}".encode()).hexdigest()
    tid = -9_000_000_000_000_000_000
    target_id = 1_900_000_000_000_000_000
    return {
        "run_id": run_id,
        "task_key": task_key,
        "tid": tid,
        "run_values": {
            "run_id": run_id,
            "mode": "backfill",
            "scope_key": scope_key,
            "forums_json": [],
            "status": "incomplete",
            "reason": "benchmark-only rollback fixture",
            "started_at": now,
            "last_checked": now,
        },
        "task_values": {
            "task_key": task_key,
            "run_id": run_id,
            "target_type": "comment",
            "target_id": target_id,
            "tid": tid,
            "pid": None,
            "cid": target_id,
            "parent_post_pid": None,
            "author_user_id": None,
            "author_portrait": None,
            "fid": None,
            "requested_fields_json": ["ip_location_text"],
            "field_statuses_json": {},
            "target_observed_at": now,
            "scope_generation": 0,
            "parent_scope_generation": None,
            "priority": 0,
            "status": "pending_web",
            "attempts": 0,
            "max_attempts": 3,
            "last_error_type": None,
            "last_error": None,
            "next_retry_at": None,
            "lease_token": None,
            "lease_owner": None,
            "lease_until": None,
            "leased_at": None,
            "lease_generation": 0,
            "last_diagnostics_json": None,
            "identity_verified": None,
            "identity_reason": None,
            "created_at": now,
            "updated_at": now,
            "completed_at": None,
        },
    }


def _priority_preaggregated_old_tids_statement(*, eligible: Any, cutoff: datetime, limit: int):
    task = ResearchWebEnrichmentTask
    old_tids = (
        select(Thread.tid.label("tid"))
        .where(Thread.create_time.is_not(None), Thread.create_time < cutoff)
        .distinct()
        .subquery("old_tids")
    )
    ip_only = (
        func.replace(cast(task.requested_fields_json, String), " ", "")
        == '["ip_location_text"]'
    )
    non_comment = task.target_type.in_(("thread", "post"))
    member = or_(
        task.target_type == "comment",
        and_(non_comment, or_(ip_only, ~ip_only)),
    )
    category = case((task.target_type == "comment", 0), (ip_only, 2), else_=1)
    return (
        select(task.task_key)
        .select_from(task)
        .outerjoin(old_tids, old_tids.c.tid == task.tid)
        .where(eligible, member)
        .order_by(
            case((old_tids.c.tid.is_not(None), 1), else_=0),
            category,
            task.attempts.asc(),
            task.priority.desc(),
            task.target_type.asc(),
            task.tid.asc(),
            task.parent_post_pid.asc(),
            task.target_id.asc(),
            task.created_at.asc(),
            task.task_key.asc(),
        )
        .limit(limit)
        .with_for_update(of=task, skip_locked=True)
    )


def _priority_correlated_exists_statement(*, eligible: Any, cutoff: datetime, limit: int):
    task = ResearchWebEnrichmentTask
    old_thread = exists(
        select(1).where(Thread.tid == task.tid, Thread.create_time < cutoff)
    )
    ip_only = (
        func.replace(cast(task.requested_fields_json, String), " ", "")
        == '["ip_location_text"]'
    )
    non_comment = task.target_type.in_(("thread", "post"))
    member = or_(
        task.target_type == "comment",
        and_(non_comment, or_(ip_only, ~ip_only)),
    )
    category = case((task.target_type == "comment", 0), (ip_only, 2), else_=1)
    return (
        select(task.task_key)
        .where(eligible, member)
        .order_by(
            case((old_thread, 1), else_=0),
            category,
            task.attempts.asc(),
            task.priority.desc(),
            task.target_type.asc(),
            task.tid.asc(),
            task.parent_post_pid.asc(),
            task.target_id.asc(),
            task.created_at.asc(),
            task.task_key.asc(),
        )
        .limit(limit)
        .with_for_update(of=task, skip_locked=True)
    )


async def scenario_task_keys(
    engine: AsyncEngine,
    *,
    run_id: str,
    scenario: str,
    now: datetime,
    priority_min_thread_year: int = 2021,
    max_keys: int = 8,
) -> dict[str, Any]:
    """Choose a small, explicitly reported real-row slice for a workload scene."""
    if scenario not in SCENARIOS:
        raise ValueError("unknown benchmark scenario")
    if max_keys < 1:
        raise ValueError("max_keys must be positive")
    task = ResearchWebEnrichmentTask
    cutoff = cutoff_for_year(priority_min_thread_year)
    due = or_(
        task.status == "pending_web",
        and_(
            task.status == "failed_retryable",
            or_(task.next_retry_at.is_(None), task.next_retry_at <= now),
        ),
        and_(task.status == "running", task.lease_until <= now),
    )
    eligible = and_(
        task.run_id == run_id,
        task.attempts < task.max_attempts,
        due,
    )
    old_thread = exists(
        select(1).where(
            Thread.tid == task.tid,
            Thread.create_time.is_not(None),
            Thread.create_time < cutoff,
        )
    )
    known_year = exists(
        select(1).where(Thread.tid == task.tid, Thread.create_time.is_not(None))
    )
    if scenario == "slow_empty_layers_ip_nonempty":
        condition = eligible
        filter_task_keys = False
    elif scenario == "comment_nonempty":
        condition = and_(eligible, task.target_type == "comment")
        filter_task_keys = True
    elif scenario == "old_era_nonempty":
        condition = and_(eligible, old_thread)
        filter_task_keys = True
    elif scenario == "full_empty_key_filter":
        condition = and_(
            task.run_id == run_id,
            task.status.in_(
                (
                    "completed",
                    "completed_with_absent_fields",
                    "failed_final",
                    "identity_unverified",
                    "not_applicable",
                )
            ),
        )
        filter_task_keys = True
    elif scenario == "retry_dominant":
        condition = and_(
            eligible,
            or_(
                task.status == "failed_retryable",
                and_(task.status == "running", task.lease_until <= now),
            ),
        )
        filter_task_keys = True
    else:
        condition = and_(eligible, ~known_year)
        filter_task_keys = True

    async with engine.connect() as connection:
        database = str(await connection.scalar(text("SELECT current_database()")))
        validate_database_identity(database, engine.url)
        await connection.rollback()
        transaction = await connection.begin()
        await connection.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        total = int(
            await connection.scalar(
                select(func.count()).select_from(task).where(condition)
            )
            or 0
        )
        selected = []
        if filter_task_keys:
            selected = list(
                await connection.scalars(
                    select(task.task_key)
                    .where(condition)
                    .order_by(task.task_key)
                    .limit(max_keys)
                )
            )
        await transaction.rollback()
    return {
        "scenario": scenario,
        "condition_row_count": total,
        "task_key_filter_count": len(selected),
        "task_key_filter_sha256": hashlib.sha256(
            "\n".join(selected).encode("utf-8")
        ).hexdigest()
        if selected
        else None,
        "task_keys": selected if filter_task_keys else None,
        "uses_full_run_queue": not filter_task_keys,
        "note": (
            "Full run queue; no key filter."
            if not filter_task_keys
            else (
                "Real snapshot rows are restricted by task_key for scenario focus; "
                "this does not preserve full-queue cardinality."
            )
        ),
    }


def build_explain_statements(
    *,
    run_id: str,
    now: datetime,
    cutoff: datetime,
    limit: int,
) -> dict[str, Any]:
    """Build the baseline tier and two key-only SQL shapes for plan probes."""
    if limit < 1:
        raise ValueError("limit must be positive")
    task = ResearchWebEnrichmentTask
    due = or_(
        task.status == "pending_web",
        and_(
            task.status == "failed_retryable",
            or_(task.next_retry_at.is_(None), task.next_retry_at <= now),
        ),
        and_(task.status == "running", task.lease_until <= now),
    )
    eligible = and_(
        task.run_id == run_id,
        task.attempts < task.max_attempts,
        due,
    )
    old_thread = exists(
        select(1).where(
            Thread.tid == task.tid,
            Thread.create_time.is_not(None),
            Thread.create_time < cutoff,
        )
    )
    default_order = (
        task.attempts.asc(),
        task.priority.desc(),
        task.target_type.asc(),
        task.tid.asc(),
        task.parent_post_pid.asc(),
        task.target_id.asc(),
        task.created_at.asc(),
        task.task_key.asc(),
    )
    tiered = (
        select(task)
        .where(eligible, ~old_thread, task.target_type == "comment")
        .order_by(*default_order)
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    priority_keys = _priority_correlated_exists_statement(
        eligible=eligible,
        cutoff=cutoff,
        limit=limit,
    )
    preaggregated = _priority_preaggregated_old_tids_statement(
        eligible=eligible,
        cutoff=cutoff,
        limit=limit,
    )
    return {
        "tiered_first_modern_comment": tiered,
        "priority_correlated_exists": priority_keys,
        "priority_preaggregated_old_tids": preaggregated,
    }


async def run_explain_probes(
    engine: AsyncEngine,
    *,
    run_id: str,
    now: datetime,
    priority_min_thread_year: int = 2021,
    limit: int = 1,
    index_state: str,
) -> dict[str, Any]:
    cutoff = cutoff_for_year(priority_min_thread_year)
    statements = build_explain_statements(
        run_id=run_id,
        now=now,
        cutoff=cutoff,
        limit=limit,
    )
    output: dict[str, Any] = {}
    async with engine.connect() as connection:
        database = str(await connection.scalar(text("SELECT current_database()")))
        validate_database_identity(database, engine.url)
        await connection.rollback()
        transaction = await connection.begin()
        try:
            await connection.exec_driver_sql("SET LOCAL statement_timeout = '5min'")
            for name, statement in statements.items():
                compiled = statement.compile(
                    dialect=connection.sync_connection.dialect,
                    compile_kwargs={"render_postcompile": True},
                )
                parameters = (
                    tuple(compiled.params[key] for key in compiled.positiontup)
                    if compiled.positiontup
                    else ()
                )
                result = await connection.exec_driver_sql(
                    "EXPLAIN (ANALYZE, BUFFERS, WAL, SETTINGS, FORMAT JSON) "
                    + compiled.string,
                    parameters,
                )
                plan = result.scalar_one()
                if isinstance(plan, str):
                    plan = json.loads(plan)
                output[name] = {
                    "index_state": index_state,
                    "now": now.isoformat(),
                    "limit": limit,
                    "explain": plan,
                }
        finally:
            await transaction.rollback()
    return output


async def lease_index_metadata(engine: AsyncEngine) -> list[dict[str, Any]]:
    query = text(
        """
        SELECT index_class.relname AS index_name,
               pg_relation_size(index_class.oid) AS size_bytes,
               pg_index.indisvalid AS is_valid,
               pg_index.indisready AS is_ready
        FROM pg_index
        JOIN pg_class AS index_class ON index_class.oid = pg_index.indexrelid
        JOIN pg_class AS table_class ON table_class.oid = pg_index.indrelid
        WHERE table_class.relname = 'research_web_enrichment_task'
        ORDER BY index_class.relname
        """
    )
    async with engine.connect() as connection:
        database = str(await connection.scalar(text("SELECT current_database()")))
        validate_database_identity(database, engine.url)
        rows = (await connection.execute(query)).mappings().all()
        await connection.rollback()
    return [dict(row) for row in rows]


async def create_v2_index_concurrently(engine: AsyncEngine) -> dict[str, Any]:
    """Build the proposed ASC-order index only on the explicitly isolated clone."""
    before = await lease_index_metadata(engine)
    existing = next((row for row in before if row["index_name"] == V2_INDEX_NAME), None)
    if existing is not None:
        if not existing["is_valid"] or not existing["is_ready"]:
            raise BenchmarkSafetyError("the v2 index name already exists but is not valid and ready")
        return {"created": False, "before": before, "after": before}

    autocommit_engine = create_async_engine(
        engine.url,
        isolation_level="AUTOCOMMIT",
        pool_pre_ping=True,
    )
    try:
        async with autocommit_engine.connect() as connection:
            database = str(await connection.scalar(text("SELECT current_database()")))
            validate_database_identity(database, engine.url)
            await connection.exec_driver_sql("SET lock_timeout = '5s'")
            await connection.exec_driver_sql("SET statement_timeout = '30min'")
            await connection.exec_driver_sql(V2_INDEX_SQL)
    finally:
        await autocommit_engine.dispose()

    after = await lease_index_metadata(engine)
    created = next((row for row in after if row["index_name"] == V2_INDEX_NAME), None)
    if created is None or not created["is_valid"] or not created["is_ready"]:
        raise RuntimeError("v2 index creation finished without a valid, ready index")
    return {"created": True, "before": before, "after": after}


def _safe_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, tuple):
        return [_safe_value(item) for item in value]
    if isinstance(value, list):
        return [_safe_value(item) for item in value]
    return value


def _task_snapshot(row: Any) -> dict[str, Any]:
    mapped = row._mapping
    output: dict[str, Any] = {}
    for column in _TOKEN_COLUMNS:
        key = column.key
        value = mapped[key]
        if key == "lease_token":
            output["lease_token_sha256"] = (
                hashlib.sha256(value.encode("utf-8")).hexdigest() if value else None
            )
        else:
            output[key] = _safe_value(value)
    return output


async def _counts(connection: Any, run_id: str) -> dict[str, int]:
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


async def _snapshots_for_keys(connection: Any, task_keys: Sequence[str]) -> dict[str, Any]:
    keys = sorted(set(task_keys))
    if not keys:
        return {"tasks": [], "attempts": []}
    task_result = await connection.execute(
        select(*_TOKEN_COLUMNS)
        .where(ResearchWebEnrichmentTask.task_key.in_(keys))
        .order_by(ResearchWebEnrichmentTask.task_key)
    )
    attempt_result = await connection.execute(
        select(*_ATTEMPT_COLUMNS)
        .where(ResearchWebEnrichmentAttempt.task_key.in_(keys))
        .order_by(
            ResearchWebEnrichmentAttempt.task_key,
            ResearchWebEnrichmentAttempt.lease_generation,
        )
    )
    attempts = [
        {column.key: _safe_value(row._mapping[column.key]) for column in _ATTEMPT_COLUMNS}
        for row in attempt_result
    ]
    return {"tasks": [_task_snapshot(row) for row in task_result], "attempts": attempts}


async def _exhausted_task_keys(
    connection: Any,
    run_id: str,
    now: datetime,
    task_keys: Sequence[str] | None = None,
) -> list[str]:
    conditions = [
        ResearchWebEnrichmentTask.run_id == run_id,
        ResearchWebEnrichmentTask.attempts >= ResearchWebEnrichmentTask.max_attempts,
        ResearchWebEnrichmentTask.status.in_(
            ("pending_web", "failed_retryable", "running")
        ),
        ResearchWebEnrichmentTask.lease_until.is_(None)
        | (ResearchWebEnrichmentTask.lease_until <= now),
    ]
    if task_keys is not None:
        conditions.append(ResearchWebEnrichmentTask.task_key.in_(set(task_keys)))
    result = await connection.scalars(
        select(ResearchWebEnrichmentTask.task_key).where(*conditions)
    )
    task_keys = sorted(result.all())
    if len(task_keys) > 10_000:
        raise BenchmarkSafetyError("rollback sample would sweep more than 10000 exhausted tasks")
    return task_keys


async def _committed_snapshot(engine: AsyncEngine, task_keys: Sequence[str]) -> dict[str, Any]:
    async with engine.connect() as connection:
        database = str(await connection.scalar(text("SELECT current_database()")))
        validate_database_identity(database, engine.url)
        await connection.rollback()
        transaction = await connection.begin()
        await connection.execute(
            text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        )
        snapshot = await _snapshots_for_keys(connection, task_keys)
        await transaction.rollback()
        return snapshot


def _classify_statement(statement: str) -> str:
    normalized = statement.lstrip().upper()
    if "FOR UPDATE" in normalized:
        return "candidate"
    if normalized.startswith(("UPDATE ", "INSERT ", "DELETE ")):
        return "write"
    if normalized.startswith("SELECT ") and "RESEARCH_WEB_ENRICHMENT_TASK" in normalized:
        if "ATTEMPTS >=" in normalized and "MAX_ATTEMPTS" in normalized:
            return "exhaustion"
        if "TASK_KEY IN" in normalized:
            return "readback"
        return "exhaustion"
    return "other"


def _attach_timing(engine: AsyncEngine) -> tuple[Any, Any]:
    def before_cursor_execute(connection, cursor, statement, parameters, context, executemany):
        tracker = connection.info.get("_web_lease_benchmark_tracker")
        if tracker is not None:
            tracker["started_at"] = time.perf_counter()
            tracker["active_statement"] = statement

    def after_cursor_execute(connection, cursor, statement, parameters, context, executemany):
        tracker = connection.info.get("_web_lease_benchmark_tracker")
        if tracker is None:
            return
        elapsed_ms = (time.perf_counter() - tracker.pop("started_at")) * 1000
        kind = _classify_statement(statement)
        tracker["timings_ms"][kind] += elapsed_ms
        if kind == "candidate":
            tracker["candidate_queries"] += 1
            tracker["candidate_sql_sha256"].append(
                hashlib.sha256(statement.encode("utf-8")).hexdigest()
            )
        elif kind == "readback":
            tracker["readback_queries"] += 1
        elif kind == "exhaustion":
            tracker["exhaustion_queries"] += 1
        elif kind == "write":
            tracker["write_queries"] += 1

    sync_engine = engine.sync_engine
    event.listen(sync_engine, "before_cursor_execute", before_cursor_execute)
    event.listen(sync_engine, "after_cursor_execute", after_cursor_execute)
    return before_cursor_execute, after_cursor_execute


def _detach_timing(engine: AsyncEngine, listeners: tuple[Any, Any]) -> None:
    before_cursor_execute, after_cursor_execute = listeners
    event.remove(engine.sync_engine, "before_cursor_execute", before_cursor_execute)
    event.remove(engine.sync_engine, "after_cursor_execute", after_cursor_execute)


async def validate_engine_identity(engine: AsyncEngine, expected_url: URL) -> dict[str, str]:
    async with engine.connect() as connection:
        actual_database = str(await connection.scalar(text("SELECT current_database()")))
        validate_database_identity(actual_database, expected_url)
        version = str(await connection.scalar(text("SELECT version()")))
        await connection.rollback()
    return {"database": actual_database, "postgres_version": version}


async def run_sample(
    engine: AsyncEngine,
    *,
    run_id: str,
    strategy: str,
    limit: int = 1,
    priority_min_thread_year: int = 2021,
    prioritize_comments: bool = True,
    now: datetime | None = None,
    sample_index: int = 1,
    task_keys: Sequence[str] | None = None,
    scenario: str | None = None,
    known_exhausted_task_keys: Sequence[str] | None = None,
    verify_run_counts: bool = True,
    temporary_task: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run one full lease call inside an outer transaction and roll it back."""
    if strategy not in EXPERIMENT_STRATEGIES:
        raise ValueError("unknown lease strategy")
    if limit < 1:
        raise ValueError("limit must be positive")
    current_time = now or datetime.now(UTC)
    cutoff = cutoff_for_year(priority_min_thread_year)
    tracker: dict[str, Any] = {
        "timings_ms": {
            "candidate": 0.0,
            "readback": 0.0,
            "exhaustion": 0.0,
            "write": 0.0,
            "other": 0.0,
        },
        "candidate_queries": 0,
        "readback_queries": 0,
        "exhaustion_queries": 0,
        "write_queries": 0,
        "candidate_sql_sha256": [],
    }
    listeners: tuple[Any, Any] | None = None
    selected_keys: list[str] = []
    leases: list[Any] = []
    total_ms = 0.0
    async with engine.connect() as connection:
        connection_database = str(await connection.scalar(text("SELECT current_database()")))
        validate_database_identity(connection_database, engine.url)
        await connection.rollback()
        outer_transaction = await connection.begin()
        try:
            before_counts = await _counts(connection, run_id) if verify_run_counts else None
            exhausted_keys = (
                list(known_exhausted_task_keys)
                if known_exhausted_task_keys is not None
                else await _exhausted_task_keys(
                    connection,
                    run_id,
                    current_time,
                    task_keys,
                )
            )
            if temporary_task is not None:
                if (
                    temporary_task["run_id"] != run_id
                    or task_keys is None
                    or temporary_task["task_key"] not in task_keys
                ):
                    raise BenchmarkSafetyError("temporary scenario fixture does not match the sample run")
                matching_thread = await connection.scalar(
                    select(func.count()).select_from(Thread).where(Thread.tid == temporary_task["tid"])
                )
                if matching_thread:
                    raise BenchmarkSafetyError("temporary unknown-year fixture tid already exists")
                await connection.execute(
                    insert(ResearchRun).values(**temporary_task["run_values"])
                )
                await connection.execute(
                    insert(ResearchWebEnrichmentTask).values(
                        **temporary_task["task_values"]
                    )
                )
            maker = async_sessionmaker(
                bind=connection,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
                info={},
            )
            listeners = _attach_timing(engine)
            connection.sync_connection.info["_web_lease_benchmark_tracker"] = tracker
            started_at = time.perf_counter()
            try:
                call_kwargs = {
                    "limit": limit,
                    "task_keys": task_keys,
                    "now": current_time,
                    "priority_min_thread_create_time": cutoff,
                    "prioritize_comments": prioritize_comments,
                }
                worker_id = f"lease-bench-{sample_index}"
                if strategy == "tiered":
                    leases = await lease_web_enrichment_tasks(
                        maker,
                        run_id,
                        worker_id=worker_id,
                        **call_kwargs,
                    )
                else:
                    from scripts.web_leasing_experiment import (
                        lease_web_enrichment_tasks_experimental,
                    )

                    experiment_strategy = (
                        "correlated-exists"
                        if strategy == "priority-keys"
                        else "preaggregated-old-tids"
                    )
                    leases = await lease_web_enrichment_tasks_experimental(
                        maker,
                        run_id,
                        worker_id,
                        strategy=experiment_strategy,
                        **call_kwargs,
                    )
                total_ms = (time.perf_counter() - started_at) * 1000
                selected_keys = [lease.task_key for lease in leases]
            finally:
                connection.sync_connection.info.pop("_web_lease_benchmark_tracker", None)
                if listeners is not None:
                    _detach_timing(engine, listeners)
                    listeners = None

            tracked_keys = [*selected_keys, *exhausted_keys, *(task_keys or ())]
            inside = await _snapshots_for_keys(connection, tracked_keys)
            inside_tasks = {row["task_key"]: row for row in inside["tasks"]}
            inside_attempts = {
                (row["task_key"], row["lease_generation"]): row for row in inside["attempts"]
            }
            for lease in leases:
                row = inside_tasks.get(lease.task_key)
                attempt = inside_attempts.get((lease.task_key, lease.lease_generation))
                expected_token_hash = hashlib.sha256(lease.lease_token.encode("utf-8")).hexdigest()
                if (
                    row is None
                    or row["status"] != "running"
                    or row["lease_generation"] != lease.lease_generation
                    or row["lease_token_sha256"] != expected_token_hash
                    or attempt is None
                    or attempt["status"] != "running"
                ):
                    raise RuntimeError("lease row/attempt verification failed inside savepoint")
            if exhausted_keys:
                changed = {row["task_key"]: row for row in inside["tasks"]}
                if any(changed.get(key, {}).get("status") != "failed_final" for key in exhausted_keys):
                    raise RuntimeError("exhausted task verification failed inside savepoint")

            committed_snapshot = await _committed_snapshot(
                engine,
                tracked_keys,
            )
            await outer_transaction.rollback()
            after_counts = await _counts(connection, run_id) if verify_run_counts else None
            rollback_snapshot = await _snapshots_for_keys(
                connection,
                tracked_keys,
            )
            exact_rollback_match = rollback_snapshot == committed_snapshot
            counts_match = (
                before_counts == after_counts if verify_run_counts else None
            )
            if counts_match is False or not exact_rollback_match:
                raise RuntimeError("outer rollback verification failed")
            await connection.rollback()
        finally:
            if listeners is not None:
                connection.sync_connection.info.pop("_web_lease_benchmark_tracker", None)
                _detach_timing(engine, listeners)
            if outer_transaction.is_active:
                await outer_transaction.rollback()
            if connection.in_transaction():
                await connection.rollback()
    return {
        "sample_index": sample_index,
        "strategy": strategy,
        "scenario": scenario,
        "limit": limit,
        "task_key_filter_count": len(task_keys) if task_keys is not None else None,
        "task_key_filter_sha256": hashlib.sha256(
            "\n".join(sorted(set(task_keys))).encode("utf-8")
        ).hexdigest()
        if task_keys
        else None,
        "now": current_time.isoformat(),
        "priority_cutoff": cutoff.isoformat(),
        "rows": len(selected_keys),
        "leased_task_keys": selected_keys,
        "exhausted_task_keys": exhausted_keys,
        "candidate_queries": tracker["candidate_queries"],
        "readback_queries": tracker["readback_queries"],
        "exhaustion_queries": tracker["exhaustion_queries"],
        "write_queries": tracker["write_queries"],
        "candidate_sql_sha256": tracker["candidate_sql_sha256"],
        "candidate_ms": round(tracker["timings_ms"]["candidate"], 3),
        "readback_ms": round(tracker["timings_ms"]["readback"], 3),
        "exhaustion_ms": round(tracker["timings_ms"]["exhaustion"], 3),
        "write_ms": round(tracker["timings_ms"]["write"], 3),
        "other_sql_ms": round(tracker["timings_ms"]["other"], 3),
        "total_ms": round(total_ms, 3),
        "rollback": {
            "counts_before": before_counts,
            "counts_after": after_counts,
            "counts_match": counts_match,
            "exact_rows_match_before_snapshot": exact_rollback_match,
            "rows_before": committed_snapshot,
            "rows_after": rollback_snapshot,
        },
    }


def _percentile(values: Sequence[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    weight = position - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight


def summarize_samples(samples: Sequence[dict[str, Any]]) -> dict[str, Any]:
    timings = [float(sample["total_ms"]) for sample in samples]
    candidate_timings = [float(sample["candidate_ms"]) for sample in samples]
    return {
        "sample_count": len(samples),
        "total_ms": {
            "p50": _percentile(timings, 0.50),
            "p95": _percentile(timings, 0.95),
            "max": max(timings) if timings else None,
        },
        "candidate_ms": {
            key: _percentile(candidate_timings, pct)
            for key, pct in (("p50", 0.50), ("p95", 0.95))
        },
    }


def interleaved_schedule(
    samples: int,
    strategies: Sequence[str] = STRATEGIES,
) -> list[tuple[int, int, str]]:
    if samples < 1:
        raise ValueError("samples must be positive")
    if not strategies or len(set(strategies)) != len(strategies):
        raise ValueError("strategies must be a non-empty unique sequence")
    if any(strategy not in EXPERIMENT_STRATEGIES for strategy in strategies):
        raise ValueError("unknown experiment strategy")
    schedule = []
    for pair_index in range(1, samples + 1):
        order = tuple(strategies) if pair_index % 2 else tuple(reversed(strategies))
        schedule.extend(
            (pair_index, order_index, strategy)
            for order_index, strategy in enumerate(order, start=1)
        )
    return schedule


async def run_interleaved(
    engine: AsyncEngine,
    *,
    run_id: str,
    samples: int,
    limit: int = 1,
    priority_min_thread_year: int = 2021,
    prioritize_comments: bool = True,
    now: datetime | None = None,
    strategies: Sequence[str] = STRATEGIES,
    task_keys: Sequence[str] | None = None,
    scenario: str | None = None,
    temporary_task: dict[str, Any] | None = None,
) -> dict[str, Any]:
    current_time = now or datetime.now(UTC)
    async with engine.connect() as connection:
        database = str(await connection.scalar(text("SELECT current_database()")))
        validate_database_identity(database, engine.url)
        await connection.rollback()
        transaction = await connection.begin()
        counts_before = await _counts(connection, run_id)
        exhausted_keys = await _exhausted_task_keys(
            connection,
            run_id,
            current_time,
            task_keys,
        )
        await transaction.rollback()
    results = []
    for pair_index, order_index, strategy in interleaved_schedule(samples, strategies):
        result = await run_sample(
            engine,
            run_id=run_id,
            strategy=strategy,
            limit=limit,
            priority_min_thread_year=priority_min_thread_year,
            prioritize_comments=prioritize_comments,
            now=current_time,
            sample_index=(pair_index - 1) * len(strategies) + order_index,
            task_keys=task_keys,
            scenario=scenario,
            temporary_task=temporary_task,
            known_exhausted_task_keys=exhausted_keys,
            verify_run_counts=False,
        )
        result["pair_index"] = pair_index
        result["order_index"] = order_index
        results.append(result)
    async with engine.connect() as connection:
        database = str(await connection.scalar(text("SELECT current_database()")))
        validate_database_identity(database, engine.url)
        await connection.rollback()
        transaction = await connection.begin()
        counts_after = await _counts(connection, run_id)
        await transaction.rollback()
    counts_match = counts_before == counts_after
    if not counts_match:
        raise RuntimeError("interleaved group changed task/attempt row counts")
    return {
        "database": database,
        "run_id": run_id,
        "now": current_time.isoformat(),
        "scenario": scenario,
        "limit": limit,
        "strategies": list(strategies),
        "task_key_filter_count": len(task_keys) if task_keys is not None else None,
        "task_key_filter_sha256": hashlib.sha256(
            "\n".join(sorted(set(task_keys))).encode("utf-8")
        ).hexdigest()
        if task_keys
        else None,
        "exhausted_task_keys": exhausted_keys,
        "run_counts_before": counts_before,
        "run_counts_after": counts_after,
        "run_counts_match": counts_match,
        "samples": results,
    }


async def run_scenario_group(
    engine: AsyncEngine,
    *,
    run_id: str,
    scenario: str,
    limit: int,
    sample_pairs: int = 30,
    priority_min_thread_year: int = 2021,
    prioritize_comments: bool = True,
    now: datetime,
    index_state: str,
    strategies: Sequence[str] = EXPERIMENT_STRATEGIES,
) -> dict[str, Any]:
    selection = await scenario_task_keys(
        engine,
        run_id=run_id,
        scenario=scenario,
        now=now,
        priority_min_thread_year=priority_min_thread_year,
        max_keys=8,
    )
    task_keys = selection["task_keys"]
    temporary_task = None
    sample_run_id = run_id
    if scenario == "unknown_year" and not task_keys:
        temporary_task = temporary_unknown_year_fixture(now)
        sample_run_id = temporary_task["run_id"]
        task_keys = [temporary_task["task_key"]]
        selection.update(
            {
                "task_key_filter_count": 1,
                "task_key_filter_sha256": hashlib.sha256(
                    task_keys[0].encode("utf-8")
                ).hexdigest(),
                "synthetic_transactional_fixture": True,
                "note": (
                    "No real unknown-year candidates exist in this snapshot; each sample inserts "
                    "one temporary run/task with an absent thread tid and rolls it back."
                ),
            }
        )
    if scenario != "slow_empty_layers_ip_nonempty" and not task_keys:
        return {
            "status": "unavailable",
            "scenario": scenario,
            "limit": limit,
            "selection": {key: value for key, value in selection.items() if key != "task_keys"},
            "reason": "The isolated snapshot has no real rows for this focused scenario.",
        }
    group = await run_interleaved(
        engine,
        run_id=sample_run_id,
        samples=sample_pairs,
        limit=limit,
        priority_min_thread_year=priority_min_thread_year,
        prioritize_comments=prioritize_comments,
        now=now,
        strategies=strategies,
        task_keys=task_keys,
        scenario=scenario,
        temporary_task=temporary_task,
    )
    group["status"] = "completed"
    group["source_run_id"] = run_id
    group["synthetic_transactional_fixture"] = temporary_task is not None
    group["selection"] = {key: value for key, value in selection.items() if key != "task_keys"}
    group["summary_by_strategy"] = {
        strategy: summarize_samples(
            [sample for sample in group["samples"] if sample["strategy"] == strategy]
        )
        for strategy in strategies
    }
    group["priority_min_thread_year"] = priority_min_thread_year
    group["prioritize_comments"] = prioritize_comments
    group["index_state"] = index_state
    group["cache_note"] = (
        "Warm/cache-active group; task/attempt counts are checked once at group start/end, "
        "and each sample performs exact MVCC before/after row rollback checks."
    )
    return group


async def run_cli(args: argparse.Namespace) -> dict[str, Any]:
    raw_url = resolve_database_url(args.database_url_env)
    parsed_url = validate_database_url(raw_url)
    identity_engine = create_async_engine(raw_url)
    try:
        database = await validate_engine_identity(identity_engine, parsed_url)
    finally:
        await identity_engine.dispose()

    engine = create_async_engine(raw_url, pool_pre_ping=True)
    current_time = datetime.now(UTC)
    try:
        group = await run_interleaved(
            engine,
            run_id=args.run_id,
            samples=args.samples,
            priority_min_thread_year=args.priority_min_thread_year,
            prioritize_comments=args.prioritize_comments,
            now=current_time,
            strategies=(args.strategy,),
        )
    finally:
        await engine.dispose()
    samples = group["samples"]
    parameter_bytes = json.dumps(
        {
            "run_id": args.run_id,
            "priority_min_thread_year": args.priority_min_thread_year,
            "prioritize_comments": args.prioritize_comments,
            "samples": args.samples,
            "strategy": args.strategy,
        },
        sort_keys=True,
    ).encode("utf-8")
    return {
        "database": database,
        "strategy": args.strategy,
        "parameter_fingerprint": hashlib.sha256(parameter_bytes).hexdigest(),
        "run_id": args.run_id,
        "priority_min_thread_year": args.priority_min_thread_year,
        "priority_cutoff": cutoff_for_year(args.priority_min_thread_year).isoformat(),
        "prioritize_comments": args.prioritize_comments,
        "sample_count": args.samples,
        "samples": samples,
        "summary": summarize_samples(samples),
        "rollback_check": {
            "run_counts_before": group["run_counts_before"],
            "run_counts_after": group["run_counts_after"],
            "run_counts_match": group["run_counts_match"],
            "exact_task_attempt_rows_checked_per_sample": len(samples),
            "all_exact_row_checks_match": all(
                sample["rollback"]["exact_rows_match_before_snapshot"]
                for sample in samples
            ),
        },
        "commit_cost_ms": None,
        "notes": [
            "Every measured lease call committed only its savepoint; the external transaction was rolled back.",
            "A real-commit measurement requires a separately resettable clone and is not represented here.",
            "EXPLAIN buffers/temp spill are recorded by the separate explain probe, not included in sample timings.",
        ],
    }


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    try:
        output = asyncio.run(run_cli(args))
    except BenchmarkSafetyError as error:
        print(str(error), file=sys.stderr)
        return 2
    except Exception as error:
        print(f"benchmark failed ({type(error).__name__}); database URL is not shown", file=sys.stderr)
        return 1
    print(json.dumps(output, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
