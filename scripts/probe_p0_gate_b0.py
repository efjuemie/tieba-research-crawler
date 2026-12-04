from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from scripts.benchmark_web_leasing import (
    DATABASE_URL_ENV,
    PGDATA_ENV,
    BenchmarkSafetyError,
    _prepared_plan_on_connection,
    resolve_database_url,
    resolve_pgdata,
    run_sample,
    validate_engine_identity,
)
from src.research.web_fallback.tasks import lease_web_enrichment_tasks

RUN_ID = "43f340ad-66c4-493f-91c7-fc5612b5b93f"
NOW = datetime.fromisoformat("2026-12-04T01:02:23.364939+08:00")
CUTOFF = datetime.fromisoformat("2021-01-01T00:00:00+08:00")
DATABASE = "tieba_p0_index_lease_test"
INDEX_NAME = "ix_rwt_exhausted_sweep_p0"


def type_has_timezone(type_name: str) -> bool:
    return type_name in {"timestamp with time zone", "timestamptz"}


def plan_nodes(plan: dict[str, Any]) -> list[dict[str, Any]]:
    fields = (
        "Node Type",
        "Parent Relationship",
        "Relation Name",
        "Index Name",
        "Plan Rows",
        "Actual Rows",
        "Actual Loops",
        "Rows Removed by Filter",
        "Rows Removed by Index Recheck",
        "Shared Hit Blocks",
        "Shared Read Blocks",
        "Temp Read Blocks",
        "Temp Written Blocks",
        "Sort Method",
        "Sort Space Used",
        "Sort Space Type",
        "Index Cond",
        "Filter",
        "Sort Key",
        "Heap Fetches",
    )
    result = []

    def visit(node: dict[str, Any]) -> None:
        result.append({key: node[key] for key in fields if key in node})
        for child in node.get("Plans", []):
            visit(child)

    visit(plan["Plan"])
    return result


async def server_metadata(connection: Any) -> dict[str, str]:
    row = (
        await connection.execute(
            text(
                "SELECT current_setting('TimeZone'), "
                "(SELECT data_type FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = 'thread' "
                "AND column_name = 'create_time')"
            )
        )
    ).one()
    return {"timezone": str(row[0]), "thread_create_time_type": str(row[1])}


async def index_definitions(connection: Any) -> list[dict[str, str]]:
    rows = (
        await connection.execute(
            text(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE schemaname = 'public' "
                "AND tablename = 'research_web_enrichment_task' ORDER BY indexname"
            )
        )
    ).all()
    return [
        {
            "name": str(name),
            "definition": str(definition),
            "definition_sha256": hashlib.sha256(str(definition).encode()).hexdigest(),
        }
        for name, definition in rows
    ]


async def aggregate_distribution(
    connection: Any,
    *,
    cutoff_value: datetime,
    cutoff_parameter_type: str,
    create_time_type: str,
    timezone_name: str,
) -> dict[str, Any]:
    bind_has_tz = type_has_timezone(cutoff_parameter_type)
    column_has_tz = type_has_timezone(create_time_type)
    if bind_has_tz == column_has_tz:
        cutoff_expression = "th.create_time < :cutoff"
    elif column_has_tz:
        cutoff_expression = "th.create_time < (:cutoff AT TIME ZONE :timezone_name)"
    else:
        cutoff_expression = "(th.create_time AT TIME ZONE :timezone_name) < :cutoff"

    sql = text(
        """
        WITH run_state AS (
            SELECT status FROM research_run WHERE run_id = :run_id
        ),
        eligible AS (
            SELECT t.*, r.status AS run_status
            FROM research_web_enrichment_task AS t
            CROSS JOIN run_state AS r
            WHERE t.run_id = :run_id
              AND r.status NOT IN ('cancelled', 'canceled')
              AND t.attempts < t.max_attempts
              AND (
                    t.status = 'pending_web'
                    OR (
                        t.status = 'failed_retryable'
                        AND (t.next_retry_at IS NULL OR t.next_retry_at <= :now)
                    )
                    OR (
                        t.status = 'running'
                        AND t.lease_until <= :now
                    )
              )
        ),
        categorized AS (
            SELECT
                e.run_status,
                CASE
                    WHEN e.target_type = 'comment' THEN 'comment'
                    WHEN e.target_type IN ('thread', 'post')
                         AND replace(e.requested_fields_json::text, ' ', '') = '["ip_location_text"]'
                        THEN 'ip_only'
                    WHEN e.target_type IN ('thread', 'post') THEN 'regular'
                    ELSE 'other'
                END AS task_class,
                CASE
                    WHEN th.tid IS NULL THEN 'missing_thread'
                    WHEN th.create_time IS NULL THEN 'null_create_time'
                    WHEN __CUTOFF_EXPRESSION__ THEN 'old'
                    ELSE 'recent'
                END AS thread_era
            FROM eligible AS e
            LEFT JOIN thread AS th ON th.tid = e.tid
        )
        SELECT run_status, task_class, thread_era, count(*) AS eligible_count
        FROM categorized
        GROUP BY run_status, task_class, thread_era
        ORDER BY run_status, task_class, thread_era
        """.replace("__CUTOFF_EXPRESSION__", cutoff_expression)
    )
    result = await connection.execute(
        sql,
        {
            "run_id": RUN_ID,
            "now": NOW,
            "cutoff": cutoff_value,
            "timezone_name": timezone_name,
        },
    )
    cells = [
        {
            "run_status": str(row[0]),
            "task_class": str(row[1]),
            "thread_era": str(row[2]),
            "eligible_count": int(row[3]),
        }
        for row in result
    ]
    return {"query_sha256": hashlib.sha256(str(sql).encode()).hexdigest(), "cells": cells}


def write_artifact(path: Path, output: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(output, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


async def main() -> None:
    _, configured_url = resolve_database_url(DATABASE_URL_ENV)
    expected_data_directory = resolve_pgdata(PGDATA_ENV)
    if configured_url.database != "tieba_p0_lease_test":
        raise BenchmarkSafetyError("database URL must identify the fixed unindexed clone")
    candidate_url = configured_url.set(database=DATABASE)
    engine = create_async_engine(
        candidate_url,
        pool_pre_ping=True,
        pool_size=2,
        max_overflow=0,
        pool_use_lifo=True,
    )
    try:
        identity = await validate_engine_identity(engine, candidate_url, expected_data_directory)
        if identity["database"] != DATABASE or identity["server_port"] != 55432:
            raise BenchmarkSafetyError("connected database identity does not match the indexed clone")

        async with engine.connect() as connection:
            indexes = await index_definitions(connection)
            time_metadata = await server_metadata(connection)
            await connection.rollback()
        if not any(index["name"] == INDEX_NAME for index in indexes):
            raise BenchmarkSafetyError("accepted A index is absent from the candidate clone")

        lease_fn = partial(
            lease_web_enrichment_tasks,
            force_exhaustion_custom_plan=True,
        )
        warmups = []
        expected_pid: int | None = None
        captured_sql: list[dict[str, Any]] = []
        sample: dict[str, Any] | None = None
        for sample_index in range(1, 8):
            sample = await run_sample(
                engine,
                expected_url=candidate_url,
                expected_data_directory=expected_data_directory,
                run_id=RUN_ID,
                strategy="accepted_a_indexed_custom",
                lease_fn=lease_fn,
                now=NOW,
                sample_index=sample_index,
                captured_sql=captured_sql if sample_index == 7 else None,
            )
            pid = int(sample["backend_pid"])
            if expected_pid is None:
                expected_pid = pid
            if pid != expected_pid:
                raise BenchmarkSafetyError("B0 warmup changed backend PID")
            if sample["plan_control_queries"] != 3:
                raise BenchmarkSafetyError("accepted A did not issue three plan controls")
            if not sample["rollback"]["exact_rows_match_before_snapshot"]:
                raise BenchmarkSafetyError("B0 warmup rollback did not match")
            warmups.append(
                {
                    "sample_index": sample_index,
                    "backend_pid": pid,
                    "plan_control_queries": sample["plan_control_queries"],
                    "plan_control_ms": sample["plan_control_ms"],
                    "candidate_tier_queries": sample["candidate_tier_queries"],
                }
            )

        if sample is None or expected_pid is None:
            raise RuntimeError("B0 warmup did not run")
        candidate_sql = [item for item in captured_sql if item.get("kind") == "candidate"]
        tiers = list(sample["candidate_tier_queries"])
        if not candidate_sql or len(candidate_sql) != len(tiers):
            raise BenchmarkSafetyError("captured candidate SQL did not match actual tier counters")

        plans = []
        cutoff_binding: dict[str, Any] | None = None
        distribution: dict[str, Any] | None = None
        async with engine.connect() as connection:
            transaction = await connection.begin()
            pid = int(await connection.scalar(text("SELECT pg_backend_pid()")))
            mode = str(await connection.scalar(text("SELECT current_setting('plan_cache_mode')")))
            if pid != expected_pid or mode != "auto":
                raise BenchmarkSafetyError("prepared-plan connection did not retain PID and auto mode")
            try:
                for tier, captured in zip(tiers[:3], candidate_sql[:3], strict=True):
                    prepared = await _prepared_plan_on_connection(connection, captured)
                    if int(prepared["backend_pid"]) != expected_pid:
                        raise BenchmarkSafetyError("prepared plan came from a different backend")
                    cutoff_args = [
                        (index, value)
                        for index, value in enumerate(captured["parameters"])
                        if isinstance(value, datetime) and value.year == 2021
                    ]
                    if len(cutoff_args) != 1:
                        raise BenchmarkSafetyError("actual candidate SQL has no unique 2021 cutoff bind")
                    cutoff_index, cutoff_value = cutoff_args[0]
                    current_cutoff = {
                        "value": cutoff_value.isoformat(),
                        "python_tzinfo": (
                            str(cutoff_value.tzinfo) if cutoff_value.tzinfo is not None else None
                        ),
                        "postgres_type": prepared["parameter_types"][cutoff_index],
                    }
                    if cutoff_binding is None:
                        cutoff_binding = current_cutoff
                    elif cutoff_binding != current_cutoff:
                        raise BenchmarkSafetyError("actual candidate tiers had different cutoff binds")
                    plans.append(
                        {
                            "tier": tier,
                            "statement_sha256": prepared["statement_md5"],
                            "parameter_count": len(captured["parameters"]),
                            "parameter_types": prepared["parameter_types"],
                            "plan_cache_mode": prepared["plan_cache_mode"],
                            "generic_plans_before_explain": prepared[
                                "generic_plans_before_explain"
                            ],
                            "custom_plans_before_explain": prepared[
                                "custom_plans_before_explain"
                            ],
                            "execution_plan": plan_nodes(prepared["plan"]),
                        }
                    )
                if cutoff_binding is None:
                    raise BenchmarkSafetyError("no public candidate cutoff bind was captured")
                cutoff_args = [
                    value
                    for value in candidate_sql[0]["parameters"]
                    if isinstance(value, datetime) and value.year == 2021
                ]
                distribution = await aggregate_distribution(
                    connection,
                    cutoff_value=cutoff_args[0],
                    cutoff_parameter_type=cutoff_binding["postgres_type"],
                    create_time_type=time_metadata["thread_create_time_type"],
                    timezone_name=time_metadata["timezone"],
                )
            finally:
                await transaction.rollback()

        output = {
            "event": "web_leasing_p0_gate_b0",
            "run_id": RUN_ID,
            "now": NOW.isoformat(),
            "requested_cutoff": CUTOFF.isoformat(),
            "actual_public_cutoff_bind": cutoff_binding,
            "database_time_metadata": time_metadata,
            "priority_min_thread_year": 2021,
            "comments_priority": True,
            "hard_cutoff": False,
            "newest_first": False,
            "task_keys": None,
            "limit": 1,
            "accepted_a": {
                "database": DATABASE,
                "force_exhaustion_custom_plan": True,
                "plan_mode_after_success": "auto",
                "index_definitions": indexes,
            },
            "identity": identity,
            "aggregate_eligible_distribution": distribution,
            "backend_pid": expected_pid,
            "warmups": warmups,
            "candidate_tier_counts": sample["candidate_tier_queries"],
            "captured_candidate_statement_count": len(candidate_sql),
            "prepared_candidate_plans": plans,
            "note": (
                "Single read-only structural pass on the accepted A clone. Plans cover only tiers "
                "reached by the unchanged public limit-1 call; no task-key filters or large limit."
            ),
        }
        path = Path("docs/superpowers/evidence/web-leasing-p0-gate-b0-20261204.json")
        write_artifact(path, output)
        print(
            json.dumps(
                {
                    "artifact": str(path),
                    "backend_pid": expected_pid,
                    "eligible_cells": len(distribution["cells"]),
                    "candidate_tier_counts": sample["candidate_tier_queries"],
                    "plan_summaries": [
                        {"tier": plan["tier"], "nodes": plan["execution_plan"]}
                        for plan in plans
                    ],
                },
                indent=2,
            )
        )
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
