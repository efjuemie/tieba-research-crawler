from __future__ import annotations

import asyncio
import json
from functools import partial
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from scripts.benchmark_web_leasing import (
    DATABASE_URL_ENV,
    EXHAUSTED_INDEX_NAME,
    PGDATA_ENV,
    BenchmarkSafetyError,
    _prepared_plan_on_connection,
    resolve_database_url,
    resolve_pgdata,
    run_sample,
    validate_engine_identity,
)
from scripts.probe_p0_gate_b0 import INDEX_NAME as ACCEPTED_A_INDEX_NAME
from scripts.probe_p0_gate_b0 import (
    NOW,
    RUN_ID,
    index_definitions,
    plan_nodes,
    server_metadata,
)
from src.research.web_fallback.tasks import lease_web_enrichment_tasks

DATABASES = {
    "baseline_a_only": "tieba_p0_lease_test",
    "candidate_a_plus_b1": "tieba_p0_index_lease_test",
}
B1_INDEX_NAME = "ix_rwt_ip_only_lease_p0"
WARMUP_COUNT = 7


def write_artifact(path: Path, result: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


async def capture_database_plans(
    label: str,
    database: str,
    configured_url: Any,
    expected_data_directory: Path,
) -> dict[str, Any]:
    url = configured_url.set(database=database)
    engine = create_async_engine(
        url,
        pool_pre_ping=True,
        pool_size=2,
        max_overflow=0,
        pool_use_lifo=True,
    )
    try:
        identity = await validate_engine_identity(engine, url, expected_data_directory)
        async with engine.connect() as connection:
            indexes = await index_definitions(connection)
            await connection.rollback()
        lease_fn = partial(
            lease_web_enrichment_tasks,
            force_exhaustion_custom_plan=True,
            use_ip_only_index_guard=True,
        )
        captured_sql: list[dict[str, Any]] = []
        warmups = []
        expected_pid: int | None = None
        sample: dict[str, Any] | None = None
        for sample_index in range(1, WARMUP_COUNT + 1):
            sample = await run_sample(
                engine,
                expected_url=url,
                expected_data_directory=expected_data_directory,
                run_id=RUN_ID,
                strategy=label,
                lease_fn=lease_fn,
                now=NOW,
                sample_index=sample_index,
                captured_sql=captured_sql if sample_index == WARMUP_COUNT else None,
            )
            pid = int(sample["backend_pid"])
            if expected_pid is None:
                expected_pid = pid
            if pid != expected_pid:
                raise BenchmarkSafetyError(f"{label} warmup changed backend PID")
            if sample["plan_control_queries"] != 3:
                raise BenchmarkSafetyError(f"{label} did not use the accepted A exhaustion path")
            if not sample["rollback"]["exact_rows_match_before_snapshot"]:
                raise BenchmarkSafetyError(f"{label} warmup changed committed rows")
            warmups.append(
                {
                    "sample_index": sample_index,
                    "backend_pid": pid,
                    "candidate_tier_queries": sample["candidate_tier_queries"],
                    "plan_control_queries": sample["plan_control_queries"],
                    "rollback_exact": sample["rollback"]["exact_rows_match_before_snapshot"],
                }
            )

        if sample is None or expected_pid is None:
            raise RuntimeError(f"{label} did not execute a warmup")
        candidate_sql = [item for item in captured_sql if item.get("kind") == "candidate"]
        tiers = list(sample["candidate_tier_queries"])
        if len(candidate_sql) != len(tiers) or len(candidate_sql) < 3:
            raise BenchmarkSafetyError(f"{label} candidate SQL did not match the reached tiers")

        async with engine.connect() as connection:
            transaction = await connection.begin()
            pid = int(await connection.scalar(text("SELECT pg_backend_pid()")))
            mode = str(await connection.scalar(text("SELECT current_setting('plan_cache_mode')")))
            if (pid, mode) != (expected_pid, "auto"):
                raise BenchmarkSafetyError(f"{label} plan connection changed PID or plan mode")
            try:
                prepared_plans = []
                for tier, captured in zip(tiers[:3], candidate_sql[:3], strict=True):
                    prepared = await _prepared_plan_on_connection(connection, captured)
                    if prepared["backend_pid"] != expected_pid or prepared["plan_cache_mode"] != "auto":
                        raise BenchmarkSafetyError(f"{label} plan did not use the warmed auto backend")
                    prepared_plans.append(
                        {
                            "tier": tier,
                            "sql_md5": prepared["statement_md5"],
                            "parameter_count": len(captured["parameters"]),
                            "parameter_types": prepared["parameter_types"],
                            "plan_cache_mode": prepared["plan_cache_mode"],
                            "generic_plan_seen_before_explain": (
                                prepared["generic_plans_before_explain"] > 0
                            ),
                            "generic_plans_before_explain": prepared[
                                "generic_plans_before_explain"
                            ],
                            "custom_plans_before_explain": prepared[
                                "custom_plans_before_explain"
                            ],
                            "nodes": plan_nodes(prepared["plan"]),
                        }
                    )
            finally:
                await transaction.rollback()

        async with engine.connect() as connection:
            time_metadata = await server_metadata(connection)
            await connection.rollback()
        return {
            "label": label,
            "database": identity["database"],
            "identity": identity,
            "indexes": [index["name"] for index in indexes],
            "ip_only_index_guard_enabled": label == "candidate_a_plus_b1",
            "time_metadata": time_metadata,
            "backend_pid": expected_pid,
            "plan_cache_mode_after_warmups": "auto",
            "warmups": warmups,
            "reached_tiers": tiers,
            "prepared_plans": prepared_plans,
        }
    finally:
        await engine.dispose()


async def main() -> None:
    _, configured_url = resolve_database_url(DATABASE_URL_ENV)
    expected_data_directory = resolve_pgdata(PGDATA_ENV)
    if configured_url.database != DATABASES["baseline_a_only"]:
        raise BenchmarkSafetyError("database URL must identify the fixed baseline clone")

    results = []
    for label, database in DATABASES.items():
        result = await capture_database_plans(
            label,
            database,
            configured_url,
            expected_data_directory,
        )
        indexes = set(result["indexes"])
        if ACCEPTED_A_INDEX_NAME not in indexes or EXHAUSTED_INDEX_NAME not in indexes:
            raise BenchmarkSafetyError(f"{label} is missing the accepted A exhaustion index")
        if label == "candidate_a_plus_b1" and B1_INDEX_NAME not in indexes:
            raise BenchmarkSafetyError("candidate clone is missing the B1 IP-only index")
        if label == "baseline_a_only" and B1_INDEX_NAME in indexes:
            raise BenchmarkSafetyError("baseline clone unexpectedly has the B1 index")
        results.append(result)

    output = {
        "event": "web_leasing_p0_gate_b1_prepared_plan",
        "run_id": RUN_ID,
        "now": NOW.isoformat(),
        "priority_min_thread_year": 2021,
        "comments_priority": True,
        "hard_cutoff": False,
        "newest_first": False,
        "task_keys": None,
        "limit": 1,
        "warmups_per_clone": WARMUP_COUNT,
        "same_public_lease_function": True,
        "accepted_a_flag": "force_exhaustion_custom_plan=True",
        "results": results,
        "note": (
            "Plan-only B1 gate: both clones use the accepted A exhaustion index and the same code; "
            "only the candidate clone has the B1 IP-only partial index. No performance pairs run here."
        ),
    }
    path = Path("docs/superpowers/evidence/web-leasing-p0-gate-b1-plan-20261204.json")
    write_artifact(path, output)
    print(
        json.dumps(
            {
                "artifact": str(path),
                "results": [
                    {
                        "database": result["database"],
                        "backend_pid": result["backend_pid"],
                        "tiers": result["reached_tiers"],
                        "plans": result["prepared_plans"],
                    }
                    for result in results
                ],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
