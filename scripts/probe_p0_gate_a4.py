from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from scripts.benchmark_web_leasing import (
    DATABASE_URL_ENV,
    PGDATA_ENV,
    BenchmarkSafetyError,
    _percentile,
    resolve_database_url,
    resolve_pgdata,
    run_interleaved,
    run_sample,
    validate_engine_identity,
)
from src.research.web_fallback.tasks import lease_web_enrichment_tasks

if TYPE_CHECKING:
    from sqlalchemy.engine import URL


RUN_ID = "43f340ad-66c4-493f-91c7-fc5612b5b93f"
NOW = datetime.fromisoformat("2026-12-04T01:02:23.364939+08:00")
DATABASES = {
    "baseline": "tieba_p0_lease_test",
    "indexed_custom": "tieba_p0_index_lease_test",
}
INDEX_NAME = "ix_rwt_exhausted_sweep_p0"


def metric_summary(samples: list[dict[str, Any]], key: str) -> dict[str, Any]:
    values = [float(sample[key]) for sample in samples]
    return {
        "count": len(values),
        "p50": _percentile(values, 0.50),
        "p95": _percentile(values, 0.95),
        "max": max(values) if values else None,
    }


async def index_state(engine: Any) -> dict[str, Any]:
    async with engine.connect() as connection:
        rows = (
            await connection.execute(
                text(
                    "SELECT i.indisvalid, i.indisready, pg_get_indexdef(c.oid), "
                    "pg_get_expr(i.indpred, i.indrelid) "
                    "FROM pg_class AS c "
                    "JOIN pg_index AS i ON i.indexrelid = c.oid "
                    "JOIN pg_namespace AS n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = 'public' AND c.relname = :name"
                ),
                {"name": INDEX_NAME},
            )
        ).all()
        await connection.rollback()
    if not rows:
        return {"present": False}
    if len(rows) != 1:
        raise BenchmarkSafetyError("unexpected duplicate exhaustion-index name")
    row = rows[0]
    return {
        "present": True,
        "valid": bool(row[0]),
        "ready": bool(row[1]),
        "definition_sha256": hashlib.sha256(str(row[2]).encode()).hexdigest(),
        "predicate_sha256": hashlib.sha256(str(row[3]).encode()).hexdigest(),
    }


async def backend_state(engine: Any) -> dict[str, Any]:
    async with engine.connect() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT pg_backend_pid(), current_setting('plan_cache_mode'), "
                    "current_database(), inet_server_port(), "
                    "(SELECT count(*) FILTER (WHERE generic_plans > 0) "
                    "FROM pg_prepared_statements WHERE statement LIKE '%max_attempts%'), "
                    "(SELECT count(*) FILTER (WHERE custom_plans > 0) "
                    "FROM pg_prepared_statements WHERE statement LIKE '%max_attempts%')"
                )
            )
        ).one()
        await connection.rollback()
    return {
        "backend_pid": int(row[0]),
        "plan_cache_mode": str(row[1]),
        "database": str(row[2]),
        "server_port": int(row[3]),
        "prepared_with_generic": int(row[4]),
        "prepared_with_custom": int(row[5]),
    }


def write_artifact(path: Path, output: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(output, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


async def main() -> None:
    _, configured_url = resolve_database_url(DATABASE_URL_ENV)
    expected_data_directory = resolve_pgdata(PGDATA_ENV)
    if configured_url.database != DATABASES["baseline"]:
        raise BenchmarkSafetyError("database URL must name the fixed unindexed clone")
    url_by_strategy: dict[str, URL] = {
        "baseline": configured_url,
        "indexed_custom": configured_url.set(database=DATABASES["indexed_custom"]),
    }
    engines = {
        strategy: create_async_engine(
            url,
            pool_pre_ping=True,
            pool_size=2,
            max_overflow=0,
            pool_use_lifo=True,
        )
        for strategy, url in url_by_strategy.items()
    }
    try:
        identities = {
            strategy: await validate_engine_identity(
                engines[strategy], url_by_strategy[strategy], expected_data_directory
            )
            for strategy in DATABASES
        }
        if any(
            identities[name]["database"] != DATABASES[name]
            or identities[name]["server_port"] != 55432
            for name in DATABASES
        ):
            raise BenchmarkSafetyError("connected database identity does not match the fixed clones")
        indexes = {name: await index_state(engines[name]) for name in DATABASES}
        if indexes["baseline"]["present"]:
            raise BenchmarkSafetyError("baseline clone unexpectedly has the exhaustion index")
        if not (
            indexes["indexed_custom"].get("present")
            and indexes["indexed_custom"].get("valid")
            and indexes["indexed_custom"].get("ready")
        ):
            raise BenchmarkSafetyError("candidate exhaustion index is not valid and ready")

        lease_fns = {
            "baseline": lease_web_enrichment_tasks,
            "indexed_custom": partial(
                lease_web_enrichment_tasks,
                force_exhaustion_custom_plan=True,
            ),
        }
        warmups: list[dict[str, Any]] = []
        pids: dict[str, int] = {}
        sample_index = 1
        for warmup_pair in range(1, 7):
            order = (
                ("baseline", "indexed_custom")
                if warmup_pair % 2
                else ("indexed_custom", "baseline")
            )
            pair_samples = []
            for strategy in order:
                captured_sql: list[dict[str, Any]] = []
                result = await run_sample(
                    engines[strategy],
                    expected_url=url_by_strategy[strategy],
                    expected_data_directory=expected_data_directory,
                    run_id=RUN_ID,
                    strategy=strategy,
                    lease_fn=lease_fns[strategy],
                    now=NOW,
                    sample_index=sample_index,
                    captured_sql=captured_sql,
                )
                sample_index += 1
                result.update({"phase": "warmup", "warmup_pair": warmup_pair})
                result["statement_shapes"] = [
                    {
                        "kind": item["kind"],
                        "parameter_count": len(item["parameters"]),
                        "sha256": hashlib.sha256(str(item["statement"]).encode()).hexdigest(),
                    }
                    for item in captured_sql
                ]
                prior_pid = pids.setdefault(strategy, int(result["backend_pid"]))
                if prior_pid != int(result["backend_pid"]):
                    raise BenchmarkSafetyError(f"{strategy} backend PID changed during warmup")
                if not result["rollback"]["exact_rows_match_before_snapshot"]:
                    raise BenchmarkSafetyError(f"{strategy} warmup rollback did not match")
                if result["plan_control_queries"] != (3 if strategy == "indexed_custom" else 0):
                    raise BenchmarkSafetyError(f"{strategy} plan-control query count changed")
                pair_samples.append(result)
                warmups.append(result)
            if len({item["selected_key_set_sha256"] for item in pair_samples}) != 1:
                raise BenchmarkSafetyError("warmup pair selected different task keys")

        backend_after_warmup = {
            strategy: await backend_state(engines[strategy]) for strategy in DATABASES
        }
        for strategy, state in backend_after_warmup.items():
            if state["backend_pid"] != pids[strategy] or state["plan_cache_mode"] != "auto":
                raise BenchmarkSafetyError(f"{strategy} did not retain the same PID and auto mode")

        measured = await run_interleaved(
            engine_by_strategy=engines,
            lease_fn_by_strategy=lease_fns,
            expected_url_by_strategy=url_by_strategy,
            expected_data_directory=expected_data_directory,
            run_id=RUN_ID,
            pairs=30,
            now=NOW,
            index_state_by_strategy={
                "baseline": "original indexes only",
                "indexed_custom": "existing valid/ready exhaustion index",
            },
        )
        samples = measured["samples"]
        for strategy in DATABASES:
            arm = [item for item in samples if item["strategy"] == strategy]
            expected_controls = 3 if strategy == "indexed_custom" else 0
            if len(arm) != 30 or {int(item["backend_pid"]) for item in arm} != {pids[strategy]}:
                raise BenchmarkSafetyError(f"{strategy} sample count or backend PID changed")
            if any(item["plan_control_queries"] != expected_controls for item in arm):
                raise BenchmarkSafetyError(f"{strategy} plan-control counts did not match")
            if any(item["exhaustion_effective_ms"] is None for item in arm):
                raise BenchmarkSafetyError(f"{strategy} P01 effective timing was missing")
            if any(not item["rollback"]["exact_rows_match_before_snapshot"] for item in arm):
                raise BenchmarkSafetyError(f"{strategy} outer rollback check failed")

        backend_final = {strategy: await backend_state(engines[strategy]) for strategy in DATABASES}
        for strategy, state in backend_final.items():
            if state["backend_pid"] != pids[strategy] or state["plan_cache_mode"] != "auto":
                raise BenchmarkSafetyError(f"{strategy} did not restore auto on the same backend")

        summary_by_strategy = {}
        for strategy in DATABASES:
            arm = [item for item in samples if item["strategy"] == strategy]
            summary_by_strategy[strategy] = {
                "lease_total_ms": metric_summary(arm, "lease_total_ms"),
                "exhaustion_effective_ms": metric_summary(arm, "exhaustion_effective_ms"),
                "exhaustion_select_ms": metric_summary(arm, "exhaustion_query_ms"),
                "candidate_ms": metric_summary(arm, "candidate_ms"),
                "plan_control_ms": metric_summary(arm, "plan_control_ms"),
                "plan_control_query_counts": [item["plan_control_queries"] for item in arm],
                "backend_pid": pids[strategy],
            }

        output = {
            "event": "web_leasing_p0_gate_a3_screen",
            "run_id": RUN_ID,
            "now": NOW.isoformat(),
            "priority_year": 2021,
            "limit": 1,
            "task_keys": None,
            "comments_priority": True,
            "hard_cutoff": False,
            "newest_first": False,
            "pair_count": 30,
            "warmup_pairs_per_arm": 6,
            "expected_data_directory": str(expected_data_directory),
            "identities": identities,
            "index_states": indexes,
            "backend_state_after_warmup": backend_after_warmup,
            "backend_state_final": backend_final,
            "warmups": warmups,
            "measured": measured,
            "measured_summary_by_strategy": summary_by_strategy,
            "all_pairs_key_equivalent": measured["all_pair_selected_keys_match"],
            "all_pair_inside_business_states_match": measured[
                "all_pair_inside_business_states_match"
            ],
            "all_counts_match": measured["run_counts_match"],
            "all_outer_rollbacks_exact": measured["all_exact_rollback_checks_match"],
            "note": (
                "Thirty interleaved pairs are the formal A comparison. P01 exhaustion_effective_ms includes "
                "flush, plan-mode controls, exhaustion SELECT, and state cleanup. "
                "exhaustion_query_ms is only the prepared SELECT timing."
            ),
        }
        artifact = Path("docs/superpowers/evidence/web-leasing-p0-gate-a4-30pairs-20261204.json")
        write_artifact(artifact, output)
        print(
            json.dumps(
                {
                    "artifact": str(artifact),
                    "warmup_count": len(warmups),
                    "sample_count": len(samples),
                    "summary": summary_by_strategy,
                    "all_pairs_key_equivalent": output["all_pairs_key_equivalent"],
                    "all_pair_inside_business_states_match": output[
                        "all_pair_inside_business_states_match"
                    ],
                    "all_counts_match": output["all_counts_match"],
                    "all_outer_rollbacks_exact": output["all_outer_rollbacks_exact"],
                },
                indent=2,
            )
        )
    finally:
        for engine in engines.values():
            await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
