from __future__ import annotations

import asyncio
import json
from functools import partial
from pathlib import Path
from typing import Any

from sqlalchemy.ext.asyncio import create_async_engine

from scripts.benchmark_web_leasing import (
    DATABASE_URL_ENV,
    EXHAUSTED_INDEX_NAME,
    PGDATA_ENV,
    BenchmarkSafetyError,
    resolve_database_url,
    resolve_pgdata,
    run_sample,
    summarize,
    validate_engine_identity,
)
from scripts.probe_p0_gate_b0 import INDEX_NAME as ACCEPTED_A_INDEX_NAME
from scripts.probe_p0_gate_b0 import NOW, RUN_ID, index_definitions
from src.research.web_fallback.tasks import lease_web_enrichment_tasks

DATABASES = {
    "baseline_a_only": "tieba_p0_lease_test",
    "candidate_a_plus_b1": "tieba_p0_index_lease_test",
}
B1_INDEX_NAME = "ix_rwt_ip_only_lease_p0"
WARMUP_COUNT = 6
PAIR_COUNT = 30
METRICS = (
    "lease_total_ms",
    "candidate_ms",
    "exhaustion_query_ms",
    "exhaustion_effective_ms",
    "plan_control_ms",
    "write_ms",
)


def write_artifact(path: Path, result: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def has_b1_guard(statement: str) -> bool:
    normalized = " ".join(statement.lower().split())
    return (
        "'pending_web'" in normalized
        and "'failed_retryable'" in normalized
        and "'running'" in normalized
        and "'[\"ip_location_text\"]'" in normalized
    )


def public_sample(sample: dict[str, Any], arm: str, phase: str, pair: int | None = None) -> dict[str, Any]:
    return {
        "arm": arm,
        "phase": phase,
        "pair": pair,
        "sample_index": sample["sample_index"],
        "backend_pid": sample["backend_pid"],
        "candidate_tier_queries": sample["candidate_tier_queries"],
        "plan_control_queries": sample["plan_control_queries"],
        "plan_control_ms": sample["plan_control_ms"],
        "candidate_ms": sample["candidate_ms"],
        "exhaustion_query_ms": sample["exhaustion_query_ms"],
        "exhaustion_effective_ms": sample["exhaustion_effective_ms"],
        "write_ms": sample["write_ms"],
        "lease_total_ms": sample["lease_total_ms"],
        "rows": sample["rows"],
        "selected_key_set_sha256": sample["selected_key_set_sha256"],
        "inside_business_state_sha256": sample["inside_business_state_sha256"],
        "rollback_exact": sample["rollback"]["exact_rows_match_before_snapshot"],
    }


async def main() -> None:
    _, configured_url = resolve_database_url(DATABASE_URL_ENV)
    expected_data_directory = resolve_pgdata(PGDATA_ENV)
    if configured_url.database != DATABASES["baseline_a_only"]:
        raise BenchmarkSafetyError("database URL must identify the fixed baseline clone")

    engines = {
        arm: create_async_engine(
            configured_url.set(database=database),
            pool_pre_ping=True,
            pool_size=2,
            max_overflow=0,
            pool_use_lifo=True,
        )
        for arm, database in DATABASES.items()
    }
    arm_urls = {arm: configured_url.set(database=database) for arm, database in DATABASES.items()}
    identities = {}
    index_names = {}
    expected_pids: dict[str, int] = {}
    lease_functions = {
        "baseline_a_only": partial(
            lease_web_enrichment_tasks,
            force_exhaustion_custom_plan=True,
        ),
        "candidate_a_plus_b1": partial(
            lease_web_enrichment_tasks,
            force_exhaustion_custom_plan=True,
            use_ip_only_index_guard=True,
        ),
    }
    try:
        for arm, engine in engines.items():
            identities[arm] = await validate_engine_identity(
                engine,
                arm_urls[arm],
                expected_data_directory,
            )
            async with engine.connect() as connection:
                indexes = await index_definitions(connection)
                await connection.rollback()
            index_names[arm] = [index["name"] for index in indexes]
            if ACCEPTED_A_INDEX_NAME not in index_names[arm] or EXHAUSTED_INDEX_NAME not in index_names[arm]:
                raise BenchmarkSafetyError(f"{arm} is missing the accepted A exhaustion index")
            if (arm == "candidate_a_plus_b1") != (B1_INDEX_NAME in index_names[arm]):
                raise BenchmarkSafetyError(f"{arm} B1 index state does not match the screen design")

        warmups: dict[str, list[dict[str, Any]]] = {arm: [] for arm in DATABASES}
        warmup_sql: dict[str, list[dict[str, Any]]] = {arm: [] for arm in DATABASES}
        for arm in DATABASES:
            for ordinal in range(1, WARMUP_COUNT + 1):
                sample_index = (0 if arm == "baseline_a_only" else 10) + ordinal
                sample = await run_sample(
                    engines[arm],
                    expected_url=arm_urls[arm],
                    expected_data_directory=expected_data_directory,
                    run_id=RUN_ID,
                    strategy=arm,
                    lease_fn=lease_functions[arm],
                    now=NOW,
                    sample_index=sample_index,
                    captured_sql=warmup_sql[arm] if ordinal == WARMUP_COUNT else None,
                )
                pid = int(sample["backend_pid"])
                if arm not in expected_pids:
                    expected_pids[arm] = pid
                if pid != expected_pids[arm]:
                    raise BenchmarkSafetyError(f"{arm} warmup changed backend PID")
                if sample["plan_control_queries"] != 3:
                    raise BenchmarkSafetyError(f"{arm} did not use accepted A for exhaustion")
                if not sample["rollback"]["exact_rows_match_before_snapshot"]:
                    raise BenchmarkSafetyError(f"{arm} warmup changed committed rows")
                warmups[arm].append(
                    {
                        "sample_index": sample_index,
                        "backend_pid": pid,
                        "candidate_tier_queries": sample["candidate_tier_queries"],
                        "plan_control_queries": sample["plan_control_queries"],
                        "rollback_exact": sample["rollback"]["exact_rows_match_before_snapshot"],
                    }
                )

            statements = [item for item in warmup_sql[arm] if item.get("kind") == "candidate"]
            if len(statements) < 3:
                raise BenchmarkSafetyError(f"{arm} did not capture all slow-combination tiers")
            guard_present = has_b1_guard(statements[2]["statement"])
            expected_guard = arm == "candidate_a_plus_b1"
            if guard_present != expected_guard:
                raise BenchmarkSafetyError(f"{arm} candidate SQL guard does not match its arm")

        pairs = []
        raw_samples = []
        for pair_number in range(1, PAIR_COUNT + 1):
            order = (
                ("baseline_a_only", "candidate_a_plus_b1")
                if pair_number % 2
                else ("candidate_a_plus_b1", "baseline_a_only")
            )
            pair_samples = {}
            for position, arm in enumerate(order):
                sample_index = 100 + (pair_number - 1) * 2 + position
                sample = await run_sample(
                    engines[arm],
                    expected_url=arm_urls[arm],
                    expected_data_directory=expected_data_directory,
                    run_id=RUN_ID,
                    strategy=arm,
                    lease_fn=lease_functions[arm],
                    now=NOW,
                    sample_index=sample_index,
                )
                if int(sample["backend_pid"]) != expected_pids[arm]:
                    raise BenchmarkSafetyError(f"{arm} pair sample changed backend PID")
                if sample["plan_control_queries"] != 3:
                    raise BenchmarkSafetyError(f"{arm} pair sample omitted A plan controls")
                if not sample["rollback"]["exact_rows_match_before_snapshot"]:
                    raise BenchmarkSafetyError(f"{arm} pair sample failed exact rollback")
                pair_samples[arm] = sample
                raw_samples.append(public_sample(sample, arm, "pair", pair_number))

            baseline = pair_samples["baseline_a_only"]
            candidate = pair_samples["candidate_a_plus_b1"]
            pairs.append(
                {
                    "pair": pair_number,
                    "order": list(order),
                    "same_selected_keys": (
                        baseline["selected_key_set_sha256"]
                        == candidate["selected_key_set_sha256"]
                    ),
                    "same_inside_business_state": (
                        baseline["inside_business_state_sha256"]
                        == candidate["inside_business_state_sha256"]
                    ),
                    "both_rollback_exact": all(
                        sample["rollback"]["exact_rows_match_before_snapshot"]
                        for sample in pair_samples.values()
                    ),
                }
            )

        by_arm = {
            arm: [sample for sample in raw_samples if sample["arm"] == arm]
            for arm in DATABASES
        }
        summaries = {
            arm: {metric: summarize(samples, metric) for metric in METRICS}
            for arm, samples in by_arm.items()
        }
        output = {
            "event": "web_leasing_p0_gate_b1_30_pair_verification",
            "run_id": RUN_ID,
            "now": NOW.isoformat(),
            "priority_min_thread_year": 2021,
            "comments_priority": True,
            "hard_cutoff": False,
            "newest_first": False,
            "task_keys": None,
            "limit": 1,
            "warmups_per_arm": WARMUP_COUNT,
            "pairs": PAIR_COUNT,
            "pair_order": "baseline,candidate then candidate,baseline, alternating",
            "accepted_a_flag": "force_exhaustion_custom_plan=True on both arms",
            "b1_guard": "False on baseline; True only on candidate",
            "plan_control_queries_per_call": {"baseline": 3, "candidate": 3},
            "identities": identities,
            "index_names": index_names,
            "backend_pids": expected_pids,
            "warmup_checks": warmups,
            "pairs_equal": all(
                pair["same_selected_keys"]
                and pair["same_inside_business_state"]
                and pair["both_rollback_exact"]
                for pair in pairs
            ),
            "pair_checks": pairs,
            "summaries": summaries,
            "samples": raw_samples,
            "note": (
                "Formal B1 verification. Both arms use accepted A; baseline has no B1 index or guard, "
                "candidate has the single B1 index and explicitly enables the slow-path guard. "
                "No production database, DDL, or migration is involved."
            ),
        }
        path = Path("docs/superpowers/evidence/web-leasing-p0-gate-b1-30pairs-20261204.json")
        write_artifact(path, output)
        print(
            json.dumps(
                {
                    "artifact": str(path),
                    "backend_pids": expected_pids,
                    "pairs_equal": output["pairs_equal"],
                    "summaries": summaries,
                },
                indent=2,
            )
        )
    finally:
        for engine in engines.values():
            await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
