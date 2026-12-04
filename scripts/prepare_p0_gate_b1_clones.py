from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from scripts.benchmark_web_leasing import (
    DATABASE_URL_ENV,
    EXHAUSTED_INDEX_NAME,
    EXHAUSTED_INDEX_SQL,
    PGDATA_ENV,
    BenchmarkSafetyError,
    resolve_database_url,
    resolve_pgdata,
    validate_engine_identity,
)

DATABASES = {
    "baseline": "tieba_p0_lease_test",
    "candidate": "tieba_p0_index_lease_test",
}
IP_INDEX_NAME = "ix_rwt_ip_only_lease_p0"
IP_INDEX_SQL = f"""
CREATE INDEX CONCURRENTLY {IP_INDEX_NAME}
ON public.research_web_enrichment_task
USING btree (
    run_id,
    attempts,
    priority DESC,
    target_type,
    tid,
    parent_post_pid,
    target_id,
    created_at,
    task_key
)
WHERE attempts < max_attempts
  AND status IN ('pending_web', 'failed_retryable', 'running')
  AND target_type IN ('thread', 'post')
  AND replace((requested_fields_json)::character varying, ' ', '') = '["ip_location_text"]'
"""


async def index_state(engine: Any, name: str) -> dict[str, Any] | None:
    async with engine.connect() as connection:
        row = (
            await connection.execute(
                text(
                    "SELECT i.indisvalid, i.indisready, pg_get_indexdef(c.oid), "
                    "pg_get_expr(i.indpred, i.indrelid), pg_relation_size(c.oid) "
                    "FROM pg_class AS c "
                    "JOIN pg_index AS i ON i.indexrelid = c.oid "
                    "JOIN pg_namespace AS n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = 'public' AND c.relname = :name"
                ),
                {"name": name},
            )
        ).one_or_none()
        await connection.rollback()
    if row is None:
        return None
    return {
        "valid": bool(row[0]),
        "ready": bool(row[1]),
        "definition_sha256": hashlib.sha256(str(row[2]).encode()).hexdigest(),
        "predicate_sha256": hashlib.sha256(str(row[3]).encode()).hexdigest(),
        "definition": str(row[2]),
        "predicate": str(row[3]),
        "size_bytes": int(row[4]),
    }


async def create_index(url: Any, expected_url: Any, data_directory: Path, statement: str) -> None:
    engine = create_async_engine(url, isolation_level="AUTOCOMMIT", pool_pre_ping=True)
    try:
        identity = await validate_engine_identity(engine, expected_url, data_directory)
        if identity["database"] != expected_url.database or identity["server_port"] != 55432:
            raise BenchmarkSafetyError("DDL target does not match the fixed isolated clone")
        async with engine.connect() as connection:
            await connection.exec_driver_sql(statement)
    finally:
        await engine.dispose()


def write_artifact(path: Path, result: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


async def main() -> None:
    _, base_url = resolve_database_url(DATABASE_URL_ENV)
    data_directory = resolve_pgdata(PGDATA_ENV)
    if base_url.database != DATABASES["baseline"]:
        raise BenchmarkSafetyError("environment URL must name the fixed baseline clone")
    urls = {
        "baseline": base_url,
        "candidate": base_url.set(database=DATABASES["candidate"]),
    }
    engines = {
        name: create_async_engine(url, pool_pre_ping=True)
        for name, url in urls.items()
    }
    try:
        identities = {
            name: await validate_engine_identity(engines[name], urls[name], data_directory)
            for name in DATABASES
        }
        if any(
            identities[name]["database"] != DATABASES[name]
            or identities[name]["server_port"] != 55432
            for name in DATABASES
        ):
            raise BenchmarkSafetyError("clone identity guard failed")
        baseline_a = await index_state(engines["baseline"], EXHAUSTED_INDEX_NAME)
        candidate_a = await index_state(engines["candidate"], EXHAUSTED_INDEX_NAME)
        candidate_b = await index_state(engines["candidate"], IP_INDEX_NAME)
        if baseline_a is not None or not candidate_a or not candidate_a["valid"] or not candidate_a["ready"]:
            raise BenchmarkSafetyError("pre-DDL clone index state did not match A baseline")
        if candidate_b is not None:
            raise BenchmarkSafetyError("B1 candidate index already exists")

        await create_index(urls["baseline"], urls["baseline"], data_directory, EXHAUSTED_INDEX_SQL)
        await create_index(urls["candidate"], urls["candidate"], data_directory, IP_INDEX_SQL)

        baseline_a = await index_state(engines["baseline"], EXHAUSTED_INDEX_NAME)
        candidate_a = await index_state(engines["candidate"], EXHAUSTED_INDEX_NAME)
        candidate_b = await index_state(engines["candidate"], IP_INDEX_NAME)
        if not baseline_a or not baseline_a["valid"] or not baseline_a["ready"]:
            raise BenchmarkSafetyError("baseline A index did not become valid and ready")
        if not candidate_a or not candidate_a["valid"] or not candidate_a["ready"]:
            raise BenchmarkSafetyError("candidate A index is not valid and ready")
        if not candidate_b or not candidate_b["valid"] or not candidate_b["ready"]:
            raise BenchmarkSafetyError("B1 index did not become valid and ready")

        result = {
            "event": "web_leasing_p0_gate_b1_clone_indexes",
            "identities": identities,
            "data_directory_matches": True,
            "baseline_a_index": baseline_a,
            "candidate_a_index": candidate_a,
            "candidate_b1_index": candidate_b,
            "candidate_b1_ddl_sha256": hashlib.sha256(IP_INDEX_SQL.encode()).hexdigest(),
            "note": (
                "DDL was run with AUTOCOMMIT only on the two dedicated 127.0.0.1:55432 clones. "
                "No production database or migration was modified."
            ),
        }
        path = Path("docs/superpowers/evidence/web-leasing-p0-gate-b1-indexes-20261204.json")
        write_artifact(path, result)
        print(
            json.dumps(
                {
                    "artifact": str(path),
                    "baseline_a_valid_ready": baseline_a["valid"] and baseline_a["ready"],
                    "candidate_a_valid_ready": candidate_a["valid"] and candidate_a["ready"],
                    "candidate_b1_valid_ready": candidate_b["valid"] and candidate_b["ready"],
                    "candidate_b1_index_bytes": candidate_b["size_bytes"],
                },
                indent=2,
            )
        )
    finally:
        for engine in engines.values():
            await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
