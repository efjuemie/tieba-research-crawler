"""Small same-connection probe for the P0-3R plan-cache control experiment."""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import platform
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg
import sqlalchemy
from sqlalchemy import event, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from scripts.benchmark_web_leasing import (
    DATABASE_URL_ENV,
    EXHAUSTED_INDEX_NAME,
    PGDATA_ENV,
    _classify_statement,
    _prepared_plan_on_connection,
    resolve_database_url,
    resolve_pgdata,
    validate_engine_identity,
)
from src.research.models import ResearchWebEnrichmentTask

ROOT = Path(__file__).resolve().parents[1]
EXPECTED_PGDATA = Path(
    r"C:\Users\efjuemie\.codex\worktrees\web-lease-p0-short-term\data\pgdata"
)
EXPECTED_DATABASE = "tieba_p0_index_lease_test"
RUN_ID = "43f340ad-66c4-493f-91c7-fc5612b5b93f"
FIXED_NOW = datetime.fromisoformat("2026-12-04T01:02:23.364939+08:00").astimezone(UTC)
CALLS_PER_MODE = 10
OUTPUT = ROOT / "docs/superpowers/evidence/web-leasing-p0-gate-a0-probe-20261204.json"
PREVIOUS_PLAN = (
    ROOT
    / "docs/superpowers/evidence/web-leasing-p0-gate-c-same-connection-plan-20261204.json"
)


def _json_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def _plan_indexes(plan: dict[str, Any]) -> list[str]:
    names: list[str] = []

    def visit(node: dict[str, Any]) -> None:
        name = node.get("Index Name")
        if name:
            names.append(str(name))
        for key in ("Plans", "InitPlan", "Subplans"):
            for child in node.get(key, []):
                visit(child)

    visit(plan["Plan"])
    return names


async def main() -> None:
    raw_url, url = resolve_database_url(DATABASE_URL_ENV)
    pgdata = resolve_pgdata(PGDATA_ENV)
    if url.database != EXPECTED_DATABASE or pgdata != EXPECTED_PGDATA:
        raise RuntimeError("A0 target is not the recorded indexed lease-test clone")

    engine = create_async_engine(url, pool_size=1, max_overflow=0)
    identity = await validate_engine_identity(engine, url, pgdata)
    if identity["database"] != EXPECTED_DATABASE:
        raise RuntimeError("A0 connected database identity did not match the indexed clone")

    compiled = (
        select(ResearchWebEnrichmentTask)
        .where(
            ResearchWebEnrichmentTask.run_id == RUN_ID,
            ResearchWebEnrichmentTask.attempts >= ResearchWebEnrichmentTask.max_attempts,
            ResearchWebEnrichmentTask.status.in_(
                ("pending_web", "failed_retryable", "running")
            ),
            (
                ResearchWebEnrichmentTask.lease_until.is_(None)
                | (ResearchWebEnrichmentTask.lease_until <= FIXED_NOW)
            ),
        )
        .compile(
            dialect=engine.sync_engine.dialect,
            compile_kwargs={"render_postcompile": True},
        )
    )
    compiled_md5 = hashlib.md5(str(compiled).encode("utf-8")).hexdigest()
    previous = json.loads(PREVIOUS_PLAN.read_text(encoding="utf-8"))
    expected_md5 = previous["diagnostic"]["statement_md5"]
    if compiled_md5 != expected_md5 or len(compiled.positiontup or ()) != 5:
        raise RuntimeError("A0 ORM statement is not the original five-bind exhaustion SQL")

    stmt = select(ResearchWebEnrichmentTask).where(
        ResearchWebEnrichmentTask.run_id == RUN_ID,
        ResearchWebEnrichmentTask.attempts >= ResearchWebEnrichmentTask.max_attempts,
        ResearchWebEnrichmentTask.status.in_(
            ("pending_web", "failed_retryable", "running")
        ),
        (
            ResearchWebEnrichmentTask.lease_until.is_(None)
            | (ResearchWebEnrichmentTask.lease_until <= FIXED_NOW)
        ),
    )

    captured: list[dict[str, Any]] = []

    def capture(
        connection: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        if _classify_statement(statement) == "exhaustion":
            captured.append(
                {
                    "statement": statement,
                    "parameters": copy.deepcopy(parameters),
                }
            )

    event.listen(engine.sync_engine, "before_cursor_execute", capture)
    result: dict[str, Any] = {
        "baseline_commit": "949fa6c96ec86c1786663d4aec9f128dc6bf01be",
        "stage": "A0 indexed clone same-connection bound-status probe",
        "identity": identity,
        "snapshot": {
            "run_id": RUN_ID,
            "now": FIXED_NOW.isoformat(),
            "soft_cutoff_year": 2021,
            "hard_cutoff": None,
            "prioritize_comments": True,
            "newest_first": False,
            "task_keys": None,
            "limit": 1,
        },
        "libraries": {
            "python": platform.python_version(),
            "sqlalchemy": sqlalchemy.__version__,
            "asyncpg": asyncpg.__version__,
        },
        "query_fingerprint": {
            "compiled_md5": compiled_md5,
            "previous_actual_sql_md5": expected_md5,
            "matches_previous_five_bind_sql": True,
            "compiled_parameter_count": len(compiled.positiontup or ()),
        },
        "arms": {},
    }

    try:
        async with engine.connect() as connection:
            outer = await connection.begin()
            try:
                maker = async_sessionmaker(
                    bind=connection,
                    expire_on_commit=False,
                    join_transaction_mode="create_savepoint",
                )
                async with maker() as session:
                    async with session.begin():
                        pid, previous_mode, search_path = (
                            await session.execute(
                                text(
                                    "SELECT pg_backend_pid(), current_setting('plan_cache_mode'), "
                                    "current_setting('search_path')"
                                )
                            )
                        ).one()
                        if previous_mode != "auto":
                            raise RuntimeError("A0 backend did not start in auto plan mode")

                        index_row = (
                            await session.execute(
                                text(
                                    "SELECT i.indisvalid, i.indisready, "
                                    "pg_relation_size(i.indexrelid), pg_get_indexdef(i.indexrelid) "
                                    "FROM pg_index AS i JOIN pg_class AS c "
                                    "ON c.oid = i.indexrelid "
                                    "WHERE c.relnamespace = 'public'::regnamespace "
                                    "AND c.relname = :index_name"
                                ),
                                {"index_name": EXHAUSTED_INDEX_NAME},
                            )
                        ).one_or_none()
                        if index_row is None or not index_row[0] or not index_row[1]:
                            raise RuntimeError("P0 exhausted index is missing or not ready")
                        if "attempts >= max_attempts" not in index_row[3]:
                            raise RuntimeError("P0 exhausted index predicate did not match")
                        result["backend_pid"] = int(pid)
                        result["plan_cache_mode_initial"] = str(previous_mode)
                        result["search_path"] = str(search_path)
                        result["index"] = {
                            "valid": bool(index_row[0]),
                            "ready": bool(index_row[1]),
                            "size_bytes": int(index_row[2]),
                            "definition": str(index_row[3]),
                        }

                        async def run_arm(mode: str) -> list[dict[str, Any]]:
                            samples: list[dict[str, Any]] = []
                            for call_index in range(1, CALLS_PER_MODE + 1):
                                started = time.perf_counter()
                                rows = (await session.scalars(stmt)).all()
                                elapsed_ms = (time.perf_counter() - started) * 1000
                                if not captured:
                                    raise RuntimeError("actual exhaustion SELECT was not captured")
                                actual = captured[-1]
                                statement_md5 = hashlib.md5(
                                    actual["statement"].encode("utf-8")
                                ).hexdigest()
                                if statement_md5 != expected_md5:
                                    raise RuntimeError("executed exhaustion SQL hash changed")
                                if len(actual["parameters"]) != 5:
                                    raise RuntimeError("executed exhaustion query lost a bound parameter")
                                state = (
                                    await session.execute(
                                        text(
                                            "SELECT pg_backend_pid(), current_setting('plan_cache_mode'), "
                                            "name, parameter_types::text[], generic_plans, custom_plans "
                                            "FROM pg_prepared_statements WHERE md5(statement) = :md5 "
                                            "ORDER BY generic_plans DESC, custom_plans DESC LIMIT 1"
                                        ),
                                        {"md5": statement_md5},
                                    )
                                ).one_or_none()
                                if state is None:
                                    raise RuntimeError("target SELECT was not prepared on the probe backend")
                                if int(state[0]) != int(pid) or str(state[1]) != mode:
                                    raise RuntimeError("A0 backend or plan mode changed during a sample")
                                if len(state[3]) != 5:
                                    raise RuntimeError("prepared query parameter types were not five-bound")
                                samples.append(
                                    {
                                        "call_index": call_index,
                                        "elapsed_ms": round(elapsed_ms, 3),
                                        "rows": len(rows),
                                        "backend_pid": int(state[0]),
                                        "plan_cache_mode": str(state[1]),
                                        "prepared_name": str(state[2]),
                                        "parameter_types": [str(item) for item in state[3]],
                                        "generic_plans": int(state[4]),
                                        "custom_plans": int(state[5]),
                                    }
                                )
                            return samples

                        result["arms"]["auto"] = await run_arm("auto")
                        auto_capture = captured[-1]
                        auto_plan = await _prepared_plan_on_connection(
                            await session.connection(), auto_capture
                        )
                        result["plans"] = {"auto_after_call_10": auto_plan}

                        await session.execute(
                            text("SET LOCAL plan_cache_mode = force_custom_plan")
                        )
                        if (
                            await session.scalar(text("SELECT current_setting('plan_cache_mode')"))
                            != "force_custom_plan"
                        ):
                            raise RuntimeError("force_custom_plan did not take effect")
                        result["arms"]["force_custom_plan"] = await run_arm(
                            "force_custom_plan"
                        )
                        force_capture = captured[-1]
                        force_plan = await _prepared_plan_on_connection(
                            await session.connection(), force_capture
                        )
                        result["plans"]["force_custom_after_call_10"] = force_plan
                        result["plans"]["force_custom_after_call_10"]["used_indexes"] = (
                            _plan_indexes(force_plan["plan"])
                        )

                        await session.execute(
                            text("SELECT set_config('plan_cache_mode', :mode, true)"),
                            {"mode": str(previous_mode)},
                        )
                        restored = await session.scalar(
                            text("SELECT current_setting('plan_cache_mode')")
                        )
                        if restored != previous_mode:
                            raise RuntimeError("plan_cache_mode was not restored before savepoint release")
                        result["mode_restored_before_savepoint_release"] = str(restored)

                await outer.rollback()
                after = (
                    await connection.execute(
                        text("SELECT pg_backend_pid(), current_setting('plan_cache_mode')")
                    )
                ).one()
                await connection.rollback()
                result["mode_after_outer_rollback"] = {
                    "backend_pid": int(after[0]),
                    "plan_cache_mode": str(after[1]),
                }
                if int(after[0]) != int(pid) or after[1] != previous_mode:
                    raise RuntimeError("outer rollback did not restore the same backend to auto")
            except BaseException:
                if outer.is_active:
                    await outer.rollback()
                raise
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", capture)
        await engine.dispose()

    captured_item = captured[-1]
    result["actual_exhaustion_sql"] = captured_item["statement"]
    result["actual_parameters"] = _json_value(captured_item["parameters"])
    result["capture_count"] = len(captured)
    result["forced_plan_indexes"] = result["plans"]["force_custom_after_call_10"][
        "used_indexes"
    ]
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "database": identity["database"],
                "backend_pid": result["backend_pid"],
                "calls_per_mode": CALLS_PER_MODE,
                "auto_ms": [item["elapsed_ms"] for item in result["arms"]["auto"]],
                "force_custom_ms": [
                    item["elapsed_ms"] for item in result["arms"]["force_custom_plan"]
                ],
                "auto_plan_indexes": _plan_indexes(auto_plan["plan"]),
                "force_custom_plan_indexes": result["forced_plan_indexes"],
                "output": str(OUTPUT),
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    asyncio.run(main())
