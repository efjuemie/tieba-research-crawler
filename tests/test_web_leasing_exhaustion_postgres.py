"""Positive exhaustion-sweep coverage on a random schema in the isolated clone."""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import Column, MetaData, PrimaryKeyConstraint, Table, event, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from tiebameow.models.orm import Thread

from src.core.models import ResearchRun
from src.research.models import ResearchWebEnrichmentAttempt, ResearchWebEnrichmentTask
from src.research.web_fallback.tasks import lease_web_enrichment_tasks

_CLONE_DB = "tieba_p0_lease_test"
_CLONE_PORT = 55432


@pytest.mark.asyncio
async def test_pg_exhaustion_sweep_matches_with_partial_index_and_respects_task_scope():
    database_url = os.environ.get("TIEBA_P0_LEASE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("set TIEBA_P0_LEASE_TEST_DATABASE_URL to the isolated P0 clone")
    url = make_url(database_url)
    if (
        url.drivername != "postgresql+asyncpg"
        or url.host != "127.0.0.1"
        or url.port != _CLONE_PORT
        or url.database != _CLONE_DB
    ):
        pytest.fail("the PostgreSQL exhaustion test only accepts the isolated P0 clone")

    schema = f"leasep0_exhaust_{uuid4().hex[:12]}"
    index_name = f"ix_leasep0_exhaust_{uuid4().hex[:8]}"
    now = datetime(2026, 12, 4, 2, 0, tzinfo=UTC)
    before = now - timedelta(seconds=1)
    after = now + timedelta(minutes=1)
    run_ids = ("p0-exhaust-baseline", "p0-exhaust-indexed")
    task_cases = (
        ("max_pending_null", "pending_web", 3, 3, None, None, "old-pending"),
        ("max_retry_expired", "failed_retryable", 3, 3, before, "preserve-me", "old-retry"),
        ("max_running_expired", "running", 3, 3, before, None, "old-running"),
        ("max_running_future", "running", 3, 3, after, "future-running", "old-future"),
        ("below_max_retry_future", "failed_retryable", 2, 3, None, "below-max", "old-below"),
        ("above_max_pending", "pending_web", 4, 3, None, "above-max", "old-above"),
        ("other_status_at_max", "completed", 3, 3, None, "completed", "old-completed"),
        ("unselected_expired", "pending_web", 3, 3, None, "unselected", "old-unselected"),
    )
    scoped_case_names = {case[0] for case in task_cases} - {"unselected_expired"}
    admin_engine = create_async_engine(
        database_url,
        connect_args={"server_settings": {"statement_timeout": "10000", "lock_timeout": "5000"}},
    )
    schema_engine = None
    try:
        async with admin_engine.begin() as connection:
            database, port, _schema = (
                await connection.execute(
                    text("SELECT current_database(), inet_server_port(), current_schema()")
                )
            ).one()
            assert (database, port) == (_CLONE_DB, _CLONE_PORT)
            task_tid_nullable = await connection.scalar(
                text(
                    "SELECT is_nullable FROM information_schema.columns "
                    "WHERE table_schema = 'public' AND table_name = 'research_web_enrichment_task' "
                    "AND column_name = 'tid'"
                )
            )
            thread_tid_nullable = await connection.scalar(
                text(
                    "SELECT is_nullable FROM information_schema.columns "
                    "WHERE table_schema = 'public' AND table_name = 'thread' AND column_name = 'tid'"
                )
            )
            assert task_tid_nullable == thread_tid_nullable == "NO"
            await connection.execute(text(f'CREATE SCHEMA "{schema}"'))

        schema_engine = create_async_engine(
            database_url,
            connect_args={
                "server_settings": {
                    "statement_timeout": "10000",
                    "lock_timeout": "5000",
                    "search_path": schema,
                }
            },
        )
        async with schema_engine.begin() as connection:
            identity = (
                await connection.execute(
                    text(
                        "SELECT current_database(), inet_server_port(), current_schema(), "
                        "current_setting('search_path')"
                    )
                )
            ).one()
            assert identity[:3] == (_CLONE_DB, _CLONE_PORT, schema)
            assert schema in identity[3]
            metadata = MetaData()
            ResearchRun.__table__.to_metadata(metadata, schema=schema)
            ResearchWebEnrichmentTask.__table__.to_metadata(metadata, schema=schema)
            ResearchWebEnrichmentAttempt.__table__.to_metadata(metadata, schema=schema)
            Table(
                "thread",
                metadata,
                Column("tid", Thread.__table__.c.tid.type, nullable=False),
                Column("create_time", Thread.__table__.c.create_time.type, nullable=False),
                PrimaryKeyConstraint("tid", "create_time"),
                schema=schema,
            )
            await connection.run_sync(metadata.create_all)

        sessions = async_sessionmaker(schema_engine, expire_on_commit=False)
        async with sessions.begin() as session:
            session.add_all(
                ResearchRun(
                    run_id=run_id,
                    mode="backfill",
                    scope_key=run_id,
                    forums_json=[7654321],
                    status="completed",
                )
                for run_id in run_ids
            )
            for run_id in run_ids:
                for name, status, attempts, max_attempts, lease_until, last_error_type, error in task_cases:
                    task_key = f"{run_id}:{name}"
                    session.add(
                        ResearchWebEnrichmentTask(
                            task_key=task_key,
                            run_id=run_id,
                            target_type="post",
                            target_id=7650000 + len(session.new),
                            tid=7654321,
                            pid=7650000 + len(session.new),
                            fid=7654321,
                            requested_fields_json=["author_nickname"],
                            field_statuses_json={},
                            target_observed_at=now,
                            scope_generation=0,
                            status=status,
                            attempts=attempts,
                            max_attempts=max_attempts,
                            last_error_type=last_error_type,
                            last_error=error,
                            next_retry_at=after if name == "below_max_retry_future" else None,
                            lease_token="old-token" if status == "running" else None,
                            lease_owner="old-worker" if status == "running" else None,
                            lease_until=lease_until,
                            leased_at=before if status == "running" else None,
                            lease_generation=attempts,
                            created_at=before,
                            updated_at=before,
                            completed_at=before if status == "completed" else None,
                        )
                    )

        scoped_keys = tuple(
            f"{run_id}:{name}" for run_id in run_ids for name in sorted(scoped_case_names)
        )
        exhaustion_sql = []

        def capture_exhaustion(_conn, _cursor, statement, parameters, _context, _executemany):
            lowered = " ".join(statement.lower().split())
            if lowered.startswith("select") and "research_web_enrichment_task" in lowered:
                exhaustion_sql.append((lowered, parameters))

        event.listen(schema_engine.sync_engine, "before_cursor_execute", capture_exhaustion)
        try:
            baseline_leases = await lease_web_enrichment_tasks(
                sessions,
                run_ids[0],
                "baseline-worker",
                now=now,
                task_keys=tuple(key for key in scoped_keys if key.startswith(f"{run_ids[0]}:")),
            )
            assert baseline_leases == []

            async with schema_engine.begin() as connection:
                await connection.execute(
                    text(
                        f'CREATE INDEX "{index_name}" ON "{schema}".research_web_enrichment_task '
                        "(run_id, lease_until) WHERE attempts >= max_attempts "
                        "AND status IN ('pending_web', 'failed_retryable', 'running')"
                    )
                )
                assert await connection.scalar(
                    text("SELECT to_regclass(:index_name)"),
                    {"index_name": f"{schema}.{index_name}"},
                ) is not None

            indexed_leases = await lease_web_enrichment_tasks(
                sessions,
                run_ids[1],
                "indexed-worker",
                now=now,
                task_keys=tuple(key for key in scoped_keys if key.startswith(f"{run_ids[1]}:")),
            )
            assert indexed_leases == []
        finally:
            event.remove(schema_engine.sync_engine, "before_cursor_execute", capture_exhaustion)

        exhaustion_sql = [
            (statement, parameters)
            for statement, parameters in exhaustion_sql
            if "max_attempts" in statement and ">=" in statement
        ]
        assert len(exhaustion_sql) == 2, [statement for statement, _ in exhaustion_sql]
        for run_id, (statement, parameters) in zip(run_ids, exhaustion_sql, strict=True):
            assert "status" in statement
            parameters_text = repr(parameters)
            assert run_id in parameters_text
            assert repr(now) in parameters_text
            assert f"{run_id}:max_pending_null" in parameters_text
            parameter_values = parameters.values() if isinstance(parameters, dict) else parameters
            assert all(
                status in parameter_values
                for status in ("pending_web", "failed_retryable", "running")
            )

        async with sessions() as session:
            snapshots = []
            for run_id in run_ids:
                rows = (
                    await session.scalars(
                        select(ResearchWebEnrichmentTask)
                        .where(ResearchWebEnrichmentTask.run_id == run_id)
                        .order_by(ResearchWebEnrichmentTask.task_key)
                    )
                ).all()
                snapshots.append(
                    {
                        row.task_key.removeprefix(f"{run_id}:"): (
                            row.status,
                            row.attempts,
                            row.last_error_type,
                            row.last_error,
                            row.lease_token,
                            row.lease_owner,
                            row.lease_until,
                            row.leased_at,
                            row.updated_at,
                            row.completed_at,
                        )
                        for row in rows
                    }
                )
            assert snapshots[0] == snapshots[1]
            assert (
                await session.scalar(select(func.count()).select_from(ResearchWebEnrichmentAttempt))
                == 0
            )

        baseline_state = snapshots[0]
        assert baseline_state["max_pending_null"][0:3] == (
            "failed_final",
            3,
            "retry_limit_reached",
        )
        assert baseline_state["max_retry_expired"][0:3] == (
            "failed_final",
            3,
            "preserve-me",
        )
        assert baseline_state["max_running_expired"][0] == "failed_final"
        assert baseline_state["max_running_future"][0] == "running"
        assert baseline_state["below_max_retry_future"][0:3] == (
            "failed_retryable",
            2,
            "below-max",
        )
        assert baseline_state["above_max_pending"][0] == "failed_final"
        assert baseline_state["other_status_at_max"][0] == "completed"
        assert baseline_state["unselected_expired"][0] == "pending_web"
        assert all(
            baseline_state[name][8] == now
            for name in scoped_case_names
            if name
            in {
                "max_pending_null",
                "max_retry_expired",
                "max_running_expired",
                "above_max_pending",
            }
        )
    finally:
        if schema_engine is not None:
            await schema_engine.dispose()
        async with admin_engine.begin() as connection:
            identity = (
                await connection.execute(text("SELECT current_database(), inet_server_port()"))
            ).one()
            assert identity == (_CLONE_DB, _CLONE_PORT)
            await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await admin_engine.dispose()
