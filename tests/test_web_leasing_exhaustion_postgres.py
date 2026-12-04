"""Positive exhaustion-sweep coverage on a random schema in the isolated clone."""

from __future__ import annotations

import asyncio
import os
from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import Column, MetaData, PrimaryKeyConstraint, Table, event, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from tiebameow.models.orm import Thread

from src.core.models import ResearchRun
from src.research.models import ResearchWebEnrichmentAttempt, ResearchWebEnrichmentTask
from src.research.web_fallback.tasks import lease_web_enrichment_tasks

_CLONE_DB = "tieba_p0_lease_test"
_CLONE_PORT = 55432


@pytest.mark.asyncio
async def test_pg_exhaustion_sweep_matches_with_partial_index_and_respects_task_scope(
    monkeypatch,
):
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
    control_run_id = "p0-exhaust-force-generic"
    error_run_id = "p0-exhaust-control-error"
    cancel_run_id = "p0-exhaust-control-cancel"
    restore_error_run_id = "p0-exhaust-control-restore-error"
    seeded_run_ids = (
        *run_ids,
        control_run_id,
        error_run_id,
        cancel_run_id,
        restore_error_run_id,
    )
    task_cases = (
        ("max_pending_null", "pending_web", 3, 3, None, None, "old-pending"),
        ("reaches_max_pending", "pending_web", 2, 3, None, None, "reaches-max"),
        ("max_retry_expired", "failed_retryable", 3, 3, before, "preserve-me", "old-retry"),
        ("max_running_expired", "running", 3, 3, before, None, "old-running"),
        ("max_running_future", "running", 3, 3, after, "future-running", "old-future"),
        ("below_max_retry_future", "failed_retryable", 2, 3, None, "below-max", "old-below"),
        ("above_max_pending", "pending_web", 4, 3, None, "above-max", "old-above"),
        ("other_status_at_max", "completed", 3, 3, None, "completed", "old-completed"),
        ("unselected_expired", "pending_web", 3, 3, None, "unselected", "old-unselected"),
    )
    scoped_case_names = {case[0] for case in task_cases} - {
        "unselected_expired",
        "reaches_max_pending",
    }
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
                for run_id in seeded_run_ids
            )
            for run_id in seeded_run_ids:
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
        plan_control_sql = []

        def capture_exhaustion(_conn, _cursor, statement, parameters, _context, _executemany):
            lowered = " ".join(statement.lower().split())
            if lowered.startswith("select") and "research_web_enrichment_task" in lowered:
                exhaustion_sql.append((lowered, parameters))
            if "plan_cache_mode" in lowered or "set_config" in lowered:
                plan_control_sql.append(lowered)

        def capture_plan_control(_conn, _cursor, statement, _parameters, _context, _executemany):
            lowered = " ".join(statement.lower().split())
            if "plan_cache_mode" in lowered or "set_config" in lowered:
                plan_control_sql.append(lowered)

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
            assert plan_control_sql == []

            control_engine = create_async_engine(
                database_url,
                pool_size=1,
                max_overflow=0,
                connect_args={
                    "server_settings": {
                        "statement_timeout": "10000",
                        "lock_timeout": "5000",
                        "search_path": schema,
                    }
                },
            )
            event.listen(control_engine.sync_engine, "before_cursor_execute", capture_plan_control)
            try:
                async with control_engine.connect() as connection:
                    outer = await connection.begin()
                    await connection.execute(
                        text("SET LOCAL plan_cache_mode = force_generic_plan")
                    )
                    before_pid, before_mode = (
                        await connection.execute(
                            text("SELECT pg_backend_pid(), current_setting('plan_cache_mode')")
                        )
                    ).one()
                    assert before_mode == "force_generic_plan"
                    control_sessions = async_sessionmaker(
                        bind=connection,
                        expire_on_commit=False,
                        join_transaction_mode="create_savepoint",
                    )
                    control_start = len(plan_control_sql)
                    control_leases = await lease_web_enrichment_tasks(
                        control_sessions,
                        control_run_id,
                        "force-generic-worker",
                        now=now,
                        task_keys=tuple(
                            f"{control_run_id}:{name}"
                            for name in sorted(scoped_case_names | {"reaches_max_pending"})
                        ),
                        force_exhaustion_custom_plan=True,
                    )
                    assert len(control_leases) == 1
                    assert control_leases[0].task_key == f"{control_run_id}:reaches_max_pending"
                    assert control_leases[0].lease_generation == 3
                    control_delta = plan_control_sql[control_start:]
                    assert len(control_delta) == 3, control_delta
                    assert "current_setting('plan_cache_mode')" in control_delta[0]
                    assert control_delta[1].startswith("set local plan_cache_mode")
                    assert "set_config('plan_cache_mode'" in control_delta[2]
                    after_pid, after_mode = (
                        await connection.execute(
                            text("SELECT pg_backend_pid(), current_setting('plan_cache_mode')")
                        )
                    ).one()
                    assert (after_pid, after_mode) == (before_pid, before_mode)
                    reached_max = (
                        await connection.execute(
                            text(
                                "SELECT status, attempts, lease_generation, lease_until, lease_token "
                                "FROM research_web_enrichment_task WHERE task_key = :task_key"
                            ),
                            {"task_key": f"{control_run_id}:reaches_max_pending"},
                        )
                    ).one()
                    assert reached_max[0:3] == ("running", 3, 3)
                    assert reached_max[3] > now
                    assert reached_max[4] == control_leases[0].lease_token
                    assert await connection.scalar(
                        text(
                            "SELECT status FROM research_web_enrichment_attempt "
                            "WHERE task_key = :task_key AND lease_generation = 3"
                        ),
                        {"task_key": f"{control_run_id}:reaches_max_pending"},
                    ) == "running"
                    await outer.commit()
                    pooled_pid, pooled_mode = (
                        await connection.execute(
                            text("SELECT pg_backend_pid(), current_setting('plan_cache_mode')")
                        )
                    ).one()
                    assert pooled_pid == before_pid
                    assert pooled_mode == "auto"
                    await connection.rollback()

                async with control_engine.connect() as pooled:
                    pooled_pid, pooled_mode = (
                        await pooled.execute(
                            text("SELECT pg_backend_pid(), current_setting('plan_cache_mode')")
                        )
                    ).one()
                    assert (pooled_pid, pooled_mode) == (before_pid, "auto")
                    await pooled.rollback()

                def is_exhaustion_statement(statement):
                    lowered = " ".join(str(statement).lower().split())
                    return (
                        "research_web_enrichment_task" in lowered
                        and "max_attempts" in lowered
                        and ">=" in lowered
                    )

                original_scalars = AsyncSession.scalars
                original_execute = AsyncSession.execute

                async def assert_failed_path(run_id, failure_kind):
                    async with control_engine.connect() as connection:
                        outer = await connection.begin()
                        await connection.execute(
                            text("SET LOCAL plan_cache_mode = force_generic_plan")
                        )
                        before_pid, before_mode = (
                            await connection.execute(
                                text("SELECT pg_backend_pid(), current_setting('plan_cache_mode')")
                            )
                        ).one()
                        assert before_mode == "force_generic_plan"
                        failure_sessions = async_sessionmaker(
                            bind=connection,
                            expire_on_commit=False,
                            join_transaction_mode="create_savepoint",
                        )
                        control_start = len(plan_control_sql)

                        if failure_kind == "sql_error":
                            async def fail_exhaustion(self, statement, *args, **kwargs):
                                if is_exhaustion_statement(statement):
                                    await self.execute(text("SELECT 1 / 0"))
                                return await original_scalars(self, statement, *args, **kwargs)

                            with monkeypatch.context() as patch:
                                patch.setattr(AsyncSession, "scalars", fail_exhaustion)
                                with pytest.raises(DBAPIError):
                                    await lease_web_enrichment_tasks(
                                        failure_sessions,
                                        run_id,
                                        f"{failure_kind}-worker",
                                        now=now,
                                        task_keys=tuple(
                                            f"{run_id}:{name}"
                                            for name in sorted(
                                                scoped_case_names | {"reaches_max_pending"}
                                            )
                                        ),
                                        force_exhaustion_custom_plan=True,
                                    )
                        elif failure_kind == "cancel":
                            entered = asyncio.Event()

                            async def cancel_at_exhaustion(self, statement, *args, **kwargs):
                                if is_exhaustion_statement(statement):
                                    entered.set()
                                    await asyncio.Future()
                                return await original_scalars(self, statement, *args, **kwargs)

                            with monkeypatch.context() as patch:
                                patch.setattr(AsyncSession, "scalars", cancel_at_exhaustion)
                                task = asyncio.create_task(
                                    lease_web_enrichment_tasks(
                                        failure_sessions,
                                        run_id,
                                        f"{failure_kind}-worker",
                                        now=now,
                                        task_keys=tuple(
                                            f"{run_id}:{name}"
                                            for name in sorted(
                                                scoped_case_names | {"reaches_max_pending"}
                                            )
                                        ),
                                        force_exhaustion_custom_plan=True,
                                    )
                                )
                                await asyncio.wait_for(entered.wait(), timeout=5)
                                task.cancel()
                                with pytest.raises(asyncio.CancelledError):
                                    await task
                        else:
                            async def fail_restore(self, statement, *args, **kwargs):
                                if "set_config('plan_cache_mode'" in str(statement).lower():
                                    raise RuntimeError("injected plan mode restore failure")
                                return await original_execute(self, statement, *args, **kwargs)

                            with monkeypatch.context() as patch:
                                patch.setattr(AsyncSession, "execute", fail_restore)
                                with pytest.raises(
                                    RuntimeError, match="injected plan mode restore failure"
                                ):
                                    await lease_web_enrichment_tasks(
                                        failure_sessions,
                                        run_id,
                                        f"{failure_kind}-worker",
                                        now=now,
                                        task_keys=tuple(
                                            f"{run_id}:{name}"
                                            for name in sorted(
                                                scoped_case_names | {"reaches_max_pending"}
                                            )
                                        ),
                                        force_exhaustion_custom_plan=True,
                                    )

                        control_delta = plan_control_sql[control_start:]
                        assert len(control_delta) == 2, control_delta
                        assert "current_setting('plan_cache_mode')" in control_delta[0]
                        assert control_delta[1].startswith("set local plan_cache_mode")
                        assert all("set_config" not in statement for statement in control_delta)
                        after_pid, after_mode = (
                            await connection.execute(
                                text("SELECT pg_backend_pid(), current_setting('plan_cache_mode')")
                            )
                        ).one()
                        assert (after_pid, after_mode) == (before_pid, before_mode)
                        await outer.rollback()
                        rollback_pid, rollback_mode = (
                            await connection.execute(
                                text("SELECT pg_backend_pid(), current_setting('plan_cache_mode')")
                            )
                        ).one()
                        assert (rollback_pid, rollback_mode) == (before_pid, "auto")
                        await connection.rollback()

                    async with control_engine.connect() as pooled:
                        pooled_pid, pooled_mode = (
                            await pooled.execute(
                                text("SELECT pg_backend_pid(), current_setting('plan_cache_mode')")
                            )
                        ).one()
                        assert (pooled_pid, pooled_mode) == (before_pid, "auto")
                        await pooled.rollback()

                await assert_failed_path(error_run_id, "sql_error")
                await assert_failed_path(cancel_run_id, "cancel")
                await assert_failed_path(restore_error_run_id, "restore_error")

                async with sessions() as session:
                    for run_id in (error_run_id, cancel_run_id, restore_error_run_id):
                        unchanged = await session.get(
                            ResearchWebEnrichmentTask, f"{run_id}:max_pending_null"
                        )
                        assert unchanged is not None
                        assert (
                            unchanged.status,
                            unchanged.attempts,
                            unchanged.last_error_type,
                            unchanged.updated_at,
                            unchanged.completed_at,
                        ) == ("pending_web", 3, None, before, None)
                        assert await session.scalar(
                            select(func.count())
                            .select_from(ResearchWebEnrichmentAttempt)
                            .where(ResearchWebEnrichmentAttempt.task_key == unchanged.task_key)
                        ) == 0
                        unleased = await session.get(
                            ResearchWebEnrichmentTask, f"{run_id}:reaches_max_pending"
                        )
                        assert unleased is not None
                        assert (
                            unleased.status,
                            unleased.attempts,
                            unleased.lease_generation,
                            unleased.lease_token,
                            unleased.updated_at,
                        ) == ("pending_web", 2, 2, None, before)
                        assert await session.scalar(
                            select(func.count())
                            .select_from(ResearchWebEnrichmentAttempt)
                            .where(
                                ResearchWebEnrichmentAttempt.task_key == unleased.task_key,
                                ResearchWebEnrichmentAttempt.lease_generation == 3,
                            )
                        ) == 0
            finally:
                event.remove(
                    control_engine.sync_engine, "before_cursor_execute", capture_plan_control
                )
                await control_engine.dispose()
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
                    await session.scalar(
                        select(func.count())
                        .select_from(ResearchWebEnrichmentAttempt)
                        .where(
                            ResearchWebEnrichmentAttempt.task_key.in_(
                                f"{run_id}:{case[0]}"
                                for run_id in run_ids
                                for case in task_cases
                            )
                        )
                    )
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


@pytest.mark.asyncio
async def test_pg_ip_only_guards_preserve_predicate_and_six_tier_order():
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
        pytest.fail("the PostgreSQL IP-only test only accepts the isolated P0 clone")

    schema = f"leasep0_ip_{uuid4().hex[:12]}"
    now = datetime(2026, 12, 4, 2, 0, tzinfo=UTC)
    cutoff = datetime(2021, 1, 1, tzinfo=timezone(timedelta(hours=8)))
    recent = datetime(2024, 1, 1)
    old = datetime(2000, 1, 1)
    admin_engine = create_async_engine(
        database_url,
        connect_args={"server_settings": {"statement_timeout": "10000", "lock_timeout": "5000"}},
    )
    schema_engine = None
    try:
        async with admin_engine.begin() as connection:
            identity = (
                await connection.execute(
                    text(
                        "SELECT current_database(), inet_server_port(), inet_server_addr()::text, "
                        "current_setting('data_directory')"
                    )
                )
            ).one()
            assert identity[:2] == (_CLONE_DB, _CLONE_PORT)
            assert identity[2].split("/")[0] == "127.0.0.1"
            expected_data = os.environ["TIEBA_P0_LEASE_TEST_PGDATA"].replace("\\", "/").rstrip("/").casefold()
            assert identity[3].replace("\\", "/").rstrip("/").casefold() == expected_data
            await connection.execute(text(f'CREATE SCHEMA "{schema}"'))

        schema_engine = create_async_engine(
            database_url,
            connect_args={
                "server_settings": {
                    "statement_timeout": "10000",
                    "lock_timeout": "5000",
                    "search_path": schema,
                    "TimeZone": "Asia/Shanghai",
                }
            },
        )
        async with schema_engine.begin() as connection:
            assert (
                await connection.execute(
                    text("SELECT current_database(), inet_server_port(), current_schema()")
                )
            ).one() == (_CLONE_DB, _CLONE_PORT, schema)
            metadata = MetaData()
            ResearchRun.__table__.to_metadata(metadata, schema=schema)
            ResearchWebEnrichmentTask.__table__.to_metadata(metadata, schema=schema)
            ResearchWebEnrichmentAttempt.__table__.to_metadata(metadata, schema=schema)
            thread_table = Table(
                "thread",
                metadata,
                Column("tid", Thread.__table__.c.tid.type, nullable=False),
                Column("create_time", Thread.__table__.c.create_time.type, nullable=False),
                PrimaryKeyConstraint("tid", "create_time"),
                schema=schema,
            )
            await connection.run_sync(metadata.create_all)

            predicate_rows = (
                await connection.execute(
                    text(
                        "WITH cases(label, status, target_type, attempts, max_attempts, "
                        "requested_fields_json) AS (VALUES "
                        "('exact', 'pending_web', 'post', 0, 3, '[\"ip_location_text\"]'::jsonb), "
                        "('spaced', 'running', 'thread', 1, 3, ' [ \"ip_location_text\" ] '::jsonb), "
                        "('array_a', 'pending_web', 'post', 0, 3, "
                        "'[\"author_nickname\", \"ip_location_text\"]'::jsonb), "
                        "('array_b', 'failed_retryable', 'post', 0, 3, "
                        "'[\"ip_location_text\", \"author_nickname\"]'::jsonb), "
                        "('empty', 'pending_web', 'post', 0, 3, '[]'::jsonb), "
                        "('json_null', 'pending_web', 'post', 0, 3, 'null'::jsonb), "
                        "('sql_null', 'running', 'post', 0, 3, NULL::jsonb), "
                        "('comment', 'pending_web', 'comment', 0, 3, '[\"ip_location_text\"]'::jsonb)"
                        ") SELECT label, "
                        "attempts < max_attempts AND status IN "
                        "('pending_web', 'failed_retryable', 'running') AND "
                        "target_type IN ('thread', 'post') AND "
                        "replace(CAST(requested_fields_json AS varchar), ' ', '') = "
                        "'[\"ip_location_text\"]' AS original, "
                        "attempts < max_attempts AND status IN "
                        "('pending_web', 'failed_retryable', 'running') AND "
                        "target_type IN ('thread', 'post') AND "
                        "replace(CAST(requested_fields_json AS varchar), ' ', '') = "
                        "'[\"ip_location_text\"]' AND "
                        "status IN ('pending_web', 'failed_retryable', 'running') AND "
                        "target_type IN ('thread', 'post') AND "
                        "replace(CAST(requested_fields_json AS varchar), ' ', '') = "
                        "'[\"ip_location_text\"]' AS guarded "
                        "FROM cases ORDER BY label"
                    )
                )
            ).all()
            predicate_values = {row[0]: (row[1], row[2]) for row in predicate_rows}
            assert all(original == guarded for original, guarded in predicate_values.values())
            assert predicate_values["exact"] == (True, True)
            assert predicate_values["spaced"] == (True, True)
            assert predicate_values["array_a"] == (False, False)
            assert predicate_values["array_b"] == (False, False)
            assert predicate_values["empty"] == (False, False)
            assert predicate_values["json_null"] == (False, False)
            assert predicate_values["sql_null"] == (None, None)
            assert predicate_values["comment"] == (False, False)

        run_id = str(uuid4())
        rows = [
            ("recent-comment", "comment", 801, ["author_nickname"], 0, 0),
            ("recent-regular", "post", 802, ["author_nickname"], 0, 0),
            ("recent-ip-priority-2", "post", 803, ["ip_location_text"], 0, 2),
            ("recent-ip-priority-1", "post", 803, ["ip_location_text"], 0, 1),
            ("recent-ip-attempt-1", "post", 804, ["ip_location_text"], 1, 99),
            ("old-comment", "comment", 811, ["author_nickname"], 0, 0),
            ("old-regular", "post", 812, ["author_nickname"], 0, 0),
            ("old-ip-multiversion", "post", 813, ["ip_location_text"], 0, 0),
        ]
        seed_session = async_sessionmaker(schema_engine, expire_on_commit=False)
        async with seed_session.begin() as seed:
            seed.add(
                ResearchRun(
                    run_id=run_id,
                    mode="backfill",
                    scope_key=run_id,
                    forums_json=[7654321],
                    status="completed",
                )
            )
            for index, (name, target_type, tid, fields, attempts, priority) in enumerate(rows):
                target_id = 9000 + index
                seed.add(
                    ResearchWebEnrichmentTask(
                        task_key=f"{run_id}:{name}",
                        run_id=run_id,
                        target_type=target_type,
                        target_id=target_id,
                        tid=tid,
                        pid=target_id if target_type == "post" else None,
                        cid=target_id if target_type == "comment" else None,
                        parent_post_pid=8000 + index,
                        fid=7654321,
                        requested_fields_json=fields,
                        field_statuses_json={},
                        target_observed_at=now,
                        scope_generation=0,
                        priority=priority,
                        status="pending_web",
                        attempts=attempts,
                        max_attempts=3,
                        lease_generation=attempts,
                        created_at=now - timedelta(days=1),
                        updated_at=now - timedelta(days=1),
                    )
                )
            await seed.flush()
            seed_connection = await seed.connection()
            await seed_connection.execute(
                thread_table.insert(),
                [
                    {"tid": 801, "create_time": recent},
                    {"tid": 802, "create_time": recent},
                    {"tid": 803, "create_time": recent},
                    {"tid": 811, "create_time": old},
                    {"tid": 812, "create_time": old},
                    {"tid": 813, "create_time": old},
                    {"tid": 813, "create_time": recent},
                ],
            )

        candidate_queries: list[str] = []

        def capture_candidate(_conn, _cursor, statement, _parameters, _context, _executemany):
            lowered = " ".join(statement.lower().split())
            if (
                lowered.startswith("select")
                and "research_web_enrichment_task" in lowered
                and " limit " in lowered
            ):
                candidate_queries.append(lowered)

        event.listen(schema_engine.sync_engine, "before_cursor_execute", capture_candidate)
        try:
            leases = await lease_web_enrichment_tasks(
                async_sessionmaker(schema_engine, expire_on_commit=False),
                run_id,
                "b1-contract-worker",
                limit=8,
                now=now,
                priority_min_thread_create_time=cutoff,
                prioritize_comments=True,
                newest_first=False,
                use_ip_only_index_guard=True,
            )
        finally:
            event.remove(schema_engine.sync_engine, "before_cursor_execute", capture_candidate)

        assert [lease.task_key.rsplit(":", 1)[1] for lease in leases] == [
            "recent-comment",
            "recent-regular",
            "recent-ip-priority-2",
            "recent-ip-priority-1",
            "recent-ip-attempt-1",
            "old-comment",
            "old-regular",
            "old-ip-multiversion",
        ]
        assert len(candidate_queries) == 6
        assert all("'pending_web'" not in query for query in candidate_queries[:2])
        assert all(
            "'pending_web'" in query
            and "'failed_retryable'" in query
            and "'running'" in query
            and "'[\"ip_location_text\"]'" in query
            for query in (candidate_queries[2], candidate_queries[5])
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
