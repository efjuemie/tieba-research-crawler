"""Small, isolated PostgreSQL differential test for the old-TID membership experiment."""

from __future__ import annotations

import os
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from sqlalchemy import Column, MetaData, PrimaryKeyConstraint, Table, event, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from tiebameow.models.orm import Thread

from src.core.models import ResearchRun
from src.research.models import ResearchWebEnrichmentAttempt, ResearchWebEnrichmentTask
from src.research.web_fallback.tasks import (
    lease_web_enrichment_tasks,
    lease_web_enrichment_tasks_experimental_set_membership,
)

_CLONE_DB = "tieba_p0_lease_test"
_CLONE_PORT = 55432


@pytest.mark.asyncio
async def test_pg_old_tid_membership_matches_full_six_tier_lease_transaction():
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
        pytest.fail("the PostgreSQL differential test only accepts the isolated P0 clone")

    schema = f"leasep0_test_{uuid4().hex[:12]}"
    connect_args = {
        "server_settings": {
            "statement_timeout": "10000",
            "lock_timeout": "5000",
        }
    }
    admin_engine = create_async_engine(database_url, connect_args=connect_args)
    schema_engine = None
    try:
        async with admin_engine.begin() as connection:
            database, port, _schema, _search_path = (
                await connection.execute(
                    text(
                        "SELECT current_database(), inet_server_port(), current_schema(), "
                        "current_setting('search_path')"
                    )
                )
            ).one()
            assert database == _CLONE_DB
            assert port == _CLONE_PORT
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
            assert task_tid_nullable == "NO"
            assert thread_tid_nullable == "NO"
            await connection.execute(text(f'CREATE SCHEMA "{schema}"'))

        schema_engine = create_async_engine(
            database_url,
            connect_args={
                **connect_args,
                "server_settings": {**connect_args["server_settings"], "search_path": schema},
            },
        )
        async with schema_engine.begin() as connection:
            database, port, current_schema, search_path = (
                await connection.execute(
                    text(
                        "SELECT current_database(), inet_server_port(), current_schema(), "
                        "current_setting('search_path')"
                    )
                )
            ).one()
            assert database == _CLONE_DB
            assert port == _CLONE_PORT
            assert current_schema == schema
            assert schema in search_path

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
        old = datetime(2020, 1, 1, tzinfo=UTC)
        recent = datetime(2024, 1, 1, tzinfo=UTC)
        observed = datetime(2026, 1, 1, tzinfo=UTC)
        now = datetime(2026, 2, 1, tzinfo=UTC)
        cutoff = datetime(2022, 1, 1, tzinfo=UTC)
        tiers = (
            ("recent_comment", "comment", 4101, 1002, ["author_nickname"]),
            ("recent_regular", "post", 2201, 1002, ["author_nickname"]),
            ("recent_ip_only", "post", 2202, 1002, ["ip_location_text"]),
            ("old_comment", "comment", 4102, 1001, ["author_nickname"]),
            ("old_regular", "post", 2101, 1001, ["author_nickname"]),
            ("old_ip_only", "post", 2102, 1001, ["ip_location_text"]),
        )
        run_ids = ("pg-p0-oracle", "pg-p0-experiment")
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
            await session.execute(
                text(
                    f'INSERT INTO "{schema}".thread (tid, create_time) VALUES '
                    "(1001, :old), (1001, :recent), (1002, :recent)"
                ),
                {"old": old, "recent": recent},
            )
            for run_id in run_ids:
                session.add_all(
                    ResearchWebEnrichmentTask(
                        task_key=f"{run_id}:{tier_name}",
                        run_id=run_id,
                        target_type=target_type,
                        target_id=target_id,
                        tid=tid,
                        pid=target_id if target_type == "post" else None,
                        cid=target_id if target_type == "comment" else None,
                        parent_post_pid=2101 if target_type == "comment" else None,
                        fid=7654321,
                        requested_fields_json=fields,
                        field_statuses_json={},
                        target_observed_at=observed,
                        scope_generation=0,
                        priority=1,
                        status="pending_web",
                        attempts=0,
                        max_attempts=3,
                        lease_generation=0,
                        created_at=observed,
                        updated_at=observed,
                    )
                    for tier_name, target_type, target_id, tid, fields in tiers
                )

        original_sql = []
        candidate_sql = []

        def capture(destination):
            def before_cursor_execute(_conn, _cursor, statement, _parameters, _context, _executemany):
                lowered = " ".join(statement.lower().split())
                if "research_web_enrichment_task" in lowered and "order by" in lowered:
                    destination.append(lowered)

            return before_cursor_execute

        original_listener = capture(original_sql)
        event.listen(schema_engine.sync_engine, "before_cursor_execute", original_listener)
        try:
            original = await lease_web_enrichment_tasks(
                sessions,
                run_ids[0],
                "oracle-worker",
                limit=6,
                now=now,
                priority_min_thread_create_time=cutoff,
                prioritize_comments=True,
            )
        finally:
            event.remove(schema_engine.sync_engine, "before_cursor_execute", original_listener)

        candidate_listener = capture(candidate_sql)
        event.listen(schema_engine.sync_engine, "before_cursor_execute", candidate_listener)
        try:
            experimental = await lease_web_enrichment_tasks_experimental_set_membership(
                sessions,
                run_ids[1],
                "experimental-worker",
                limit=6,
                now=now,
                priority_min_thread_create_time=cutoff,
                prioritize_comments=True,
            )
        finally:
            event.remove(schema_engine.sync_engine, "before_cursor_execute", candidate_listener)

        def lease_contract(leases):
            return [
                (lease.target_type, lease.target_id, lease.tid, lease.requested_fields)
                for lease in leases
            ]

        assert lease_contract(original) == lease_contract(experimental)
        assert len(original_sql) == len(candidate_sql) == 6
        assert all("exists (select" in statement for statement in original_sql)
        assert all(" in (select thread.tid" in statement for statement in candidate_sql)
        async with sessions() as session:
            for run_id, worker_id in zip(run_ids, ("oracle-worker", "experimental-worker"), strict=True):
                tasks = (
                    await session.scalars(
                        select(ResearchWebEnrichmentTask).where(
                            ResearchWebEnrichmentTask.run_id == run_id
                        )
                    )
                ).all()
                assert len(tasks) == 6
                assert all(task.status == "running" and task.attempts == 1 for task in tasks)
                assert all(task.lease_owner == worker_id for task in tasks)
                attempts = (
                    await session.scalars(
                        select(ResearchWebEnrichmentAttempt).where(
                            ResearchWebEnrichmentAttempt.task_key.in_(
                                [task.task_key for task in tasks]
                            )
                        )
                    )
                ).all()
                assert len(attempts) == 6
                assert all(attempt.status == "running" for attempt in attempts)
    finally:
        if schema_engine is not None:
            await schema_engine.dispose()
        async with admin_engine.begin() as connection:
            identity = (
                await connection.execute(
                    text("SELECT current_database(), inet_server_port()")
                )
            ).one()
            assert identity == (_CLONE_DB, _CLONE_PORT)
            await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await admin_engine.dispose()
