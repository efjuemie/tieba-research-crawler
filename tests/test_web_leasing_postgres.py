from __future__ import annotations

import asyncio
import hashlib
import os
import random
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import String, and_, cast, event, exists, func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session as SyncSession
from tiebameow.models.orm import Base
from tiebameow.models.orm import Thread as BaseThread
from tiebameow.utils.time_utils import SHANGHAI_TZ

from scripts import web_leasing_experiment as lease_experiment_mod
from scripts.web_leasing_experiment import (
    lease_web_enrichment_tasks_experimental,
    priority_key_statement,
)
from src.core.models import ResearchRun, ResearchTaskScope
from src.research.models import (
    ResearchFieldObservation,
    ResearchPost,
    ResearchThread,
    ResearchWebEnrichmentAttempt,
    ResearchWebEnrichmentFailure,
    ResearchWebEnrichmentTask,
)
from src.research.web_fallback.reconcile import complete_web_enrichment_task
from src.research.web_fallback.tasks import (
    cancel_web_enrichment_task,
    enqueue_web_enrichment_tasks,
    lease_web_enrichment_tasks,
    resume_web_enrichment_tasks,
)

RUN_ID = "web-lease-pg-test-run"
NOW = datetime(2026, 12, 2, 15, 3, tzinfo=UTC)
YEAR_CUTOFF = datetime(2021, 1, 1, tzinfo=SHANGHAI_TZ)


@pytest_asyncio.fixture
async def postgres_lease_db():
    raw_url = os.environ.get("TIEBA_LEASE_TEST_DATABASE_URL")
    if not raw_url:
        pytest.skip("TIEBA_LEASE_TEST_DATABASE_URL is not set")
    url = make_url(raw_url)
    if url.drivername != "postgresql+asyncpg":
        pytest.fail("TIEBA_LEASE_TEST_DATABASE_URL must use postgresql+asyncpg")
    if not url.database or not url.database.endswith("_lease_test"):
        pytest.fail("TIEBA_LEASE_TEST_DATABASE_URL database name must end in _lease_test")

    schema = f"lease_test_{uuid4().hex}"
    admin_engine = create_async_engine(raw_url)
    async with admin_engine.connect() as connection:
        identity = (
            await connection.execute(
                text("SELECT current_database(), current_setting('server_version')")
            )
        ).one()
        if identity[0] != url.database:
            pytest.fail("Connected database does not match the isolated lease test URL")
        await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
        await connection.commit()
    await admin_engine.dispose()

    engine = create_async_engine(
        raw_url,
        connect_args={"server_settings": {"search_path": schema}},
    )
    try:
        async with engine.begin() as connection:
            identity = (
                await connection.execute(
                    text("SELECT current_database(), current_schema(), current_setting('server_version')")
                )
            ).one()
            if identity[0] != url.database or identity[1] != schema:
                pytest.fail("Test connection is not scoped to its isolated database schema")
            await connection.run_sync(Base.metadata.create_all)
        yield SimpleNamespace(
            engine=engine,
            sessions=async_sessionmaker(engine, expire_on_commit=False),
            schema=schema,
            database=url.database,
            version=identity[2],
        )
    finally:
        await engine.dispose()
        admin_engine = create_async_engine(raw_url)
        async with admin_engine.connect() as connection:
            database = await connection.scalar(text("SELECT current_database()"))
            if database != url.database:
                pytest.fail("Refusing schema cleanup outside the isolated lease test database")
            await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await connection.commit()
        await admin_engine.dispose()


def _task(
    *,
    run_id: str,
    target_type: str,
    target_id: int,
    tid: int,
    fields: list[str] | None = None,
    attempts: int = 0,
    max_attempts: int = 3,
    status: str = "pending_web",
    priority: int = 0,
    next_retry_at: datetime | None = None,
    lease_until: datetime | None = None,
    lease_generation: int = 0,
) -> ResearchWebEnrichmentTask:
    requested = ["ip_location_text"] if fields is None else fields
    key = hashlib.sha256(f"{run_id}:{target_type}:{target_id}:{requested}".encode()).hexdigest()
    return ResearchWebEnrichmentTask(
        task_key=key,
        run_id=run_id,
        target_type=target_type,
        target_id=target_id,
        tid=tid,
        pid=target_id if target_type == "post" else None,
        cid=target_id if target_type == "comment" else None,
        parent_post_pid=target_id + 10_000 if target_type == "comment" else None,
        fid=7654321,
        requested_fields_json=requested,
        field_statuses_json={},
        target_observed_at=NOW,
        scope_generation=0,
        priority=priority,
        status=status,
        attempts=attempts,
        max_attempts=max_attempts,
        next_retry_at=next_retry_at,
        lease_token=f"old-{target_id}" if status == "running" else None,
        lease_owner="old-worker" if status == "running" else None,
        lease_until=lease_until,
        leased_at=NOW if status == "running" else None,
        lease_generation=lease_generation,
        created_at=NOW,
        updated_at=NOW,
    )


def _base_thread(tid: int, create_time: datetime) -> BaseThread:
    return BaseThread(
        tid=tid,
        fid=7654321,
        title=f"synthetic-{tid}",
        text="synthetic body",
        author_id=900,
        author_level=1,
        create_time=create_time,
        last_time=create_time,
        reply_num=1,
    )


async def _add_run_and_rows(db, run_id: str, *, tasks=(), threads=(), attempts=()):
    async with db.sessions() as session, session.begin():
        session.add(
            ResearchRun(
                run_id=run_id,
                mode="backfill",
                scope_key="lease-test",
                forums_json=[7654321],
                status="completed",
            )
        )
        session.add_all(list(threads))
        session.add_all(list(tasks))
        session.add_all(list(attempts))


def _eligible(run_id: str, now: datetime):
    task = ResearchWebEnrichmentTask
    return and_(
        task.run_id == run_id,
        task.attempts < task.max_attempts,
        (task.status == "pending_web")
        | (
            (task.status == "failed_retryable")
            & (task.next_retry_at.is_(None) | (task.next_retry_at <= now))
        )
        | ((task.status == "running") & (task.lease_until <= now)),
    )


def _benchmark_sessions(engine, *, bind=None):
    return async_sessionmaker(
        bind or engine,
        expire_on_commit=False,
        join_transaction_mode="create_savepoint" if bind is not None else "conditional_savepoint",
    )


async def _lease_with_strategy(sessionmaker_, run_id: str, worker_id: str, *, strategy=None, **kwargs):
    if strategy is None:
        return await lease_web_enrichment_tasks(sessionmaker_, run_id, worker_id, **kwargs)
    return await lease_web_enrichment_tasks_experimental(
        sessionmaker_, run_id, worker_id, strategy=strategy, **kwargs
    )


async def _leased_sequence(db, run_id: str, *, strategy: str | None, limit: int, count: int):
    async with db.engine.connect() as connection:
        outer = await connection.begin()
        try:
            sessions = _benchmark_sessions(db.engine, bind=connection)
            leases = []
            for _ in range(count if limit == 1 else 1):
                batch = await _lease_with_strategy(
                    sessions,
                    run_id,
                    f"worker-{strategy or 'tiered'}",
                    strategy=strategy,
                    limit=limit,
                    now=NOW,
                    priority_min_thread_create_time=YEAR_CUTOFF,
                    prioritize_comments=True,
                    newest_first=False,
                )
                leases.extend(batch)
                if not batch:
                    break
            return leases
        finally:
            await outer.rollback()


@pytest.mark.asyncio
async def test_postgres_clone_priority_keys_match_tiered_full_and_single_order(postgres_lease_db):
    db = postgres_lease_db
    run_id = RUN_ID
    old = datetime(2020, 12, 31, 12, tzinfo=SHANGHAI_TZ)
    cutoff = YEAR_CUTOFF
    recent = datetime(2022, 6, 1, 12, tzinfo=SHANGHAI_TZ)
    comment_parent_high_id = _task(run_id=run_id, target_type="comment", target_id=204, tid=102)
    comment_parent_high_id.parent_post_pid = 2_000
    comment_parent_low_id = _task(run_id=run_id, target_type="comment", target_id=205, tid=102)
    comment_parent_low_id.parent_post_pid = 1_000
    same_post_target = [
        _task(run_id=run_id, target_type="post", target_id=310, tid=102, fields=["global_growth_level"]),
        _task(run_id=run_id, target_type="post", target_id=310, tid=102, fields=["author_nickname"]),
        _task(run_id=run_id, target_type="post", target_id=310, tid=102, fields=[]),
    ]
    same_post_target[0].created_at = NOW + timedelta(seconds=1)
    tasks = [
        _task(run_id=run_id, target_type="comment", target_id=201, tid=102),
        _task(
            run_id=run_id,
            target_type="comment",
            target_id=202,
            tid=103,
            attempts=1,
            status="failed_retryable",
            lease_generation=1,
        ),
        comment_parent_high_id,
        comment_parent_low_id,
        _task(
            run_id=run_id,
            target_type="post",
            target_id=301,
            tid=102,
            fields=["global_growth_level"],
            attempts=1,
            max_attempts=3,
            status="failed_retryable",
            priority=2,
            lease_generation=1,
        ),
        _task(run_id=run_id, target_type="post", target_id=302, tid=103, fields=["global_growth_level"]),
        _task(run_id=run_id, target_type="thread", target_id=103, tid=103, fields=["global_growth_level"]),
        _task(
            run_id=run_id,
            target_type="post",
            target_id=311,
            tid=102,
            fields=["global_growth_level"],
            attempts=1,
            status="failed_retryable",
            priority=3,
            lease_generation=1,
        ),
        *same_post_target,
        _task(run_id=run_id, target_type="post", target_id=401, tid=102),
        _task(run_id=run_id, target_type="thread", target_id=402, tid=103),
        _task(run_id=run_id, target_type="comment", target_id=203, tid=101),
        _task(run_id=run_id, target_type="comment", target_id=206, tid=105),
        _task(run_id=run_id, target_type="post", target_id=303, tid=104, fields=["global_growth_level"]),
        _task(run_id=run_id, target_type="post", target_id=403, tid=104),
    ]
    threads = [
        _base_thread(101, old),
        _base_thread(101, recent),
        _base_thread(102, cutoff),
        _base_thread(104, old),
        _base_thread(105, recent),
    ]
    historical_attempts = [
        ResearchWebEnrichmentAttempt(
            task_key=task.task_key,
            lease_generation=task.lease_generation,
            started_at=NOW - timedelta(seconds=2),
            finished_at=NOW - timedelta(seconds=1),
            status="failed_retryable",
            error_type="timeout",
            reason_code="timeout",
        )
        for task in tasks
        if task.attempts
    ]
    initial_states = {task.task_key: (task.status, task.attempts, task.lease_generation) for task in tasks}
    await _add_run_and_rows(
        db,
        run_id,
        tasks=tasks,
        threads=threads,
        attempts=historical_attempts,
    )

    expected = [
        ("comment", 102, 205),
        ("comment", 102, 204),
        ("comment", 102, 201),
        ("comment", 105, 206),
        ("comment", 103, 202),
        ("post", 102, 310),
        ("post", 102, 310),
        ("post", 102, 310),
        ("post", 103, 302),
        ("thread", 103, 103),
        ("post", 102, 311),
        ("post", 102, 301),
        ("post", 102, 401),
        ("thread", 103, 402),
        ("comment", 101, 203),
        ("post", 104, 303),
        ("post", 104, 403),
    ]
    for strategy in (None, "correlated-exists"):
        full = await _leased_sequence(db, run_id, strategy=strategy, limit=len(expected), count=0)
        single = await _leased_sequence(db, run_id, strategy=strategy, limit=1, count=len(expected))
        full_keys = [(lease.target_type, lease.tid, lease.target_id) for lease in full]
        single_keys = [(lease.target_type, lease.tid, lease.target_id) for lease in single]
        assert full_keys == single_keys == expected
        assert [lease.task_key for lease in full] == [lease.task_key for lease in single]
        expected_tie_order = sorted(same_post_target, key=lambda task: (task.created_at, task.task_key))
        assert [lease.task_key for lease in full if lease.target_id == 310] == [
            task.task_key for task in expected_tie_order
        ]
        assert all(lease.lease_token for lease in full + single)
        assert len({lease.lease_token for lease in full}) == len(full)

    async with db.sessions() as session:
        rows = list(
            (
                await session.scalars(
                    select(ResearchWebEnrichmentTask).where(
                        ResearchWebEnrichmentTask.run_id == run_id
                    )
                )
            ).all()
        )
        attempts = list(
            (
                await session.scalars(
                    select(ResearchWebEnrichmentAttempt).where(
                        ResearchWebEnrichmentAttempt.task_key.in_(
                            [task.task_key for task in rows]
                        )
                    )
                )
            ).all()
        )
    assert {
        task.task_key: (task.status, task.attempts, task.lease_generation)
        for task in rows
    } == initial_states
    assert {(attempt.task_key, attempt.lease_generation, attempt.status) for attempt in attempts} == {
        (attempt.task_key, attempt.lease_generation, attempt.status) for attempt in historical_attempts
    }


@pytest.mark.asyncio
async def test_postgres_fixed_seed_random_queue_matches_legacy_key_and_state_oracle(postgres_lease_db):
    db = postgres_lease_db
    run_id = "web-lease-random-run"
    rng = random.Random(20261203)
    task_rows = []
    for index in range(72):
        target_type = rng.choice(("comment", "post", "thread"))
        fields = (
            ["ip_location_text"]
            if target_type == "comment" or rng.randrange(2)
            else ["global_growth_level"]
        )
        status = rng.choice(
            (
                "pending_web",
                "pending_web",
                "failed_retryable",
                "failed_retryable",
                "running",
                "running",
                "cancelled",
            )
        )
        attempts = rng.randrange(4)
        retry_at = (
            NOW + timedelta(seconds=rng.choice((-1, 0, 1)))
            if status == "failed_retryable"
            else None
        )
        lease_until = (
            NOW + timedelta(seconds=rng.choice((-1, 0, 1)))
            if status == "running"
            else None
        )
        task = _task(
            run_id=run_id,
            target_type=target_type,
            target_id=20_000 + index,
            tid=10_000 + index % 24,
            fields=fields,
            attempts=attempts,
            max_attempts=3,
            status=status,
            priority=rng.randint(-2, 4),
            next_retry_at=retry_at,
            lease_until=lease_until,
            lease_generation=attempts,
        )
        task.created_at = NOW + timedelta(microseconds=rng.randint(-500, 500))
        task_rows.append(task)

    old = YEAR_CUTOFF - timedelta(microseconds=1)
    recent = YEAR_CUTOFF + timedelta(microseconds=1)
    thread_rows = []
    for tid in range(10_000, 10_024):
        mode = rng.randrange(5)
        if mode == 0:
            continue
        if mode == 1:
            thread_rows.append(_base_thread(tid, old))
        elif mode == 2:
            thread_rows.append(_base_thread(tid, YEAR_CUTOFF))
        elif mode == 3:
            thread_rows.append(_base_thread(tid, recent))
        else:
            thread_rows.extend((_base_thread(tid, old), _base_thread(tid, recent)))

    await _add_run_and_rows(db, run_id, tasks=task_rows, threads=thread_rows)
    initial_state = {
        task.task_key: (task.status, task.attempts, task.lease_generation, task.lease_token)
        for task in task_rows
    }
    leases_by_strategy = {}
    for strategy in (None, "correlated-exists"):
        batch = await _leased_sequence(
            db,
            run_id,
            strategy=strategy,
            limit=len(task_rows),
            count=0,
        )
        singles = await _leased_sequence(
            db,
            run_id,
            strategy=strategy,
            limit=1,
            count=len(task_rows),
        )
        assert [lease.task_key for lease in batch] == [lease.task_key for lease in singles]
        leases_by_strategy[strategy] = [lease.task_key for lease in batch]
    assert leases_by_strategy[None] == leases_by_strategy["correlated-exists"]

    async with db.sessions() as session:
        rows = list(
            (
                await session.scalars(
                    select(ResearchWebEnrichmentTask).where(
                        ResearchWebEnrichmentTask.run_id == run_id
                    )
                )
            ).all()
        )
    assert {
        task.task_key: (task.status, task.attempts, task.lease_generation, task.lease_token)
        for task in rows
    } == initial_state


@pytest.mark.asyncio
async def test_postgres_ip_only_expression_keeps_json_null_distinct_from_sql_null(postgres_lease_db):
    async with postgres_lease_db.engine.connect() as connection:
        rows = (
            await connection.execute(
                text("""
                    WITH cases(label, payload, target_type) AS (
                        VALUES
                            ('sql-null', NULL::jsonb, 'post'),
                            ('json-null', 'null'::jsonb, 'post'),
                            ('empty', '[]'::jsonb, 'post'),
                            ('ip-only', '[\"ip_location_text\"]'::jsonb, 'post'),
                            ('ip-plus-growth', '[\"ip_location_text\",\"global_growth_level\"]'::jsonb, 'post'),
                            ('reordered', '[\"global_growth_level\",\"ip_location_text\"]'::jsonb, 'post'),
                            ('unknown-target', '[\"ip_location_text\"]'::jsonb, 'other'),
                            ('comment-null', NULL::jsonb, 'comment')
                    ), expressions AS (
                        SELECT label,
                               replace(CAST(payload AS varchar), ' ', '') = '[\"ip_location_text\"]' AS ip_only,
                               target_type,
                               target_type = 'comment'
                                   OR (target_type IN ('thread','post') AND (
                                       replace(CAST(payload AS varchar), ' ', '') = '[\"ip_location_text\"]'
                                       OR NOT (replace(CAST(payload AS varchar), ' ', '') = '[\"ip_location_text\"]')
                                   )) AS member
                        FROM cases
                    )
                    SELECT label, ip_only, member FROM expressions ORDER BY label
                """)
            )
        ).all()
    assert {row[0]: (row[1], row[2]) for row in rows} == {
        "sql-null": (None, None),
        "json-null": (False, True),
        "empty": (False, True),
        "ip-only": (True, True),
        "ip-plus-growth": (False, True),
        "reordered": (False, True),
        "unknown-target": (True, False),
        "comment-null": (None, True),
    }


@pytest.mark.asyncio
async def test_postgres_candidate_helper_matches_legacy_where_for_json_three_valued_cases(
    postgres_lease_db,
):
    db = postgres_lease_db
    run_id = "web-lease-null-run"
    sql_null_post = _task(run_id=run_id, target_type="post", target_id=301, tid=1)
    json_null_post = _task(run_id=run_id, target_type="post", target_id=302, tid=2)
    empty_post = _task(run_id=run_id, target_type="post", target_id=303, tid=3, fields=[])
    exact_ip_post = _task(run_id=run_id, target_type="post", target_id=304, tid=4)
    ip_growth_post = _task(
        run_id=run_id,
        target_type="post",
        target_id=305,
        tid=5,
        fields=["ip_location_text", "global_growth_level"],
    )
    reordered_post = _task(
        run_id=run_id,
        target_type="post",
        target_id=306,
        tid=6,
        fields=["global_growth_level", "ip_location_text"],
    )
    unknown_target = _task(run_id=run_id, target_type="other", target_id=307, tid=7)
    comment_sql_null = _task(run_id=run_id, target_type="comment", target_id=308, tid=8)
    tasks = [
        sql_null_post,
        json_null_post,
        empty_post,
        exact_ip_post,
        ip_growth_post,
        reordered_post,
        unknown_target,
        comment_sql_null,
    ]
    await _add_run_and_rows(db, run_id, tasks=tasks)
    async with db.engine.begin() as connection:
        await connection.execute(
            text("ALTER TABLE research_web_enrichment_task ALTER COLUMN requested_fields_json DROP NOT NULL")
        )
        await connection.execute(
            text("UPDATE research_web_enrichment_task SET requested_fields_json=NULL WHERE task_key=:key"),
            {"key": sql_null_post.task_key},
        )
        await connection.execute(
            text("UPDATE research_web_enrichment_task SET requested_fields_json='null'::jsonb WHERE task_key=:key"),
            {"key": json_null_post.task_key},
        )
        await connection.execute(
            text("UPDATE research_web_enrichment_task SET requested_fields_json=NULL WHERE task_key=:key"),
            {"key": comment_sql_null.task_key},
        )

    q = ResearchWebEnrichmentTask
    eligible = q.run_id == run_id
    ip_only = func.replace(cast(q.requested_fields_json, String), " ", "") == '["ip_location_text"]'
    non_comment = q.target_type.in_(("thread", "post"))
    old = exists(
        select(1).where(
            BaseThread.tid == q.tid,
            BaseThread.create_time.is_not(None),
            BaseThread.create_time < YEAR_CUTOFF,
        )
    )
    order = (
        q.attempts.asc(),
        q.priority.desc(),
        q.target_type.asc(),
        q.tid.asc(),
        q.parent_post_pid.asc(),
        q.target_id.asc(),
        q.created_at.asc(),
        q.task_key.asc(),
    )
    legacy_keys = []
    async with db.engine.connect() as connection:
        transaction = await connection.begin()
        try:
            actual = list(
                (
                    await connection.scalars(
                        priority_key_statement(eligible=eligible, cutoff=YEAR_CUTOFF, limit=20)
                    )
                ).all()
            )
            for era_filter in (~old, old):
                for comment_filter in (
                    q.target_type == "comment",
                    and_(non_comment, ~ip_only),
                    and_(non_comment, ip_only),
                ):
                    tier = list(
                        (
                            await connection.scalars(
                                select(q.task_key)
                                .where(eligible, era_filter, comment_filter)
                                .order_by(*order)
                            )
                        ).all()
                    )
                    legacy_keys.extend(tier)
        finally:
            await transaction.rollback()

    assert actual == legacy_keys
    assert sql_null_post.task_key not in actual
    assert json_null_post.task_key in actual
    assert comment_sql_null.task_key in actual
    assert unknown_target.task_key not in actual


@pytest.mark.asyncio
async def test_postgres_skip_locked_returns_next_same_tier_then_next_tier(postgres_lease_db):
    db = postgres_lease_db
    run_id = RUN_ID
    tasks = [
        _task(run_id=run_id, target_type="comment", target_id=201, tid=101),
        _task(run_id=run_id, target_type="comment", target_id=202, tid=102),
        _task(run_id=run_id, target_type="comment", target_id=203, tid=103),
        _task(run_id=run_id, target_type="post", target_id=301, tid=301, fields=["global_growth_level"]),
        _task(run_id="other-run", target_type="comment", target_id=204, tid=104, priority=100),
    ]
    await _add_run_and_rows(db, run_id, tasks=tasks[:4])
    await _add_run_and_rows(db, "other-run", tasks=tasks[4:])
    override_sessions = _benchmark_sessions(db.engine)

    async with db.engine.connect() as worker_a:
        tx_a = await worker_a.begin()
        locked = list(
            (
                await worker_a.scalars(
                    priority_key_statement(
                        eligible=_eligible(run_id, NOW),
                        cutoff=YEAR_CUTOFF,
                        limit=2,
                    )
                )
            ).all()
        )
        assert len(locked) == 2
        same_tier = await _lease_with_strategy(
            override_sessions,
            run_id,
            "worker-b-same-tier",
            strategy="correlated-exists",
            limit=1,
            now=NOW,
            priority_min_thread_create_time=YEAR_CUTOFF,
            prioritize_comments=True,
        )
        assert [(lease.target_type, lease.target_id) for lease in same_tier] == [("comment", 203)]
        await tx_a.rollback()

    async with db.engine.connect() as worker_a:
        tx_a = await worker_a.begin()
        locked = list(
            (
                await worker_a.scalars(
                    priority_key_statement(
                        eligible=_eligible(run_id, NOW),
                        cutoff=YEAR_CUTOFF,
                        limit=2,
                    )
                )
            ).all()
        )
        assert len(locked) == 2
        next_tier = await _lease_with_strategy(
            override_sessions,
            run_id,
            "worker-b-next-tier",
            strategy="correlated-exists",
            limit=1,
            now=NOW,
            priority_min_thread_create_time=YEAR_CUTOFF,
            prioritize_comments=True,
        )
        assert [(lease.target_type, lease.target_id) for lease in next_tier] == [("post", 301)]
        await tx_a.rollback()

    first_again = await _lease_with_strategy(
        override_sessions,
        run_id,
        "worker-c-after-rollback",
        strategy="correlated-exists",
        limit=1,
        now=NOW,
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    assert [(lease.target_type, lease.target_id) for lease in first_again] == [("comment", 201)]
    async with db.sessions() as session:
        rows = list(
            (
                await session.scalars(
                    select(ResearchWebEnrichmentTask).where(
                        ResearchWebEnrichmentTask.run_id == run_id
                    )
                )
            ).all()
        )
        attempts = list(
            (
                await session.scalars(
                    select(ResearchWebEnrichmentAttempt).where(
                        ResearchWebEnrichmentAttempt.task_key.in_(
                            [task.task_key for task in rows]
                        )
                    )
                )
            ).all()
        )
    assert len(attempts) == 3
    leased_keys = {lease.task_key for lease in same_tier + next_tier + first_again}
    assert {attempt.task_key for attempt in attempts} == leased_keys
    assert sum(task.attempts for task in rows) == 3


@pytest.mark.asyncio
async def test_postgres_two_experimental_workers_commit_disjoint_batches(postgres_lease_db):
    db = postgres_lease_db
    run_id = "web-lease-two-workers-run"
    tasks = [
        _task(run_id=run_id, target_type="comment", target_id=500 + index, tid=500 + index)
        for index in range(8)
    ]
    await _add_run_and_rows(db, run_id, tasks=tasks)
    worker_b_sessions = _benchmark_sessions(db.engine)

    async with db.engine.connect() as worker_a_connection:
        outer = await worker_a_connection.begin()
        try:
            worker_a_sessions = _benchmark_sessions(db.engine, bind=worker_a_connection)
            batch_a = await _lease_with_strategy(
                worker_a_sessions,
                run_id,
                "public-worker-a",
                strategy="correlated-exists",
                limit=2,
                now=NOW,
                priority_min_thread_create_time=YEAR_CUTOFF,
                prioritize_comments=True,
            )
            batch_b = await _lease_with_strategy(
                worker_b_sessions,
                run_id,
                "public-worker-b",
                strategy="correlated-exists",
                limit=2,
                now=NOW,
                priority_min_thread_create_time=YEAR_CUTOFF,
                prioritize_comments=True,
            )
            await outer.commit()
        except BaseException:
            if outer.is_active:
                await outer.rollback()
            raise

    assert len(batch_a) == len(batch_b) == 2
    assert {lease.task_key for lease in batch_a}.isdisjoint(
        lease.task_key for lease in batch_b
    )
    async with db.sessions() as session:
        rows = list(
            (
                await session.scalars(
                    select(ResearchWebEnrichmentTask).where(
                        ResearchWebEnrichmentTask.run_id == run_id
                    )
                )
            ).all()
        )
        attempts = list(
            (
                await session.scalars(
                    select(ResearchWebEnrichmentAttempt).where(
                        ResearchWebEnrichmentAttempt.task_key.in_([task.task_key for task in tasks])
                    )
                )
            ).all()
        )
    leases_by_key = {lease.task_key: lease for lease in batch_a + batch_b}
    owner_by_key = {
        **{lease.task_key: "public-worker-a" for lease in batch_a},
        **{lease.task_key: "public-worker-b" for lease in batch_b},
    }
    assert len(attempts) == 4
    assert len({attempt.task_key for attempt in attempts}) == 4
    assert {attempt.task_key for attempt in attempts} == set(leases_by_key)
    assert {
        task.task_key: (task.status, task.attempts, task.lease_owner)
        for task in rows
        if task.task_key in leases_by_key
    } == {
        key: ("running", 1, owner_by_key[key]) for key in leases_by_key
    }


@pytest.mark.asyncio
async def test_postgres_fault_after_key_lock_before_orm_reload_rolls_back(postgres_lease_db):
    db = postgres_lease_db
    run_id = "web-lease-locked-reload-fault"
    task = _task(run_id=run_id, target_type="comment", target_id=880, tid=880)
    await _add_run_and_rows(db, run_id, tasks=[task])
    reached_locked_select = False

    def fail_after_locked_select(_connection, _cursor, statement, _parameters, _context, _many):
        nonlocal reached_locked_select
        if "FOR UPDATE OF research_web_enrichment_task SKIP LOCKED" in statement:
            reached_locked_select = True
            raise RuntimeError("injected failure after candidate lock before ORM reload")

    event.listen(db.engine.sync_engine, "after_cursor_execute", fail_after_locked_select)
    try:
        with pytest.raises(RuntimeError, match="after candidate lock"):
            await _lease_with_strategy(
                _benchmark_sessions(db.engine),
                run_id,
                "locked-reload-fault-worker",
                strategy="correlated-exists",
                now=NOW,
                priority_min_thread_create_time=YEAR_CUTOFF,
                prioritize_comments=True,
            )
    finally:
        event.remove(db.engine.sync_engine, "after_cursor_execute", fail_after_locked_select)

    assert reached_locked_select
    async with db.sessions() as session:
        restored = await session.get(ResearchWebEnrichmentTask, task.task_key)
        attempt = await session.get(ResearchWebEnrichmentAttempt, (task.task_key, 1))
    assert restored is not None
    assert restored.status == "pending_web"
    assert restored.attempts == 0
    assert restored.lease_generation == 0
    assert restored.lease_token is None
    assert attempt is None


@pytest.mark.asyncio
async def test_postgres_future_retry_snapshot_visibility_and_failed_lease_rollback(postgres_lease_db, monkeypatch):
    db = postgres_lease_db
    run_id = RUN_ID
    await _add_run_and_rows(db, run_id)
    sessions = _benchmark_sessions(db.engine)

    empty = await _lease_with_strategy(
        sessions,
        run_id,
        "empty-worker",
        strategy="correlated-exists",
        now=NOW,
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    assert empty == []
    fresh = _task(run_id=run_id, target_type="comment", target_id=201, tid=101)
    async with db.sessions() as session, session.begin():
        session.add(fresh)
    visible = await _lease_with_strategy(
        sessions,
        run_id,
        "fresh-worker",
        strategy="correlated-exists",
        now=NOW,
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    assert [lease.task_key for lease in visible] == [fresh.task_key]

    due_at = NOW + timedelta(seconds=10)
    retry = _task(
        run_id=run_id,
        target_type="comment",
        target_id=202,
        tid=102,
        status="failed_retryable",
        attempts=1,
        next_retry_at=due_at,
    )
    running = _task(
        run_id=run_id,
        target_type="comment",
        target_id=203,
        tid=103,
        status="running",
        attempts=1,
        lease_until=due_at,
        lease_generation=1,
    )
    running_null = _task(
        run_id=run_id,
        target_type="comment",
        target_id=204,
        tid=104,
        status="running",
        attempts=1,
        lease_until=None,
        lease_generation=1,
    )
    exhausted = _task(
        run_id=run_id,
        target_type="comment",
        target_id=205,
        tid=105,
        attempts=3,
        max_attempts=3,
    )
    async with db.sessions() as session, session.begin():
        session.add_all([retry, running, running_null, exhausted])

    before_due = await _lease_with_strategy(
        sessions,
        run_id,
        "not-due-worker",
        strategy="correlated-exists",
        limit=10,
        now=NOW + timedelta(seconds=9),
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    assert before_due == []
    at_due = await _lease_with_strategy(
        sessions,
        run_id,
        "due-worker",
        strategy="correlated-exists",
        limit=10,
        now=due_at,
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    assert {(lease.target_type, lease.target_id) for lease in at_due} == {
        ("comment", 202),
        ("comment", 203),
    }
    async with db.sessions() as session:
        assert (await session.get(ResearchWebEnrichmentTask, exhausted.task_key)).status == "failed_final"
        assert (await session.get(ResearchWebEnrichmentTask, running_null.task_key)).status == "running"

    def fail_token():
        raise RuntimeError("injected failure after candidate selection")

    pending = _task(run_id=run_id, target_type="comment", target_id=206, tid=106)
    async with db.sessions() as session, session.begin():
        session.add(pending)
    monkeypatch.setattr(lease_experiment_mod, "uuid4", fail_token)
    with pytest.raises(RuntimeError, match="injected failure"):
        await _lease_with_strategy(
            sessions,
            run_id,
            "fault-worker",
            strategy="correlated-exists",
            now=NOW,
            priority_min_thread_create_time=YEAR_CUTOFF,
            prioritize_comments=True,
        )
    async with db.sessions() as session:
        restored = await session.get(ResearchWebEnrichmentTask, pending.task_key)
        attempt = await session.get(ResearchWebEnrichmentAttempt, (pending.task_key, 1))
    assert restored is not None
    assert restored.status == "pending_web"
    assert restored.attempts == 0
    assert restored.lease_generation == 0
    assert restored.lease_token is None
    assert attempt is None

    monkeypatch.undo()

    def fail_after_flush(session, _flush_context):
        if session.info.get("_fail_after_flush"):
            raise RuntimeError("injected failure after flush")

    event.listen(SyncSession, "after_flush", fail_after_flush)
    flush_failure_sessions = async_sessionmaker(
        db.engine,
        expire_on_commit=False,
        info={"_fail_after_flush": True},
    )
    try:
        with pytest.raises(RuntimeError, match="injected failure after flush"):
            await _lease_with_strategy(
                flush_failure_sessions,
                run_id,
                "flush-fault-worker",
                strategy="correlated-exists",
                now=NOW,
                priority_min_thread_create_time=YEAR_CUTOFF,
                prioritize_comments=True,
            )
    finally:
        event.remove(SyncSession, "after_flush", fail_after_flush)
    async with db.sessions() as session:
        restored = await session.get(ResearchWebEnrichmentTask, pending.task_key)
        attempt = await session.get(ResearchWebEnrichmentAttempt, (pending.task_key, 1))
    assert restored is not None
    assert restored.status == "pending_web"
    assert restored.attempts == 0
    assert restored.lease_generation == 0
    assert restored.lease_token is None
    assert attempt is None

    cancellation_observed = False

    def cancel_between_flush_and_commit(session, _flush_context):
        nonlocal cancellation_observed
        if session.info.get("_cancel_after_flush") and not cancellation_observed:
            cancellation_observed = True
            current_task = asyncio.current_task()
            assert current_task is not None
            current_task.cancel()

    event.listen(SyncSession, "after_flush", cancel_between_flush_and_commit)
    cancellation_sessions = async_sessionmaker(
        db.engine,
        expire_on_commit=False,
        info={"_cancel_after_flush": True},
    )
    try:
        with pytest.raises(asyncio.CancelledError):
            await _lease_with_strategy(
                cancellation_sessions,
                run_id,
                "cancel-before-commit-worker",
                strategy="correlated-exists",
                now=NOW,
                priority_min_thread_create_time=YEAR_CUTOFF,
                prioritize_comments=True,
            )
    finally:
        event.remove(SyncSession, "after_flush", cancel_between_flush_and_commit)
    assert cancellation_observed
    async with db.sessions() as session:
        restored = await session.get(ResearchWebEnrichmentTask, pending.task_key)
        attempt = await session.get(ResearchWebEnrichmentAttempt, (pending.task_key, 1))
    assert restored is not None
    assert restored.status == "pending_web"
    assert restored.attempts == 0
    assert restored.lease_generation == 0
    assert restored.lease_token is None
    assert attempt is None


@pytest.mark.asyncio
async def test_postgres_committed_lease_recovers_only_after_deadline(postgres_lease_db):
    db = postgres_lease_db
    await _add_run_and_rows(
        db,
        RUN_ID,
        tasks=[_task(run_id=RUN_ID, target_type="comment", target_id=201, tid=101)],
    )
    sessions = _benchmark_sessions(db.engine)
    first = await _lease_with_strategy(
        sessions,
        RUN_ID,
        "worker-before-loss",
        strategy="correlated-exists",
        now=NOW,
        lease_seconds=1,
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    assert len(first) == 1
    assert first[0].lease_generation == 1

    early = await _lease_with_strategy(
        sessions,
        RUN_ID,
        "worker-too-early",
        strategy="correlated-exists",
        now=NOW + timedelta(milliseconds=999),
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    assert early == []
    recovered = await _lease_with_strategy(
        sessions,
        RUN_ID,
        "worker-after-loss",
        strategy="correlated-exists",
        now=NOW + timedelta(seconds=1),
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    assert len(recovered) == 1
    assert recovered[0].task_key == first[0].task_key
    assert recovered[0].lease_generation == 2
    assert recovered[0].lease_token != first[0].lease_token
    stale_completion = await complete_web_enrichment_task(
        db.sessions,
        first[0].task_key,
        first[0].lease_token,
        (),
        now=NOW + timedelta(seconds=2),
    )
    assert stale_completion.reason_code == "lease_token_stale"

    async with db.sessions() as session:
        task = await session.get(ResearchWebEnrichmentTask, first[0].task_key)
        attempts = list(
            (
                await session.scalars(
                    select(ResearchWebEnrichmentAttempt).where(
                        ResearchWebEnrichmentAttempt.task_key == first[0].task_key
                    )
                )
            ).all()
        )
    assert task is not None
    assert task.status == "running"
    assert task.attempts == 2
    assert task.lease_generation == 2
    assert task.lease_token == recovered[0].lease_token
    assert [(attempt.lease_generation, attempt.status) for attempt in attempts] == [(1, "running"), (2, "running")]


@pytest.mark.asyncio
async def test_postgres_year_change_reorders_candidates_on_the_next_statement(postgres_lease_db):
    db = postgres_lease_db
    run_id = RUN_ID
    post = _task(
        run_id=run_id,
        target_type="post",
        target_id=301,
        tid=201,
        fields=["global_growth_level"],
    )
    old_comment = _task(run_id=run_id, target_type="comment", target_id=302, tid=202)
    old = datetime(2020, 12, 31, 12, tzinfo=SHANGHAI_TZ)
    modern = datetime(2022, 6, 1, 12, tzinfo=SHANGHAI_TZ)
    await _add_run_and_rows(db, run_id, tasks=[post, old_comment], threads=[_base_thread(202, old)])

    async def key_order():
        async with db.engine.connect() as connection:
            transaction = await connection.begin()
            try:
                result = await connection.scalars(
                    priority_key_statement(
                        eligible=and_(
                            ResearchWebEnrichmentTask.run_id == run_id,
                            ResearchWebEnrichmentTask.status == "pending_web",
                        ),
                        cutoff=YEAR_CUTOFF,
                        limit=10,
                    )
                )
                return list(result.all())
            finally:
                await transaction.rollback()

    assert await key_order() == [post.task_key, old_comment.task_key]
    async with db.sessions() as session, session.begin():
        session.add(_base_thread(201, old))
    assert await key_order() == [old_comment.task_key, post.task_key]
    async with db.sessions() as session, session.begin():
        await session.execute(
            text("UPDATE thread SET create_time=:modern, last_time=:modern WHERE tid=201"),
            {"modern": modern},
        )
    assert await key_order() == [post.task_key, old_comment.task_key]


@pytest.mark.asyncio
async def test_postgres_scope_reenqueue_and_manual_resume_are_visible_on_next_lease(postgres_lease_db):
    db = postgres_lease_db
    run_id = "web-lease-reenqueue-run"
    tid = 3301
    async with db.sessions() as session, session.begin():
        session.add(
            ResearchRun(
                run_id=run_id,
                mode="backfill",
                scope_key="lease-test",
                forums_json=[7654321],
                status="completed",
            )
        )
        session.add(
            ResearchTaskScope(
                run_id=run_id,
                logical_task_key=f"thread_replies:{tid}",
                generation=0,
                task_type="posts",
                scope_type="thread_replies",
                fid=7654321,
                tid=tid,
                status="completed",
            )
        )
        session.add(
            ResearchThread(
                tid=tid,
                first_pid=43_301,
                fid=7654321,
                title="synthetic reenqueue target",
                author_user_id=993301,
                source_api="aiotieba.get_threads",
                observed_at=NOW,
                source_payload_json={},
                missing_reasons_json={},
            )
        )

    first_enqueue = await enqueue_web_enrichment_tasks(
        db.sessions,
        run_id,
        ["global_growth_level"],
        target_type="thread",
        tid=tid,
    )
    assert first_enqueue.created_count == 1
    async with db.sessions() as session, session.begin():
        scope = await session.get(ResearchTaskScope, (run_id, f"thread_replies:{tid}"))
        assert scope is not None
        scope.generation = 1
    second_enqueue = await enqueue_web_enrichment_tasks(
        db.sessions,
        run_id,
        ["global_growth_level"],
        target_type="thread",
        tid=tid,
    )
    assert second_enqueue.created_count == 1
    assert second_enqueue.task_keys[0] != first_enqueue.task_keys[0]

    sessions = _benchmark_sessions(db.engine)
    new_scope_lease = await _lease_with_strategy(
        sessions,
        run_id,
        "new-scope-generation-worker",
        strategy="correlated-exists",
        task_keys=second_enqueue.task_keys,
        now=NOW,
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    assert [lease.task_key for lease in new_scope_lease] == list(second_enqueue.task_keys)
    assert new_scope_lease[0].scope_generation == 1

    blocked = _task(
        run_id=run_id,
        target_type="comment",
        target_id=3399,
        tid=3399,
        attempts=3,
        max_attempts=3,
        status="blocked",
        lease_generation=3,
    )
    async with db.sessions() as session, session.begin():
        session.add(blocked)
        session.add(
            ResearchWebEnrichmentAttempt(
                task_key=blocked.task_key,
                lease_generation=3,
                started_at=NOW - timedelta(seconds=2),
                finished_at=NOW - timedelta(seconds=1),
                status="blocked",
                error_type="operator_pause",
                reason_code="operator_pause",
            )
        )
    resumed_count = await resume_web_enrichment_tasks(
        db.sessions,
        run_id,
        statuses=("blocked",),
        task_keys=[blocked.task_key],
        now=NOW,
    )
    assert resumed_count == 1
    manual_lease = await _lease_with_strategy(
        sessions,
        run_id,
        "manual-resume-worker",
        strategy="correlated-exists",
        task_keys=[blocked.task_key],
        now=NOW,
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    assert len(manual_lease) == 1
    assert manual_lease[0].task_key == blocked.task_key
    assert manual_lease[0].lease_generation == 4


@pytest.mark.asyncio
async def test_postgres_task_keys_run_states_and_hard_cutoff_contract(postgres_lease_db):
    db = postgres_lease_db
    rows = [
        _task(run_id=RUN_ID, target_type="comment", target_id=201, tid=101),
        _task(run_id=RUN_ID, target_type="comment", target_id=202, tid=102),
        _task(run_id="cancelled-run", target_type="comment", target_id=203, tid=103),
        _task(run_id="canceled-run", target_type="comment", target_id=204, tid=104),
    ]
    old = datetime(2020, 12, 31, 12, tzinfo=SHANGHAI_TZ)
    await _add_run_and_rows(
        db,
        RUN_ID,
        tasks=rows[:2],
        threads=[_base_thread(101, old), _base_thread(102, YEAR_CUTOFF)],
    )
    async with db.sessions() as session, session.begin():
        session.add_all(
            [
                ResearchRun(
                    run_id="cancelled-run",
                    mode="backfill",
                    scope_key="lease-test",
                    forums_json=[],
                    status="cancelled",
                ),
                ResearchRun(
                    run_id="canceled-run",
                    mode="backfill",
                    scope_key="lease-test",
                    forums_json=[],
                    status="canceled",
                ),
                rows[2],
                rows[3],
            ]
        )

    async def select_keys(run_id, task_keys=None, hard_cutoff=None):
        async with db.engine.connect() as connection:
            outer = await connection.begin()
            try:
                maker = _benchmark_sessions(db.engine, bind=connection)
                result = await _lease_with_strategy(
                    maker,
                    run_id,
                    "key-filter-worker",
                    strategy="correlated-exists" if hard_cutoff is None else None,
                    limit=10,
                    task_keys=task_keys,
                    now=NOW,
                    min_thread_create_time=hard_cutoff,
                    priority_min_thread_create_time=YEAR_CUTOFF,
                    prioritize_comments=True,
                )
                return [lease.task_key for lease in result]
            finally:
                await outer.rollback()

    all_keys = await select_keys(RUN_ID)
    assert all_keys == [rows[1].task_key, rows[0].task_key]
    assert await select_keys(RUN_ID, []) == []
    assert await select_keys(RUN_ID, ["missing-task-key"]) == []
    assert await select_keys(RUN_ID, [rows[0].task_key]) == [rows[0].task_key]
    assert await select_keys("missing-run") == []
    assert await select_keys("cancelled-run") == []
    assert await select_keys("canceled-run") == []
    assert await select_keys(RUN_ID, hard_cutoff=YEAR_CUTOFF) == [rows[1].task_key]


@pytest.mark.asyncio
async def test_postgres_year_changes_are_rechecked_and_late_responses_are_rejected(postgres_lease_db):
    db = postgres_lease_db
    run_id = RUN_ID
    scope_stale = _task(
        run_id=run_id,
        target_type="post",
        target_id=301,
        tid=201,
        fields=["author_nickname"],
    )
    cancelled = _task(
        run_id=run_id,
        target_type="post",
        target_id=302,
        tid=202,
        fields=["author_nickname"],
    )
    await _add_run_and_rows(db, run_id, tasks=[scope_stale, cancelled])
    async with db.sessions() as session, session.begin():
        session.add_all(
            [
                ResearchTaskScope(
                    run_id=run_id,
                    logical_task_key="thread_replies:201",
                    generation=1,
                    task_type="posts",
                    scope_type="thread_replies",
                    fid=7654321,
                    tid=201,
                    status="completed",
                ),
                ResearchTaskScope(
                    run_id=run_id,
                    logical_task_key="thread_replies:202",
                    generation=0,
                    task_type="posts",
                    scope_type="thread_replies",
                    fid=7654321,
                    tid=202,
                    status="completed",
                ),
                ResearchPost(
                    pid=301,
                    tid=201,
                    fid=7654321,
                    text="synthetic post",
                    author_user_id=901,
                    author_nickname="original scope value",
                    source_api="aiotieba.get_posts",
                    observed_at=NOW,
                    source_payload_json={},
                    missing_reasons_json={},
                ),
                ResearchPost(
                    pid=302,
                    tid=202,
                    fid=7654321,
                    text="synthetic post",
                    author_user_id=902,
                    author_nickname="original cancelled value",
                    source_api="aiotieba.get_posts",
                    observed_at=NOW,
                    source_payload_json={},
                    missing_reasons_json={},
                ),
            ]
        )
    sessions = _benchmark_sessions(db.engine)
    leases = await _lease_with_strategy(
        sessions,
        run_id,
        "late-response-worker",
        strategy="correlated-exists",
        limit=2,
        now=NOW,
        priority_min_thread_create_time=YEAR_CUTOFF,
        prioritize_comments=True,
    )
    by_key = {lease.task_key: lease for lease in leases}

    stale_lease = by_key[scope_stale.task_key]
    scope_result = await complete_web_enrichment_task(
        db.sessions,
        stale_lease.task_key,
        stale_lease.lease_token,
        (),
        now=NOW + timedelta(seconds=1),
    )
    assert scope_result.reason_code == "scope_generation_changed"

    cancel_lease = by_key[cancelled.task_key]
    assert await cancel_web_enrichment_task(
        db.sessions,
        cancel_lease.task_key,
        now=NOW + timedelta(seconds=1),
    )
    cancel_result = await complete_web_enrichment_task(
        db.sessions,
        cancel_lease.task_key,
        cancel_lease.lease_token,
        (),
        now=NOW + timedelta(seconds=2),
    )
    assert cancel_result.reason_code == "lease_token_stale"

    async with db.sessions() as session:
        task_rows = list(
            (
                await session.scalars(
                    select(ResearchWebEnrichmentTask).where(
                        ResearchWebEnrichmentTask.task_key.in_([scope_stale.task_key, cancelled.task_key])
                    )
                )
            ).all()
        )
        posts = list(
            (
                await session.scalars(select(ResearchPost).where(ResearchPost.pid.in_([301, 302])))
            ).all()
        )
        observations = list(
            (
                await session.scalars(
                    select(ResearchFieldObservation).where(
                        ResearchFieldObservation.task_key.in_([scope_stale.task_key, cancelled.task_key])
                    )
                )
            ).all()
        )
        failures = list(
            (
                await session.scalars(
                    select(ResearchWebEnrichmentFailure).where(
                        ResearchWebEnrichmentFailure.task_key.in_([scope_stale.task_key, cancelled.task_key])
                    )
                )
            ).all()
        )
    status_by_key = {task.task_key: task for task in task_rows}
    assert status_by_key[scope_stale.task_key].last_error == "scope_generation_changed"
    assert status_by_key[cancelled.task_key].status == "cancelled"
    assert {post.pid: post.author_nickname for post in posts} == {
        301: "original scope value",
        302: "original cancelled value",
    }
    assert observations == []
    assert len(failures) == 2
