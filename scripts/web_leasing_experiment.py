"""EXPERIMENTAL web leasing variants for isolated PostgreSQL clones only.

This is a transaction-complete copy of the slow-path selector based on
baseline 511fc1c. It deliberately stays outside the production task module.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from sqlalchemy import String, and_, case, cast, exists, func, or_, select, text
from tiebameow.models.orm import Thread

from src.core.models import ResearchRun
from src.research.models import ResearchWebEnrichmentAttempt, ResearchWebEnrichmentTask
from src.research.web_fallback.tasks import WebEnrichmentTaskLease, _now

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.ext.asyncio import async_sessionmaker


def priority_key_statement(*, eligible, cutoff: datetime, limit: int):
    task = ResearchWebEnrichmentTask
    old = exists(
        select(1).where(
            Thread.tid == task.tid,
            Thread.create_time.is_not(None),
            Thread.create_time < cutoff,
        )
    )
    ip_only = (
        func.replace(cast(task.requested_fields_json, String), " ", "")
        == '["ip_location_text"]'
    )
    non_comment = task.target_type.in_(("thread", "post"))
    member = or_(task.target_type == "comment", and_(non_comment, or_(ip_only, ~ip_only)))
    category = case((task.target_type == "comment", 0), (ip_only, 2), else_=1)
    return (
        select(task.task_key)
        .where(eligible, member)
        .order_by(
            case((old, 1), else_=0),
            category,
            task.attempts.asc(),
            task.priority.desc(),
            task.target_type.asc(),
            task.tid.asc(),
            task.parent_post_pid.asc(),
            task.target_id.asc(),
            task.created_at.asc(),
            task.task_key.asc(),
        )
        .limit(limit)
        .with_for_update(of=task, skip_locked=True)
    )


def preaggregated_old_tids_statement(*, eligible, cutoff: datetime, limit: int):
    task = ResearchWebEnrichmentTask
    old_tids = (
        select(Thread.tid.label("tid"))
        .where(Thread.create_time.is_not(None), Thread.create_time < cutoff)
        .distinct()
        .subquery("old_tids")
    )
    ip_only = (
        func.replace(cast(task.requested_fields_json, String), " ", "")
        == '["ip_location_text"]'
    )
    non_comment = task.target_type.in_(("thread", "post"))
    member = or_(task.target_type == "comment", and_(non_comment, or_(ip_only, ~ip_only)))
    category = case((task.target_type == "comment", 0), (ip_only, 2), else_=1)
    return (
        select(task.task_key)
        .select_from(task)
        .outerjoin(old_tids, old_tids.c.tid == task.tid)
        .where(eligible, member)
        .order_by(
            case((old_tids.c.tid.is_not(None), 1), else_=0),
            category,
            task.attempts.asc(),
            task.priority.desc(),
            task.target_type.asc(),
            task.tid.asc(),
            task.parent_post_pid.asc(),
            task.target_id.asc(),
            task.created_at.asc(),
            task.task_key.asc(),
        )
        .limit(limit)
        .with_for_update(of=task, skip_locked=True)
    )


async def lease_web_enrichment_tasks_experimental(
    async_sessionmaker_: async_sessionmaker,
    run_id: str,
    worker_id: str,
    *,
    limit: int = 1,
    lease_seconds: int = 240,
    task_keys: Sequence[str] | None = None,
    now: datetime | None = None,
    min_thread_create_time: datetime | None = None,
    priority_min_thread_create_time: datetime | None = None,
    prioritize_comments: bool = True,
    newest_first: bool = False,
    strategy: str = "correlated-exists",
) -> list[WebEnrichmentTaskLease]:
    """Run one candidate strategy plus the full baseline write/tail transaction.

    This only accepts the measured slow combination and a PostgreSQL URL whose
    exact connected database name ends in ``_lease_test``. It is not a production API.
    """
    if strategy not in {"correlated-exists", "preaggregated-old-tids"}:
        raise ValueError("unknown experimental web leasing strategy")
    if not worker_id or len(worker_id) > 128:
        raise ValueError("worker_id must contain 1..128 characters.")
    if limit < 1 or lease_seconds < 1:
        raise ValueError("limit and lease_seconds must be positive.")
    if task_keys is not None and not task_keys:
        return []
    if (
        min_thread_create_time is not None
        or priority_min_thread_create_time is None
        or not prioritize_comments
        or newest_first
    ):
        raise ValueError("experimental selection only supports the pinned slow combination")

    current_time = _now(now)
    leases: list[WebEnrichmentTaskLease] = []
    async with async_sessionmaker_() as session, session.begin():
        bind = session.get_bind()
        engine = bind.engine if hasattr(bind, "engine") else bind
        if (
            engine.url.drivername != "postgresql+asyncpg"
            or not engine.url.database
            or not engine.url.database.endswith("_lease_test")
        ):
            raise ValueError("experimental web leasing requires an isolated _lease_test PostgreSQL database")
        current_database = await session.scalar(text("SELECT current_database()"))
        if current_database != engine.url.database:
            raise ValueError("connected database does not match the isolated _lease_test URL")

        run = await session.get(ResearchRun, run_id)
        if run is None or run.status in {"cancelled", "canceled"}:
            return []
        eligible = and_(
            ResearchWebEnrichmentTask.run_id == run_id,
            ResearchWebEnrichmentTask.attempts < ResearchWebEnrichmentTask.max_attempts,
            (
                (ResearchWebEnrichmentTask.status == "pending_web")
                | (
                    (ResearchWebEnrichmentTask.status == "failed_retryable")
                    & (
                        ResearchWebEnrichmentTask.next_retry_at.is_(None)
                        | (ResearchWebEnrichmentTask.next_retry_at <= current_time)
                    )
                )
                | (
                    (ResearchWebEnrichmentTask.status == "running")
                    & (ResearchWebEnrichmentTask.lease_until <= current_time)
                )
            ),
        )
        if task_keys is not None:
            eligible = and_(eligible, ResearchWebEnrichmentTask.task_key.in_(set(task_keys)))

        builder = (
            priority_key_statement
            if strategy == "correlated-exists"
            else preaggregated_old_tids_statement
        )
        keys = list(
            (
                await session.scalars(
                    builder(
                        eligible=eligible,
                        cutoff=priority_min_thread_create_time,
                        limit=limit,
                    )
                )
            ).all()
        )
        rows_by_key: dict[str, ResearchWebEnrichmentTask] = {}
        if keys:
            selected = (
                await session.scalars(
                    select(ResearchWebEnrichmentTask).where(
                        ResearchWebEnrichmentTask.task_key.in_(keys)
                    )
                )
            ).all()
            rows_by_key = {task.task_key: task for task in selected}
            if len(rows_by_key) != len(keys):
                raise RuntimeError("A locked web lease candidate disappeared before ORM reload.")
        rows = [rows_by_key[key] for key in keys]

        lease_timestamp = _now(now)
        lease_until = lease_timestamp + timedelta(seconds=lease_seconds)
        for task in rows:
            token = str(uuid4())
            task.status = "running"
            task.attempts += 1
            task.lease_generation += 1
            task.lease_token = token
            task.lease_owner = worker_id
            task.lease_until = lease_until
            task.leased_at = lease_timestamp
            task.next_retry_at = None
            task.updated_at = lease_timestamp
            session.add(
                ResearchWebEnrichmentAttempt(
                    task_key=task.task_key,
                    lease_generation=task.lease_generation,
                    started_at=lease_timestamp,
                    status="running",
                )
            )
            leases.append(
                WebEnrichmentTaskLease(
                    task_key=task.task_key,
                    lease_token=token,
                    lease_generation=task.lease_generation,
                    run_id=task.run_id,
                    target_type=task.target_type,
                    target_id=task.target_id,
                    tid=task.tid,
                    pid=task.pid,
                    cid=task.cid,
                    parent_post_pid=task.parent_post_pid,
                    author_user_id=task.author_user_id,
                    author_portrait=task.author_portrait,
                    fid=task.fid,
                    requested_fields=tuple(task.requested_fields_json),
                    target_observed_at=task.target_observed_at,
                    scope_generation=task.scope_generation,
                    parent_scope_generation=task.parent_scope_generation,
                    max_attempts=task.max_attempts,
                )
            )

        exhausted = await session.scalars(
            select(ResearchWebEnrichmentTask).where(
                ResearchWebEnrichmentTask.run_id == run_id,
                ResearchWebEnrichmentTask.attempts >= ResearchWebEnrichmentTask.max_attempts,
                ResearchWebEnrichmentTask.status.in_(
                    ("pending_web", "failed_retryable", "running")
                ),
                (
                    ResearchWebEnrichmentTask.lease_until.is_(None)
                    | (ResearchWebEnrichmentTask.lease_until <= current_time)
                ),
                *(
                    [ResearchWebEnrichmentTask.task_key.in_(set(task_keys))]
                    if task_keys is not None
                    else []
                ),
            )
        )
        for task in exhausted:
            task.status = "failed_final"
            task.lease_token = None
            task.lease_owner = None
            task.lease_until = None
            task.leased_at = None
            task.last_error_type = task.last_error_type or "retry_limit_reached"
            task.updated_at = current_time
            task.completed_at = current_time
    return leases
