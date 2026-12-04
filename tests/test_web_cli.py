from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from stat import S_IMODE
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from tiebameow.models.orm import Base

from src.research import __main__ as cli
from src.research.models import ResearchComment
from src.research.web_fallback import service
from src.research.web_fallback.tasks import (
    EnqueueSummary,
    WebEnrichmentTargetPlan,
    WebEnrichmentTaskLease,
)


def _plan(task_key: str = "task-a", *, status: str = "pending_web") -> WebEnrichmentTargetPlan:
    return WebEnrichmentTargetPlan(
        task_key=task_key,
        target_type="comment",
        target_id=9007199254740993,
        tid=123,
        pid=None,
        cid=9007199254740993,
        parent_post_pid=456,
        author_user_id=789,
        author_portrait="synthetic-portrait",
        fid=321,
        requested_fields=("ip_location_text",),
        target_observed_at=datetime(2026, 1, 1, tzinfo=UTC),
        scope_generation=1,
        parent_scope_generation=1,
        eligibility_status=status,
        field_statuses={"ip_location_text": {"status": "pending"}},
    )


def _summary(*plans: WebEnrichmentTargetPlan, created: int = 1) -> EnqueueSummary:
    return EnqueueSummary(
        run_id="synthetic-run",
        planned_count=len(plans),
        created_count=created,
        deduplicated_count=0,
        skipped={},
        task_keys=tuple(plan.task_key for plan in plans),
        planned_targets=tuple(plans),
    )


def test_target_factories_preserve_both_scope_generations():
    plan = _plan()
    from_plan = service._target_from_plan(plan)
    lease = WebEnrichmentTaskLease(
        task_key=plan.task_key,
        lease_token="synthetic-token",
        lease_generation=1,
        run_id="synthetic-run",
        target_type=plan.target_type,
        target_id=plan.target_id,
        tid=plan.tid,
        pid=plan.pid,
        cid=plan.cid,
        parent_post_pid=plan.parent_post_pid,
        author_user_id=plan.author_user_id,
        author_portrait=plan.author_portrait,
        fid=plan.fid,
        requested_fields=plan.requested_fields,
        target_observed_at=plan.target_observed_at,
        scope_generation=3,
        parent_scope_generation=2,
        max_attempts=3,
    )
    from_lease = service._target_from_lease(lease)

    assert (from_plan.scope_generation, from_plan.parent_scope_generation) == (1, 1)
    assert (from_lease.scope_generation, from_lease.parent_scope_generation) == (3, 2)


async def _ready_preflight(_sessions, lease):
    fields = tuple(getattr(lease, "requested_fields", ("ip_location_text",)))
    return SimpleNamespace(
        status="ready",
        missing_fields=fields,
        satisfied_fields=(),
        preserved_outcomes={},
    )


class _SQLiteSessionAdapter:
    def __init__(self, session):
        self.session = session

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        self.session.close()

    async def scalar(self, statement):
        return self.session.scalar(statement)


class _SQLiteSessionMaker:
    def __init__(self, engine):
        self.engine = engine

    def __call__(self):
        return _SQLiteSessionAdapter(Session(self.engine))


def test_cli_parses_bounded_web_and_user_commands_without_browser_runtime(capsys):
    args = cli._build_parser().parse_args([
        "field-backfill",
        "--run-id",
        "synthetic-run",
        "--target-type",
        "comment",
        "--tid",
        "123",
        "--pid",
        "456",
        "--cid",
        "9007199254740993",
        "--fid",
        "321",
        "--field",
        "ip_location_text",
        "--dry-run",
    ])
    assert args.limit == 5
    assert args.max_seconds == 120
    assert args.dry_run is True
    filters = cli._target_filters(args)
    assert filters.target_ids == (9007199254740993,)
    assert filters.parent_pid == 456
    assert filters.tid == 123
    assert filters.fid == 321

    profile = cli._build_parser().parse_args([
        "user-backfill",
        "--run-id",
        "synthetic-run",
        "--profile",
        "--tid",
        "123",
    ])
    assert profile.profile is True
    assert profile.limit == 5

    with pytest.raises(SystemExit):
        cli._build_parser().parse_args(["field-backfill", "--help"])
    help_text = capsys.readouterr().out
    assert "pending" in help_text.lower()
    assert "--wait-for-login" in help_text
    assert "counts toward --max-seconds" in help_text


def test_parser_help_does_not_import_playwright():
    code = (
        "from src.research.__main__ import _build_parser; "
        "_build_parser(); "
        "import sys; "
        "assert not any(name.startswith('playwright') for name in sys.modules)"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_audit_login_wait_requires_headed_mode():
    with pytest.raises(SystemExit, match="--wait-for-login requires --headed"):
        cli.main([
            "web-audit",
            "--run-id",
            "synthetic-run",
            "--target-type",
            "comment",
            "--field",
            "ip_location_text",
            "--browser-profile",
            "/private/synthetic-profile",
            "--wait-for-login",
        ])


@pytest.mark.asyncio
async def test_read_canonical_snapshot_uses_real_sqlite_session():
    plan = _plan()
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine, tables=[ResearchComment.__table__])
    with Session(engine) as session, session.begin():
        session.add(
            ResearchComment(
                cid=plan.target_id,
                tid=plan.tid,
                parent_post_pid=plan.parent_post_pid,
                fid=plan.fid,
                author_user_id=plan.author_user_id,
                author_portrait=plan.author_portrait,
                source_api="synthetic.api",
                observed_at=plan.target_observed_at,
                source_payload_json={},
                missing_reasons_json={"ip_location_text": "not_returned_by_source"},
                field_sources_json={
                    "ip_location_text": {
                        "verified_web": {"source_kind": "web_network", "value": "合成地区"}
                    }
                },
            )
        )

    try:
        snapshot = await service._read_canonical_snapshot(_SQLiteSessionMaker(engine), plan)
    finally:
        engine.dispose()

    assert snapshot["status"] == "found"
    assert snapshot["source_api"] == "synthetic.api"
    assert not {"post_url", "parent_post_url", "comment_url"}.intersection(snapshot["urls"])
    assert snapshot["fields"]["ip_location_text"] == {
        "canonical_value": None,
        "csv_value": "",
        "api_missing_reason": "not_returned_by_source",
        "field_source_metadata": {
            "verified_web": {"source_kind": "web_network", "value": "合成地区"}
        },
    }


def test_cli_field_choices_track_web_field_types_and_new_identity_fields():
    args = cli._build_parser().parse_args([
        "field-backfill",
        "--run-id",
        "synthetic-run",
        "--target-type",
        "comment",
        "--field",
        "global_growth_icon_url",
        "--field",
        "reply_to_display_name",
        "--dry-run",
    ])
    assert args.field == ["global_growth_icon_url", "reply_to_display_name"]

    with pytest.raises(SystemExit):
        cli._build_parser().parse_args([
            "field-backfill",
            "--run-id",
            "synthetic-run",
            "--target-type",
            "thread",
            "--field",
            "role_name",
        ])


def test_cli_target_filters_keep_post_and_comment_ids_distinct():
    post = service.normalize_target_filters("post", tid=100, pid=200, fid=7)
    assert post.target_ids == (200,)
    assert post.parent_pid is None

    comment = service.normalize_target_filters("comment", tid=100, pid=200, cid=300, fid=7)
    assert comment.target_ids == (300,)
    assert comment.parent_pid == 200
    assert comment.tid == 100
    assert comment.fid == 7

    parent_scope = service.normalize_target_filters("comment", pid=200)
    assert parent_scope.target_ids is None
    assert parent_scope.parent_pid == 200

    with pytest.raises(ValueError, match="thread targets accept"):
        service.normalize_target_filters("thread", pid=200)
    with pytest.raises(ValueError, match="positive integer"):
        service.normalize_target_filters("comment", cid=(1 << 63))


class _FakeBudget:
    pass


class _FakeProvider:
    def __init__(self, results, *, has_manual_login_page=False):
        self.results = list(results)
        self.targets = []
        self.has_manual_login_page = has_manual_login_page
        self.closed = 0
        self.login_page_closed = 0

    async def collect(self, target):
        self.targets.append(target)
        return self.results.pop(0)

    async def close_manual_login_page(self):
        self.login_page_closed += 1

    async def close(self):
        self.closed += 1


@pytest.mark.asyncio
async def test_lease_one_web_task_forwards_only_enabled_plan_flags(monkeypatch):
    calls = []

    async def lease(_sessions, _run_id, _worker_id, **kwargs):
        calls.append(kwargs)
        return []

    monkeypatch.setattr(service, "lease_web_enrichment_tasks", lease)

    await service._lease_one_web_task(object(), ("synthetic-run",), "synthetic-worker")
    await service._lease_one_web_task(
        object(),
        ("synthetic-run",),
        "synthetic-worker",
        force_exhaustion_custom_plan=True,
        use_ip_only_index_guard=True,
    )

    assert calls == [
        {"limit": 1},
        {
            "limit": 1,
            "force_exhaustion_custom_plan": True,
            "use_ip_only_index_guard": True,
        },
    ]


@pytest.mark.asyncio
async def test_direct_drain_forwards_opt_in_plan_flags(monkeypatch):
    lease_kwargs = []

    async def no_lease(_sessions, _run_ids, _worker_id, **kwargs):
        lease_kwargs.append(kwargs)
        return None

    async def no_retry_delay(*_args, **_kwargs):
        return None

    async def no_status_counts(*_args, **_kwargs):
        return {}

    async def unresolved(*_args, **_kwargs):
        return 0

    monkeypatch.setattr(service, "_lease_one_web_task", no_lease)
    monkeypatch.setattr(service, "_next_retry_delay", no_retry_delay)
    monkeypatch.setattr(service, "_web_task_status_counts", no_status_counts)
    monkeypatch.setattr(service, "_count_unresolved_web_tasks", unresolved)

    await service.drain_pending_web_enrichment(
        object(),
        ("synthetic-run",),
        provider=_FakeProvider([]),
        wait_for_login=False,
        force_exhaustion_custom_plan=True,
        use_ip_only_index_guard=True,
    )

    assert lease_kwargs == [
        {
            "force_exhaustion_custom_plan": True,
            "use_ip_only_index_guard": True,
        }
    ]


@pytest.mark.asyncio
async def test_live_worker_passes_configured_plan_flags_to_live_and_final_drain(monkeypatch):
    stop_event = asyncio.Event()
    api_done_event = asyncio.Event()
    provider = _FakeProvider([])
    live_kwargs = []
    drain_kwargs = []

    async def no_lease(_sessions, _run_ids, _worker_id, **kwargs):
        live_kwargs.append(kwargs)
        api_done_event.set()
        return None

    async def drain(*_args, **kwargs):
        drain_kwargs.append(kwargs)
        return SimpleNamespace(
            collected_count=0,
            completed_count=0,
            partial_count=0,
            blocked_count=0,
            retryable_count=0,
            stopped_run_id=None,
            stopped_target_type=None,
            diagnostics={},
            unresolved_count=0,
            stopped_reason="queue_drained",
        )

    async def unresolved(*_args):
        return 0

    monkeypatch.setattr(service, "_lease_one_web_task", no_lease)
    monkeypatch.setattr(service, "drain_pending_web_enrichment", drain)
    monkeypatch.setattr(service, "_count_unresolved_web_tasks", unresolved)

    await service.run_live_web_fallback_worker(
        object(),
        lambda: ("synthetic-run",),
        stop_event=stop_event,
        api_done_event=api_done_event,
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(
            max_pages=1,
            max_expansions=1,
            timeout_seconds=30,
            force_exhaustion_custom_plan=True,
            use_ip_only_index_guard=True,
        ),
        provider_factory=lambda **_kwargs: provider,
    )

    expected = {
        "force_exhaustion_custom_plan": True,
        "use_ip_only_index_guard": True,
    }
    assert live_kwargs == [expected]
    assert {name: drain_kwargs[0][name] for name in expected} == expected
    assert provider.closed == 1


def _browser_result(
    status="ok",
    reason=None,
    *,
    candidates=(),
    field_outcomes=None,
    diagnostics=None,
    identity_verified=None,
):
    return SimpleNamespace(
        status=status,
        reason=reason,
        candidates=tuple(candidates),
        field_outcomes=field_outcomes or {},
        diagnostics=diagnostics or {"requests": 1, "budgeted_actions": 1, "observed_subresource_requests": 3},
        identity_verified=identity_verified,
    )


def _manual_gate_result(status, reason):
    return _browser_result(
        status,
        reason,
        diagnostics={"manual_gate_detected": True, "blocked_reason": reason},
    )


def test_manual_gate_requires_browser_evidence_and_a_retained_page():
    result = _browser_result("blocked", "security_verification")
    provider = SimpleNamespace(has_manual_login_page=True)

    assert service._is_manual_gate(result, provider) is False
    assert service._is_manual_gate(
        _browser_result(
            "blocked",
            "security_verification",
            diagnostics={"manual_gate_detected": False},
        ),
        provider,
    ) is False
    assert service._is_manual_gate(_manual_gate_result("blocked", "http_429"), provider) is False
    assert service._is_manual_gate(
        _manual_gate_result("blocked", "security_verification"),
        SimpleNamespace(has_manual_login_page=False),
    ) is False
    assert service._is_manual_gate(
        _manual_gate_result("blocked", "security_verification"), provider
    ) is True


@pytest.mark.asyncio
async def test_field_backfill_dry_run_has_no_provider_or_task_writes(monkeypatch, tmp_path):
    plan = _plan()
    calls = []

    async def enqueue(*_args, **kwargs):
        calls.append(kwargs)
        return _summary(plan, created=0)

    def fail_provider(**_kwargs):
        raise AssertionError("dry-run must not construct provider")

    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", enqueue)
    result = await service.run_field_backfill(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters(
            "comment", (plan.target_id,), tid=plan.tid, fid=plan.fid, parent_pid=plan.parent_post_pid
        ),
        dry_run=True,
        provider_factory=fail_provider,
    )

    assert result.planned_count == 1
    assert result.eligible_count == 1
    assert result.created_count == 0
    assert result.collected_count == 0
    assert calls == [
        {
            "target_type": "comment",
            "target_ids": (plan.target_id,),
            "tid": plan.tid,
            "fid": plan.fid,
            "parent_pid": plan.parent_post_pid,
            "limit": 5,
            "dry_run": True,
            "max_attempts": 3,
                "only_missing_fields": True,
                "pair_growth_fields": True,
        }
    ]


@pytest.mark.asyncio
async def test_pending_api_detail_never_constructs_browser_provider(monkeypatch):
    plan = _plan(status="pending_api_detail")

    async def enqueue(*_args, **_kwargs):
        return _summary(plan)

    def fail_provider(**_kwargs):
        raise AssertionError("API-incomplete scope must not reach provider")

    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", enqueue)
    monkeypatch.setattr(
        service,
        "lease_web_enrichment_tasks",
        lambda *_args, **_kwargs: pytest.fail("API-incomplete scope must not be leased"),
    )
    result = await service.run_field_backfill(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters(
            "comment", (plan.target_id,), tid=plan.tid, fid=plan.fid, parent_pid=plan.parent_post_pid
        ),
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=fail_provider,
    )
    assert result.pending_api_detail_count == 1
    assert result.collected_count == 0


@pytest.mark.asyncio
async def test_field_backfill_leases_only_planned_keys_and_preserves_comment_scope(monkeypatch):
    plan = _plan()
    calls = []
    provider = _FakeProvider([_browser_result()])
    completed = []

    async def enqueue(_sessions, _run_id, _fields, **kwargs):
        calls.append(("enqueue", kwargs))
        return _summary(plan)

    async def lease(_sessions, _run_id, _worker_id, **kwargs):
        calls.append(("lease", kwargs))
        if kwargs["task_keys"] == (plan.task_key,):
            return [SimpleNamespace(task_key=plan.task_key, lease_token="synthetic-token")]
        return []

    async def complete(_sessions, task_key, lease_token, candidates, **kwargs):
        completed.append((task_key, lease_token, candidates, kwargs))
        return SimpleNamespace(status="completed")

    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", enqueue)
    monkeypatch.setattr(service, "lease_web_enrichment_tasks", lease)
    monkeypatch.setattr(service, "_preflight_web_task", _ready_preflight)
    monkeypatch.setattr(service, "_complete_task", complete)
    filters = service.TargetFilters(
        "comment", (plan.target_id,), tid=plan.tid, fid=plan.fid, parent_pid=plan.parent_post_pid
    )
    result = await service.run_field_backfill(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        filters,
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    assert calls[0][1]["target_ids"] == (plan.target_id,)
    assert calls[0][1]["parent_pid"] == plan.parent_post_pid
    assert calls[1][1]["task_keys"] == (plan.task_key,)
    assert provider.targets[0].target_id == str(plan.target_id)
    assert provider.targets[0].cid == str(plan.target_id)
    assert provider.targets[0].parent_post_pid == str(plan.parent_post_pid)
    assert completed[0][3]["field_outcomes"]["ip_location_text"] == {
        "status": "not_tested",
        "reason": "not_observed_in_bounded_page",
    }
    assert result.completed_count == 1
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_blocked_429_stops_without_retrying_remaining_targets(monkeypatch):
    first = _plan("task-a")
    second = _plan("task-b")
    lease_calls = []
    failures = []
    provider = _FakeProvider([_browser_result("blocked", "http_429")])

    async def enqueue(*_args, **_kwargs):
        return _summary(first, second)

    async def lease(*_args, **kwargs):
        lease_calls.append(kwargs)
        return [SimpleNamespace(task_key=first.task_key, lease_token="synthetic-token")]

    async def fail(*_args, **kwargs):
        failures.append(kwargs)

    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", enqueue)
    monkeypatch.setattr(service, "lease_web_enrichment_tasks", lease)
    monkeypatch.setattr(service, "_preflight_web_task", _ready_preflight)
    monkeypatch.setattr(service, "_fail_task", fail)
    result = await service.run_field_backfill(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters("comment"),
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    assert len(lease_calls) == 1
    assert provider.targets
    assert failures[0]["status"] == "blocked"
    assert result.stopped_reason == "http_429"
    assert result.collected_count == 1


@pytest.mark.asyncio
async def test_security_verification_stays_blocked_without_manual_wait_flag(monkeypatch):
    plan = _plan()
    failures = []
    provider = _FakeProvider(
        [_browser_result("blocked", "security_verification")],
        has_manual_login_page=True,
    )

    async def enqueue(*_args, **_kwargs):
        return _summary(plan)

    async def lease(*_args, **_kwargs):
        return [SimpleNamespace(task_key=plan.task_key, lease_token="synthetic-token")]

    async def fail(*_args, **kwargs):
        failures.append(kwargs)

    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", enqueue)
    monkeypatch.setattr(service, "lease_web_enrichment_tasks", lease)
    monkeypatch.setattr(service, "_preflight_web_task", _ready_preflight)
    monkeypatch.setattr(service, "_fail_task", fail)
    result = await service.run_field_backfill(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters("comment"),
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    assert failures[0]["status"] == "blocked"
    assert failures[0]["reason_code"] == "security_verification"
    assert result.stopped_reason == "security_verification"
    assert provider.login_page_closed == 0
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_unverified_blocked_target_stops_field_backfill_before_next_target(monkeypatch):
    first, second = _plan("task-a"), _plan("task-b")
    leases = iter((first, second))
    lease_calls = []
    failures = []
    provider = _FakeProvider(
        [
            _browser_result(
                "blocked",
                "security_verification",
                diagnostics={"manual_gate_detected": False},
            ),
            _browser_result("ok"),
        ],
        has_manual_login_page=True,
    )

    async def enqueue(*_args, **_kwargs):
        return _summary(first, second)

    async def lease(*_args, **kwargs):
        lease_calls.append(kwargs)
        next_plan = next(leases, None)
        if next_plan is None:
            return []
        return [
            SimpleNamespace(
                task_key=next_plan.task_key,
                lease_token=f"{next_plan.task_key}-token",
                requested_fields=("ip_location_text",),
            )
        ]

    async def fail(*_args, **kwargs):
        failures.append(kwargs)

    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", enqueue)
    monkeypatch.setattr(service, "lease_web_enrichment_tasks", lease)
    monkeypatch.setattr(service, "_preflight_web_task", _ready_preflight)
    monkeypatch.setattr(service, "_fail_task", fail)
    result = await service.run_field_backfill(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters("comment"),
        browser_profile="/private/synthetic-profile",
        headed=True,
        wait_for_login=True,
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    assert len(lease_calls) == 1
    assert len(provider.targets) == 1
    assert failures[0]["status"] == "blocked"
    assert result.stopped_reason == "security_verification"
    assert provider.login_page_closed == 0
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_retryable_field_backfill_uses_persisted_retry_policy(monkeypatch):
    plan = _plan()
    failures = []
    lease_count = 0
    provider = _FakeProvider([_browser_result("timeout", "browser_task_timeout")])

    async def enqueue(*_args, **_kwargs):
        return _summary(plan)

    async def lease(*_args, **_kwargs):
        nonlocal lease_count
        lease_count += 1
        if lease_count == 1:
            return [SimpleNamespace(task_key=plan.task_key, lease_token="synthetic-token")]
        return []

    async def no_retry_delay(*_args, **_kwargs):
        return None

    async def fail(_sessions, _task_key, _lease_token, **kwargs):
        failures.append(kwargs)

    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", enqueue)
    monkeypatch.setattr(service, "lease_web_enrichment_tasks", lease)
    monkeypatch.setattr(service, "_preflight_web_task", _ready_preflight)
    monkeypatch.setattr(service, "_next_retry_delay", no_retry_delay)
    monkeypatch.setattr(service, "_fail_task", fail)
    result = await service.run_field_backfill(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters("comment"),
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    assert failures[0]["status"] == "failed_retryable"
    assert failures[0].get("retry_after") is None
    assert result.collected_count == 1
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_field_backfill_transport_reset_stops_before_next_target(monkeypatch):
    first, second = _plan("task-a"), _plan("task-b")
    lease_calls = []
    failures = []
    provider = _FakeProvider([_browser_result("failed_retryable", "transport_reset")])

    async def enqueue(*_args, **_kwargs):
        return _summary(first, second)

    async def lease(*_args, **kwargs):
        lease_calls.append(kwargs)
        return [
            SimpleNamespace(
                task_key=first.task_key,
                lease_token="synthetic-token",
                requested_fields=("ip_location_text",),
            )
        ]

    async def fail(*_args, **kwargs):
        failures.append(kwargs)

    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", enqueue)
    monkeypatch.setattr(service, "lease_web_enrichment_tasks", lease)
    monkeypatch.setattr(service, "_preflight_web_task", _ready_preflight)
    monkeypatch.setattr(service, "_fail_task", fail)
    result = await service.run_field_backfill(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters("comment"),
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    assert len(lease_calls) == 1
    assert len(provider.targets) == 1
    assert failures[0]["status"] == "failed_retryable"
    assert result.stopped_reason == "transport_reset"
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_durable_timeout_uses_persisted_retry_policy(monkeypatch):
    failures = []
    target = service._target_from_plan(_plan())
    lease = SimpleNamespace(
        task_key="synthetic-task",
        lease_token="synthetic-token",
        requested_fields=target.requested_fields,
    )
    result = SimpleNamespace(status="timeout", reason="browser_task_timeout", diagnostics={})

    class Provider:
        async def collect(self, requested_target):
            assert requested_target.requested_fields == target.requested_fields
            return result

    async def fail(_sessions, _task_key, _lease_token, **kwargs):
        failures.append(kwargs)
        return "failed_retryable"

    monkeypatch.setattr(service, "_target_from_lease", lambda _lease: target)
    monkeypatch.setattr(service, "_preflight_web_task", _ready_preflight)
    monkeypatch.setattr(service, "_fail_task", fail)
    status, observed = await service._process_durable_web_lease(object(), Provider(), lease)

    assert status == "failed_retryable"
    assert observed is result
    assert failures[0].get("retry_after") is None


@pytest.mark.asyncio
async def test_durable_transport_reset_stays_retryable_and_keeps_component_diagnostics(monkeypatch):
    failures = []
    target = service._target_from_plan(_plan())
    lease = SimpleNamespace(
        run_id="synthetic-run",
        task_key="synthetic-task",
        lease_token="synthetic-token",
        requested_fields=target.requested_fields,
    )

    class Provider:
        async def collect(self, _target):
            raise ConnectionResetError("synthetic reset")

    async def fail(_sessions, _task_key, _lease_token, **kwargs):
        failures.append(kwargs)
        return "failed_retryable"

    monkeypatch.setattr(service, "_target_from_lease", lambda _lease: target)
    monkeypatch.setattr(service, "_preflight_web_task", _ready_preflight)
    monkeypatch.setattr(service, "_fail_task", fail)

    status, result = await service._process_durable_web_lease(object(), Provider(), lease)

    assert status == "failed_retryable"
    assert result.reason == "transport_reset"
    assert failures[0]["status"] == "failed_retryable"
    assert failures[0]["reason_code"] == "transport_reset"
    assert failures[0]["diagnostics"]["transport_error_type"] == "ConnectionResetError"
    assert failures[0]["diagnostics"]["transport_component"] == "web_provider_collect"


@pytest.mark.asyncio
async def test_drain_waits_for_future_retry_then_finishes(monkeypatch):
    lease = SimpleNamespace(
        task_key="synthetic-task",
        lease_token="synthetic-token",
        requested_fields=("ip_location_text",),
    )
    leases = iter((lease, None, None))
    delays = iter((30, None))
    failures = []
    waits = []

    async def next_lease(*_args):
        return next(leases)

    async def fail(_sessions, _task_key, _lease_token, **kwargs):
        failures.append(kwargs)

    async def next_delay(*_args):
        return next(delays)

    async def record_sleep(delay):
        waits.append(delay)

    async def unresolved(*_args):
        return 0

    async def status_counts(*_args):
        return {"failed_retryable": 1}

    async def timeout(*_args):
        raise TimeoutError("synthetic browser timeout")

    monkeypatch.setattr(service, "_lease_one_web_task", next_lease)
    monkeypatch.setattr(service, "_process_durable_web_lease", timeout)
    monkeypatch.setattr(service, "_fail_task", fail)
    monkeypatch.setattr(service, "_next_retry_delay", next_delay)
    monkeypatch.setattr(service, "_count_unresolved_web_tasks", unresolved)
    monkeypatch.setattr(service, "_web_task_status_counts", status_counts)
    monkeypatch.setattr(service.asyncio, "sleep", record_sleep)
    summary = await service.drain_pending_web_enrichment(
        object(), ("synthetic-run",), provider=object(), wait_for_login=False
    )

    assert failures[0].get("retry_after") is None
    assert waits == [30]
    assert summary.collected_count == 1
    assert summary.stopped_reason == "queue_drained"


@pytest.mark.asyncio
async def test_drain_transport_reset_stops_before_leasing_another_target(monkeypatch):
    lease = SimpleNamespace(
        run_id="synthetic-run",
        target_type="comment",
        task_key="synthetic-task",
        lease_token="synthetic-token",
        requested_fields=("ip_location_text",),
    )
    lease_calls = 0

    async def next_lease(*_args):
        nonlocal lease_calls
        lease_calls += 1
        assert lease_calls == 1
        return lease

    async def process(*_args, **_kwargs):
        return "failed_retryable", _browser_result("failed_retryable", "transport_reset")

    async def unresolved(*_args):
        return 1

    monkeypatch.setattr(service, "_lease_one_web_task", next_lease)
    monkeypatch.setattr(service, "_process_durable_web_lease", process)
    monkeypatch.setattr(service, "_count_unresolved_web_tasks", unresolved)
    summary = await service.drain_pending_web_enrichment(
        object(), ("synthetic-run",), provider=object(), wait_for_login=False
    )

    assert lease_calls == 1
    assert summary.retryable_count == 1
    assert summary.stopped_reason == "transport_reset"
    assert summary.unresolved_count == 1


@pytest.mark.asyncio
async def test_live_worker_transport_reset_stops_web_without_draining(monkeypatch):
    stop_event = asyncio.Event()
    api_done_event = asyncio.Event()
    lease = SimpleNamespace(
        run_id="synthetic-run",
        target_type="comment",
        task_key="synthetic-task",
        lease_token="synthetic-token",
        requested_fields=("ip_location_text",),
    )
    lease_calls = 0
    drain_calls = []
    provider = _FakeProvider([])

    async def next_lease(*_args):
        nonlocal lease_calls
        lease_calls += 1
        assert lease_calls == 1
        return lease

    async def process(*_args, **_kwargs):
        api_done_event.set()
        return "failed_retryable", _browser_result("failed_retryable", "transport_reset")

    async def drain(*_args, **_kwargs):
        drain_calls.append(True)
        raise AssertionError("a transport reset must stop further WEB actions")

    async def unresolved(*_args):
        return 1

    monkeypatch.setattr(service, "_lease_one_web_task", next_lease)
    monkeypatch.setattr(service, "_process_durable_web_lease", process)
    monkeypatch.setattr(service, "drain_pending_web_enrichment", drain)
    monkeypatch.setattr(service, "_count_unresolved_web_tasks", unresolved)
    summary = await service.run_live_web_fallback_worker(
        object(),
        lambda: ("synthetic-run",),
        stop_event=stop_event,
        api_done_event=api_done_event,
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    assert lease_calls == 1
    assert drain_calls == []
    assert summary.retryable_count == 1
    assert summary.stopped_reason == "transport_reset"
    assert summary.unresolved_count == 1
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_live_worker_logs_bounded_queue_wait_state_without_starting_browser(
    monkeypatch, caplog
):
    import logging

    stop_event = asyncio.Event()
    provider = _FakeProvider([])
    status_count_calls = []

    async def no_lease(*_args):
        return None

    async def no_retry_delay(*_args):
        return None

    async def status_counts(_sessions, run_ids):
        status_count_calls.append(tuple(run_ids))
        return {"blocked": 3, "needs_login": 1}

    async def wait_then_stop(event, _timeout):
        event.set()

    async def unresolved(*_args):
        return 4

    monkeypatch.setattr(service, "_lease_one_web_task", no_lease)
    monkeypatch.setattr(service, "_next_retry_delay", no_retry_delay)
    monkeypatch.setattr(service, "_web_task_status_counts", status_counts)
    monkeypatch.setattr(service, "_wait_for_stop_or_timeout", wait_then_stop)
    monkeypatch.setattr(service, "_count_unresolved_web_tasks", unresolved)
    with caplog.at_level(logging.INFO, logger=service.__name__):
        summary = await service.run_live_web_fallback_worker(
            object(),
            lambda: ("synthetic-run",),
            stop_event=stop_event,
            browser_profile="/private/synthetic-profile",
            request_budget=_FakeBudget(),
            browser_config=SimpleNamespace(
                max_pages=1, max_expansions=1, timeout_seconds=30
            ),
            provider_factory=lambda **_kwargs: provider,
        )

    assert status_count_calls == [("synthetic-run",)]
    assert "statuses={'blocked': 3, 'needs_login': 1}" in caplog.text
    assert "browser_context_started=False" in caplog.text
    assert "reason=no_eligible_lease" in caplog.text
    assert summary.unresolved_count == 4
    assert summary.stopped_reason == "stop_requested"
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_live_worker_timeout_uses_persisted_retry_policy(monkeypatch):
    stop_event = asyncio.Event()
    lease = SimpleNamespace(
        run_id="synthetic-run",
        task_key="synthetic-task",
        lease_token="synthetic-token",
        requested_fields=("ip_location_text",),
    )
    failures = []
    provider = _FakeProvider([])

    async def next_lease(*_args):
        return lease

    async def timeout(*_args, stop_event):
        stop_event.set()
        raise TimeoutError("synthetic browser timeout")

    async def fail(_sessions, _task_key, _lease_token, **kwargs):
        failures.append(kwargs)

    async def drain(*_args, **_kwargs):
        return SimpleNamespace(
            collected_count=0,
            completed_count=0,
            partial_count=0,
            diagnostics={},
            unresolved_count=0,
            stopped_reason="queue_drained",
        )

    async def unresolved(*_args):
        return 0

    monkeypatch.setattr(service, "_lease_one_web_task", next_lease)
    monkeypatch.setattr(service, "_process_durable_web_lease", timeout)
    monkeypatch.setattr(service, "_fail_task", fail)
    monkeypatch.setattr(service, "drain_pending_web_enrichment", drain)
    monkeypatch.setattr(service, "_count_unresolved_web_tasks", unresolved)
    summary = await service.run_live_web_fallback_worker(
        object(),
        lambda: ("synthetic-run",),
        stop_event=stop_event,
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    assert failures[0].get("retry_after") is None
    assert summary.collected_count == 1
    assert summary.stopped_reason == "stop_requested"
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_live_worker_summary_reports_blocking_target_and_task_counts(monkeypatch):
    stop_event = asyncio.Event()
    lease = SimpleNamespace(
        run_id="synthetic-run",
        target_type="comment",
        task_key="synthetic-task",
        lease_token="synthetic-token",
        requested_fields=("ip_location_text",),
    )
    provider = _FakeProvider([])

    async def next_lease(*_args):
        return lease

    async def blocked(*_args, **_kwargs):
        return "blocked", _browser_result("blocked", "security_verification")

    async def unresolved(_sessions, _run_ids):
        return 4

    monkeypatch.setattr(service, "_lease_one_web_task", next_lease)
    monkeypatch.setattr(service, "_process_durable_web_lease", blocked)
    monkeypatch.setattr(service, "_count_unresolved_web_tasks", unresolved)
    summary = await service.run_live_web_fallback_worker(
        object(),
        lambda: ("synthetic-run",),
        stop_event=stop_event,
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    assert summary.stopped_reason == "security_verification"
    assert summary.stopped_run_id == "synthetic-run"
    assert summary.stopped_target_type == "comment"
    assert summary.completed_count == 0
    assert summary.retryable_count == 0
    assert summary.blocked_count == 1
    assert summary.unresolved_count == 4
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_manual_security_verification_releases_lease_and_retries_exact_task_once(monkeypatch):
    plan = _plan()
    lease_count = 0
    lease_live = False
    calls = []
    provider = _FakeProvider(
        [_manual_gate_result("blocked", "security_verification"), _browser_result()],
        has_manual_login_page=True,
    )

    async def enqueue(*_args, **_kwargs):
        return _summary(plan)

    async def lease(_sessions, _run, _worker, **kwargs):
        nonlocal lease_count, lease_live
        calls.append(("lease", kwargs["task_keys"]))
        lease_count += 1
        if lease_count <= 2:
            lease_live = True
            return [SimpleNamespace(task_key=plan.task_key, lease_token=f"token-{lease_count}")]
        return []

    async def fail(*_args, **_kwargs):
        nonlocal lease_live
        lease_live = False
        calls.append(("fail",))

    async def confirm(_provider, _timeout):
        assert lease_live is False
        calls.append(("confirm",))
        return True

    async def resume(_sessions, _run, **kwargs):
        assert kwargs["task_keys"] == (plan.task_key,)
        calls.append(("resume",))
        return 1

    async def complete(*_args, **_kwargs):
        nonlocal lease_live
        lease_live = False
        return SimpleNamespace(status="completed")

    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", enqueue)
    monkeypatch.setattr(service, "lease_web_enrichment_tasks", lease)
    monkeypatch.setattr(service, "_preflight_web_task", _ready_preflight)
    monkeypatch.setattr(service, "_fail_task", fail)
    monkeypatch.setattr(service, "resume_web_enrichment_tasks", resume)
    monkeypatch.setattr(service, "_complete_task", complete)
    result = await service.run_field_backfill(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters("comment"),
        browser_profile="/private/synthetic-profile",
        headed=True,
        wait_for_login=True,
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **kwargs: calls.append(("provider", kwargs["keep_login_page"])) or provider,
        login_confirmation=confirm,
    )

    assert ("provider", True) in calls
    assert calls.index(("fail",)) < calls.index(("confirm",)) < calls.index(("resume",))
    assert provider.login_page_closed == 1
    assert provider.closed == 1
    assert result.completed_count == 1
    assert result.collected_count == 2
    assert result.stopped_reason is None


@pytest.mark.asyncio
async def test_manual_security_verification_is_confirmed_at_most_once(monkeypatch):
    plan = _plan()
    lease_count = 0
    confirmations = []
    failures = []
    provider = _FakeProvider(
        [
            _manual_gate_result("blocked", "security_verification"),
            _manual_gate_result("blocked", "security_verification"),
        ],
        has_manual_login_page=True,
    )

    async def enqueue(*_args, **_kwargs):
        return _summary(plan)

    async def lease(*_args, **_kwargs):
        nonlocal lease_count
        lease_count += 1
        if lease_count <= 2:
            return [SimpleNamespace(task_key=plan.task_key, lease_token=f"token-{lease_count}")]
        return []

    async def fail(*_args, **kwargs):
        failures.append(kwargs)

    async def resume(*_args, **kwargs):
        assert kwargs["task_keys"] == (plan.task_key,)
        return 1

    async def confirm(_provider, _timeout):
        confirmations.append(True)
        return True

    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", enqueue)
    monkeypatch.setattr(service, "lease_web_enrichment_tasks", lease)
    monkeypatch.setattr(service, "_preflight_web_task", _ready_preflight)
    monkeypatch.setattr(service, "_fail_task", fail)
    monkeypatch.setattr(service, "resume_web_enrichment_tasks", resume)
    result = await service.run_field_backfill(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters("comment"),
        browser_profile="/private/synthetic-profile",
        headed=True,
        wait_for_login=True,
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
        login_confirmation=confirm,
    )

    assert len(confirmations) == 1
    assert len(failures) == 2
    assert all(failure["status"] == "blocked" for failure in failures)
    assert result.completed_count == 0
    assert result.stopped_reason == "manual_login_page_unavailable"
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_live_worker_reuses_one_headed_provider_to_drain_multiple_runs(monkeypatch):
    stop_event = asyncio.Event()
    api_done_event = asyncio.Event()
    provider = _FakeProvider([])
    provider_args = []
    lease_calls = []
    process_calls = []
    available = [
        SimpleNamespace(run_id="current-run", task_key="current-task"),
        SimpleNamespace(run_id="old-run", task_key="old-task"),
    ]

    def make_provider(**kwargs):
        provider_args.append(kwargs)
        return provider

    async def lease(_sessions, run_ids, _worker_id):
        lease_calls.append(tuple(run_ids))
        for index, lease in enumerate(available):
            if lease.run_id in run_ids:
                return available.pop(index)
        return None

    async def process(_sessions, current_provider, lease, *, stop_event):
        process_calls.append((current_provider, lease.run_id, lease.task_key))
        if lease.run_id == "old-run":
            api_done_event.set()
        return "completed", SimpleNamespace(status="ok", reason=None, diagnostics={})

    async def drain(*_args, **_kwargs):
        return SimpleNamespace(
            collected_count=0,
            completed_count=0,
            partial_count=0,
            diagnostics={},
            unresolved_count=0,
            stopped_reason="queue_drained",
        )

    async def no_unresolved(_sessions, _run_ids):
        return 0

    async def no_retry_delay(_sessions, _run_ids):
        return None

    monkeypatch.setattr(service, "_lease_one_web_task", lease)
    monkeypatch.setattr(service, "_process_durable_web_lease", process)
    monkeypatch.setattr(service, "_count_unresolved_web_tasks", no_unresolved)
    monkeypatch.setattr(service, "_next_retry_delay", no_retry_delay)
    monkeypatch.setattr(service, "drain_pending_web_enrichment", drain)

    summary = await service.run_live_web_fallback_worker(
        object(),
        lambda: ("current-run", "old-run"),
        stop_event=stop_event,
        api_done_event=api_done_event,
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=make_provider,
    )

    assert provider_args[0]["headed"] is True
    assert provider_args[0]["keep_login_page"] is True
    assert [call[1:] for call in process_calls] == [
        ("current-run", "current-task"),
        ("old-run", "old-task"),
    ]
    assert all(call[0] is provider for call in process_calls)
    assert lease_calls[-1] == ("current-run", "old-run")
    assert summary.run_ids == ("current-run", "old-run")
    assert summary.collected_count == 2
    assert summary.completed_count == 2
    assert summary.unresolved_count == 0
    assert summary.stopped_reason == "stop_requested_drained"
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_login_or_stop_cancellation_cleans_up_both_waiters():
    confirmation_started = asyncio.Event()
    confirmation_cancelled = asyncio.Event()

    class BlockingStopEvent:
        def __init__(self):
            self.started = asyncio.Event()
            self.cancelled = asyncio.Event()

        def is_set(self):
            return False

        async def wait(self):
            self.started.set()
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                self.cancelled.set()
                raise

    stop_event = BlockingStopEvent()

    async def confirm(_provider, _timeout):
        confirmation_started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            confirmation_cancelled.set()
            raise

    task = asyncio.create_task(
        service._confirm_login_or_stop(
            SimpleNamespace(),
            stop_event,
            confirmation=confirm,
        )
    )
    await asyncio.wait_for(
        asyncio.gather(confirmation_started.wait(), stop_event.started.wait()),
        timeout=1,
    )
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert confirmation_cancelled.is_set()
    assert stop_event.cancelled.is_set()


@pytest.mark.asyncio
async def test_web_audit_is_private_and_does_not_reconcile_or_enqueue(monkeypatch, tmp_path):
    import os

    plan = _plan()
    provider = _FakeProvider([_browser_result(identity_verified=True)])
    planner_calls = []

    async def planner(*_args, **_kwargs):
        planner_calls.append((_args, _kwargs))
        return (plan,)

    async def forbidden(*_args, **_kwargs):
        raise AssertionError("read-only web audit must not enqueue or reconcile")

    async def snapshot(*_args):
        return {
            "status": "found",
            "source_api": "synthetic.api",
            "observed_at": "2026-01-01T00:00:00+00:00",
            "fields": {
                "ip_location_text": {
                    "canonical_value": None,
                    "csv_value": "",
                    "api_missing_reason": "not_returned_by_source",
                    "field_source_metadata": None,
                }
            },
            "urls": {},
        }

    monkeypatch.setattr(service, "plan_web_enrichment_targets", planner)
    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", forbidden)
    monkeypatch.setattr(service, "_complete_task", forbidden)
    monkeypatch.setattr(service, "_fail_task", forbidden)
    monkeypatch.setattr(service, "_read_canonical_snapshot", snapshot)
    sessions = object()
    output = await service.run_web_audit(
        sessions,
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters(
            "comment", (plan.target_id,), tid=plan.tid, fid=plan.fid, parent_pid=plan.parent_post_pid
        ),
        output_dir=tmp_path / "reports",
        browser_profile="/private/synthetic-profile",
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["canonical_updated"] is False
    assert report["task_rows_written"] is False
    assert report["targets"][0]["target_id"] == str(plan.target_id)
    assert report["targets"][0]["fields"]["ip_location_text"]["field_outcome"]["status"] == "not_tested"
    assert report["targets"][0]["identity_verified"] is True
    assert report["targets"][0]["identity_status"] == "verified"
    assert planner_calls == [
        (
            (sessions, "synthetic-run", ("ip_location_text",)),
            {
                "target_type": "comment",
                "target_ids": (plan.target_id,),
                "tid": plan.tid,
                "fid": plan.fid,
                "parent_pid": plan.parent_post_pid,
                "limit": 1,
            },
        )
    ]
    if os.name != "nt":
        assert S_IMODE(output.parent.stat().st_mode) == 0o700
        assert S_IMODE(output.stat().st_mode) == 0o600
    assert provider.closed == 1


def test_browser_configuration_error_prints_fixed_optional_install_help(monkeypatch, capsys):
    from src.research.web_fallback.browser import BrowserProviderConfigurationError

    async def fail(_args):
        raise BrowserProviderConfigurationError("must never be printed")

    monkeypatch.setattr(cli, "_run_field_backfill_cli", fail)
    result = cli.main([
        "field-backfill",
        "--run-id",
        "synthetic-run",
        "--target-type",
        "thread",
        "--tid",
        "123",
        "--field",
        "ip_location_text",
    ])
    captured = capsys.readouterr()

    assert result == 2
    assert "uv sync --group login" in captured.err
    assert "uv run playwright install chromium" in captured.err
    assert "must never be printed" not in captured.err


@pytest.mark.parametrize(
    ("plan_status", "gate_result"),
    [
        ("pending_web", _manual_gate_result("needs_login", "official_verification")),
        ("blocked", _manual_gate_result("blocked", "security_verification")),
    ],
)
@pytest.mark.asyncio
async def test_web_audit_confirms_manual_gate_and_retries_target_once_without_task_writes(
    monkeypatch, tmp_path, plan_status, gate_result
):
    plan = _plan(status=plan_status)
    filters = service.TargetFilters(
        "comment",
        (plan.target_id,),
        tid=plan.tid,
        fid=plan.fid,
        parent_pid=plan.parent_post_pid,
    )
    provider = _FakeProvider(
        [gate_result, _browser_result(identity_verified=True)],
        has_manual_login_page=True,
    )
    confirmations = []

    async def planner(*_args, **_kwargs):
        return (plan,)

    async def snapshot(*_args):
        return {"status": "found", "fields": {}, "urls": {}}

    async def forbidden(*_args, **_kwargs):
        raise AssertionError("read-only audit cannot write task or observation data")

    async def confirm(current_provider, timeout_seconds):
        confirmations.append((current_provider, timeout_seconds))
        return True

    monkeypatch.setattr(service, "plan_web_enrichment_targets", planner)
    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", forbidden)
    monkeypatch.setattr(service, "lease_web_enrichment_tasks", forbidden)
    monkeypatch.setattr(service, "resume_web_enrichment_tasks", forbidden)
    monkeypatch.setattr(service, "_complete_task", forbidden)
    monkeypatch.setattr(service, "_fail_task", forbidden)
    monkeypatch.setattr(service, "_read_canonical_snapshot", snapshot)
    output = await service.run_web_audit(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        filters,
        output_dir=tmp_path / "reports",
        browser_profile="/private/synthetic-profile",
        headed=True,
        wait_for_login=True,
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **kwargs: (
            provider if kwargs["keep_login_page"] else pytest.fail("login page not retained")
        ),
        login_confirmation=confirm,
    )

    report = json.loads(output.read_text(encoding="utf-8"))
    assert len(provider.targets) == 2
    assert len(confirmations) == 1
    assert provider.login_page_closed == 1
    assert provider.closed == 1
    assert report["targets"][0]["manual_login_status"] == "confirmed_retry_once"
    assert report["targets"][0]["status"] == "ok"
    assert report["targets"][0]["identity_verified"] is True
    assert report["canonical_updated"] is False
    assert report["task_rows_written"] is False


@pytest.mark.parametrize("wait_for_login", [False, True])
@pytest.mark.asyncio
async def test_web_audit_does_not_collect_unscoped_blocked_target(monkeypatch, tmp_path, wait_for_login):
    plan = _plan(status="blocked")

    async def planner(*_args, **_kwargs):
        return (plan,)

    async def snapshot(*_args):
        return {"status": "found", "fields": {}, "urls": {}}

    async def should_not_open_browser(**_kwargs):
        pytest.fail("blocked manual verification requires a precise target filter")

    monkeypatch.setattr(service, "plan_web_enrichment_targets", planner)
    monkeypatch.setattr(service, "_read_canonical_snapshot", snapshot)
    output = await service.run_web_audit(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters("comment"),
        output_dir=tmp_path / "reports",
        browser_profile="/private/synthetic-profile",
        headed=wait_for_login,
        wait_for_login=wait_for_login,
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=should_not_open_browser,
    )

    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["targets"][0]["status"] == "blocked"
    assert report["task_rows_written"] is False


@pytest.mark.asyncio
async def test_web_audit_login_timeout_writes_only_report_and_closes_provider(monkeypatch, tmp_path):
    plan = _plan()
    provider = _FakeProvider(
        [_manual_gate_result("needs_login", "official_verification")],
        has_manual_login_page=True,
    )

    async def planner(*_args, **_kwargs):
        return (plan,)

    async def snapshot(*_args):
        return {"status": "found", "fields": {}, "urls": {}}

    async def forbidden(*_args, **_kwargs):
        raise AssertionError("read-only audit timeout cannot write task data")

    async def timed_out(*_args, **_kwargs):
        raise TimeoutError

    monkeypatch.setattr(service, "plan_web_enrichment_targets", planner)
    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", forbidden)
    monkeypatch.setattr(service, "_complete_task", forbidden)
    monkeypatch.setattr(service, "_fail_task", forbidden)
    monkeypatch.setattr(service, "_confirm_manual_login", timed_out)
    monkeypatch.setattr(service, "_read_canonical_snapshot", snapshot)
    output = await service.run_web_audit(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters("comment"),
        output_dir=tmp_path / "reports",
        browser_profile="/private/synthetic-profile",
        headed=True,
        wait_for_login=True,
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
    )

    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["targets"][0]["manual_login_status"] == "timed_out"
    assert report["targets"][0]["status"] == "needs_login"
    assert len(provider.targets) == 1
    assert provider.login_page_closed == 0
    assert provider.closed == 1


@pytest.mark.asyncio
async def test_web_audit_login_cancellation_closes_provider_without_report_or_writes(monkeypatch, tmp_path):
    plan = _plan()
    provider = _FakeProvider(
        [_manual_gate_result("needs_login", "official_verification")],
        has_manual_login_page=True,
    )
    confirmation_started = asyncio.Event()

    async def planner(*_args, **_kwargs):
        return (plan,)

    async def snapshot(*_args):
        return {"status": "found", "fields": {}, "urls": {}}

    async def forbidden(*_args, **_kwargs):
        raise AssertionError("read-only audit cancellation cannot write task data")

    async def confirm(_provider, _timeout_seconds):
        confirmation_started.set()
        await asyncio.Future()

    monkeypatch.setattr(service, "plan_web_enrichment_targets", planner)
    monkeypatch.setattr(service, "enqueue_web_enrichment_tasks", forbidden)
    monkeypatch.setattr(service, "_complete_task", forbidden)
    monkeypatch.setattr(service, "_fail_task", forbidden)
    monkeypatch.setattr(service, "_read_canonical_snapshot", snapshot)
    task = asyncio.create_task(
        service.run_web_audit(
            object(),
            "synthetic-run",
            ("ip_location_text",),
            service.TargetFilters("comment"),
            output_dir=tmp_path / "reports",
            browser_profile="/private/synthetic-profile",
            headed=True,
            wait_for_login=True,
            request_budget=_FakeBudget(),
            browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
            provider_factory=lambda **_kwargs: provider,
            login_confirmation=confirm,
        )
    )
    await asyncio.wait_for(confirmation_started.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert provider.closed == 1
    assert not list((tmp_path / "reports").glob("*.json"))


@pytest.mark.asyncio
async def test_web_audit_never_retries_429(monkeypatch, tmp_path):
    plan = _plan()
    provider = _FakeProvider(
        [_browser_result("blocked", "http_429")],
        has_manual_login_page=True,
    )

    async def planner(*_args, **_kwargs):
        return (plan,)

    async def snapshot(*_args):
        return {"status": "found", "fields": {}, "urls": {}}

    async def confirm(*_args):
        pytest.fail("429 must never enter manual-login resume")

    monkeypatch.setattr(service, "plan_web_enrichment_targets", planner)
    monkeypatch.setattr(service, "_read_canonical_snapshot", snapshot)
    output = await service.run_web_audit(
        object(),
        "synthetic-run",
        ("ip_location_text",),
        service.TargetFilters("comment"),
        output_dir=tmp_path / "reports",
        browser_profile="/private/synthetic-profile",
        headed=True,
        wait_for_login=True,
        request_budget=_FakeBudget(),
        browser_config=SimpleNamespace(max_pages=1, max_expansions=1, timeout_seconds=30),
        provider_factory=lambda **_kwargs: provider,
        login_confirmation=confirm,
    )

    report = json.loads(output.read_text(encoding="utf-8"))
    assert len(provider.targets) == 1
    assert "manual_login_status" not in report["targets"][0]
    assert report["targets"][0]["reason"] == "http_429"


def test_web_audit_does_not_treat_legacy_bawu_false_as_a_known_zero():
    result = service._audit_field_comparisons(
        ("is_bawu",),
        {
            "fields": {
                "is_bawu": {
                    "canonical_value": False,
                    "csv_value": "False",
                    "api_missing_reason": None,
                    "field_source_metadata": None,
                }
            }
        },
        (),
        {},
    )

    assert result["is_bawu"]["database_value_status"] == "unknown_zero"
    assert result["is_bawu"]["conflict_with_known_database_value"] is False


@pytest.mark.asyncio
async def test_terminal_confirmation_removes_reader_on_timeout_and_cancel(monkeypatch):
    import os

    if os.name == "nt":
        pytest.skip("the add_reader cleanup path is not used for Windows consoles")

    read_fd, write_fd = os.pipe()

    @dataclass
    class FakeInput:
        descriptor: int

        def fileno(self):
            return self.descriptor

    try:
        loop = asyncio.get_running_loop()
        assert await service._wait_for_terminal_enter(0.01, stream=FakeInput(read_fd)) is False
        assert loop.remove_reader(read_fd) is False
        task = asyncio.create_task(service._wait_for_terminal_enter(5, stream=FakeInput(read_fd)))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert loop.remove_reader(read_fd) is False
        os.write(write_fd, b"x")
    finally:
        os.close(read_fd)
        os.close(write_fd)


@pytest.mark.asyncio
async def test_windows_terminal_confirmation_polls_tty_without_reader_or_thread(monkeypatch):
    import os

    @dataclass
    class FakeInput:
        tty: bool

        def isatty(self):
            return self.tty

    monkeypatch.setattr(os, "name", "nt")
    checks = iter((False, True))
    monkeypatch.setattr(service, "_windows_console_enter_pressed", lambda: next(checks))

    assert await service._wait_for_terminal_enter(1, stream=FakeInput(True)) is True
    assert await service._wait_for_terminal_enter(0.01, stream=FakeInput(False)) is False


@pytest.mark.asyncio
async def test_windows_terminal_confirmation_times_out_and_cancels_without_background_reader(monkeypatch):
    import os

    @dataclass
    class FakeInput:
        def isatty(self):
            return True

    monkeypatch.setattr(os, "name", "nt")
    monkeypatch.setattr(service, "_windows_console_enter_pressed", lambda: False)

    assert await service._wait_for_terminal_enter(0.01, stream=FakeInput()) is False
    task = asyncio.create_task(service._wait_for_terminal_enter(5, stream=FakeInput()))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
