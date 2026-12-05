"""Bounded Playwright provider for natural Tieba page interactions."""

from __future__ import annotations

import asyncio
import contextvars
import gc
import logging
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode, urlparse

if TYPE_CHECKING:
    from collections.abc import Sequence

from .dom import (
    DOMExtractionResult,
    extract_comment_author_growth,
    extract_dom_candidates,
    target_dom_structure_ready,
)
from .identity import ImmutableRequestContext, ObservationCandidate, Target, make_request_context
from .network import (
    NESTED_FLOOR_PATH,
    PAGE_PC_PATH,
    USER_CARD_PATH,
    NetworkExtractionResult,
    extract_from_parent_snapshot,
    extract_nested_floor,
    extract_page_pc_comment,
    extract_page_pc_post,
    extract_page_pc_thread_counts,
    verify_parent_nested_floor_page,
    verify_parent_snapshot,
)

_CALLBACK_CLEANUP_TIMEOUT_SECONDS = 0.05
_PARENT_SNAPSHOT_TTL_SECONDS = 30.0
_PARENT_SNAPSHOT_MAX_TARGETS = 8
_DEFAULT_BROWSER_RECYCLE_MAX_PAGES = 1000
_DEFAULT_BROWSER_RECYCLE_MAX_SECONDS = 7200.0
_BLOCKED_RESOURCE_TYPES = frozenset(
    {"image", "media", "font", "ping", "beacon", "cspviolationreport"}
)
_BLOCKED_ANALYTICS_HOSTS = frozenset(
    {
        "hm.baidu.com",
        "pos.baidu.com",
        "eclick.baidu.com",
        "cpro.baidustatic.com",
        "als.baidu.com",
        "sp0.baidu.com",
        "nsclick.baidu.com",
    }
)
_TRANSPORT_ERRORS = (ConnectionResetError, BrokenPipeError, EOFError, asyncio.IncompleteReadError)
_BROWSER_CLOSED_ERROR_MARKERS = (
    "target page, context or browser has been closed",
    "browser has been closed",
    "context has been closed",
    "browser closed",
    "connection closed while reading from the driver",
)
logger = logging.getLogger(__name__)
_COMMENT_GROWTH_HYDRATION_WAIT_SECONDS = 2.0
_COMMENT_GROWTH_HYDRATION_POLL_SECONDS = 0.05
_MAX_COMMENT_GROWTH_HOVERS = 3
_COMMENT_SELECTOR_STABLE_SECONDS = 2.5
_COMMENT_SELECTOR_STABLE_SAMPLES = 3
_THREAD_NETWORK_READY_STABLE_SECONDS = 0.5
_DELETED_THREAD_PAGE_MARKERS = (
    "帖子可能已被删除",
    "很抱歉，该贴已被删除",
    "该贴已被删除",
    "贴子已被删除",
    "抱歉，您访问的贴子被隐藏",
    "很抱歉，您访问的贴子不存在",
)
_LIVE_CONTENT_OWNER_MARKERS = ("pb-comment-item", "l_post", "image-text")
_PAGE_READINESS_DIAGNOSTIC_TIMEOUT_SECONDS = 0.75
_PAGE_READINESS_DIAGNOSTIC_GRACE_SECONDS = 1.0
_PAGE_READINESS_BLOCK_NOTICE_TIMEOUT_SECONDS = 0.2

_THREAD_READINESS_SELECTORS = (
    ("first_floor_interactive", ".pc-pb-first-floor-interactive"),
    ("image_text_owner", ".image-text"),
    ("pb_content_wrap", ".pb-content-wrap"),
    ("richtext_item", ".richtext-item"),
    ("l_post", ".l_post"),
    ("data_field", "[data-field]"),
    ("data_pid", "[data-pid]"),
    ("identity", "[tid][fid][index]"),
)
_POST_READINESS_SELECTORS = (
    ("comment_owner", ".pb-comment-item[data-id]"),
    ("l_post", ".l_post"),
    ("data_field", "[data-field]"),
    ("data_pid", "[data-pid]"),
)
_COMMENT_READINESS_SELECTORS = (
    ("comment_owner", ".pb-comment-item[data-id]"),
    ("comment_content", ".comment-content"),
    ("lzl_wrapper", ".lzl-wrapper"),
    ("show_more_lzl", ".show-more-lzl"),
    ("nested_owner", ".pb-lzl-item"),
)
_PAGE_READINESS_DIAGNOSTIC_SCRIPT = """(selectors) => {
  const visible = (node) => {
    const rect = node.getBoundingClientRect();
    const style = getComputedStyle(node);
    return rect.width > 0 && rect.height > 0 && style.display !== 'none' && style.visibility !== 'hidden';
  };
  const counts = {};
  for (const [key, selector] of selectors) {
    const nodes = Array.from(document.querySelectorAll(selector));
    counts[key] = {count: nodes.length, visible: nodes.filter(visible).length};
  }
  return {readyState: document.readyState, selectors: counts};
}"""

_COMMENT_SELECTOR_STABILITY_SCRIPT = """() => {
  const visible = (node) => {
    const rect = node.getBoundingClientRect();
    const style = getComputedStyle(node);
    return rect.width > 0 && rect.height > 0 && style.display !== 'none' && style.visibility !== 'hidden';
  };
  const owners = Array.from(document.querySelectorAll('.pb-comment-item'));
  return {readyState: document.readyState, visibleOwnerCount: owners.filter(visible).length};
}"""

_COMMENT_GROWTH_HOVER_POINTS_SCRIPT = r"""({parentPid, portrait, limit}) => {
  const parent = Array.from(document.querySelectorAll('.pb-comment-item[data-id]'))
    .find((node) => node.getAttribute('data-id') === String(parentPid));
  if (!parent) return [];
  const contents = Array.from(parent.children).filter((node) => node.classList.contains('comment-content'));
  if (contents.length !== 1) return [];
  let wrappers = Array.from(contents[0].children).filter((node) => node.classList.contains('lzl-wrapper'));
  if (!wrappers.length) {
    wrappers = Array.from(parent.children).filter((node) => node.classList.contains('lzl-wrapper'));
  }
  if (wrappers.length !== 1) return [];
  const owners = Array.from(wrappers[0].children).filter((node) => node.classList.contains('pb-lzl-item'));
  const boundary = '.pb-comment-item, .pb-lzl-item';
  const ownedBy = (node, owner) => {
    let current = node.parentElement;
    while (current && current !== owner) {
      if (current.matches(boundary)) return false;
      current = current.parentElement;
    }
    return current === owner;
  };
  const points = [];
  for (const owner of owners) {
    const headers = Array.from(owner.querySelectorAll('.head-line.user-info'))
      .filter((header) => ownedBy(header, owner));
    if (headers.length !== 1) continue;
    for (const header of headers) {
      const nameInfos = Array.from(header.querySelectorAll('.name-info'));
      if (nameInfos.length !== 1) continue;
      const links = Array.from(nameInfos[0].querySelectorAll('a.head-name[href]'));
      if (links.length !== 1) continue;
      let portraitId = null;
      try {
        const profile = new URL(links[0].href, location.href);
        const ids = profile.searchParams.getAll('id');
        if (profile.protocol !== 'https:' || profile.hostname.toLowerCase() !== 'tieba.baidu.com'
            || profile.pathname.replace(/\/$/, '') !== '/home/main' || ids.length !== 1
            || !ids[0] || /^[0-9]+$/.test(ids[0])) continue;
        portraitId = ids[0];
      } catch (_) {
        continue;
      }
      if (portraitId !== portrait) continue;
      const icons = Array.from(header.querySelectorAll('.icon_tshows'))
        .filter((icon) => ownedBy(icon, header));
      for (const icon of icons) {
        const refs = icon.classList.contains('tooltip__reference')
          ? [icon]
          : Array.from(icon.querySelectorAll('.tooltip__reference'))
            .filter((ref) => ownedBy(ref, header));
        for (const ref of refs) {
          if (ref.closest('.icon_tshows') !== icon) continue;
          const rect = ref.getBoundingClientRect();
          if (rect.width > 0 && rect.height > 0) {
            points.push({x: rect.left + rect.width / 2, y: rect.top + rect.height / 2});
            if (points.length >= limit) return points;
          }
        }
      }
    }
  }
  return points;
}"""


@dataclass(frozen=True)
class BrowserRunResult:
    status: str
    reason: str | None
    candidates: tuple[ObservationCandidate, ...]
    diagnostics: dict[str, Any]
    field_outcomes: dict[str, dict[str, str]] = field(default_factory=dict)
    identity_verified: bool = False
    identity_methods: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _CachedPostPage:
    page: Any
    tid: str
    page_url: str
    request_context: ImmutableRequestContext
    response_text: str
    response_status: int


@dataclass(slots=True)
class _CachedParentSnapshot:
    run_id: str | None
    group_key: tuple[str | None, str, str, int, int]
    snapshots: list[Any]
    cached_at: float
    target_count: int = 1
    missed_target_ids: set[str] = field(default_factory=set)
    growth_missed_target_ids: set[str] = field(default_factory=set)
    exhausted: bool = False
    exhausted_reason: str | None = None
    page_url: str | None = None
    dom_html: str | None = None


def _snapshot_dedup_key(snapshot: Any) -> tuple[str, str, str | None, str]:
    return (
        snapshot.source_path,
        snapshot.request_context.request_url,
        snapshot.request_context.request_offset,
        snapshot.response_text,
    )


def _parent_snapshot_group_key(target: Target) -> tuple[str | None, str, str, int, int]:
    if target.scope_generation is None or target.parent_scope_generation is None:
        raise ValueError("parent snapshot reuse requires both scope generations")
    return (
        str(target.fid) if target.fid is not None else None,
        str(target.tid),
        str(target.parent_post_pid),
        target.scope_generation,
        target.parent_scope_generation,
    )


class BrowserProviderConfigurationError(RuntimeError):
    """The provider lacks an explicit isolated profile or request budget."""


class PlaywrightWebFallbackProvider:
    """Collect from a dedicated profile or an injected context, one task at a time."""

    def __init__(
        self,
        *,
        budget: Any,
        profile_dir: str | Path | None = None,
        context: Any | None = None,
        max_expansions: int = 1,
        timeout_seconds: float = 30.0,
        max_pages: int = 1,
        headless: bool = True,
        keep_login_page: bool = False,
        on_blocked: Any | None = None,
        playwright_factory: Any | None = None,
        reuse_parent_snapshots: bool = False,
        parent_snapshot_ttl_seconds: float = _PARENT_SNAPSHOT_TTL_SECONDS,
        parent_snapshot_max_targets: int = _PARENT_SNAPSHOT_MAX_TARGETS,
        block_nonessential_resources: bool = False,
        browser_recycle_max_pages: int = _DEFAULT_BROWSER_RECYCLE_MAX_PAGES,
        browser_recycle_max_seconds: float = _DEFAULT_BROWSER_RECYCLE_MAX_SECONDS,
    ) -> None:
        if budget is None or not hasattr(budget, "__aenter__"):
            raise BrowserProviderConfigurationError("an async request budget is required")
        if context is None and profile_dir is None:
            raise BrowserProviderConfigurationError(
                "an explicit isolated profile_dir or Playwright context is required"
            )
        if not isinstance(max_expansions, int) or isinstance(max_expansions, bool) or max_expansions < 0:
            raise ValueError("max_expansions must be a non-negative integer")
        if not isinstance(max_pages, int) or isinstance(max_pages, bool) or max_pages < 1:
            raise ValueError("max_pages must be a positive integer")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if not isinstance(headless, bool) or not isinstance(keep_login_page, bool):
            raise ValueError("headless and keep_login_page must be booleans")
        if not isinstance(reuse_parent_snapshots, bool):
            raise ValueError("reuse_parent_snapshots must be a boolean")
        if (
            isinstance(parent_snapshot_ttl_seconds, bool)
            or not isinstance(parent_snapshot_ttl_seconds, (int, float))
            or parent_snapshot_ttl_seconds <= 0
        ):
            raise ValueError("parent_snapshot_ttl_seconds must be positive")
        if (
            isinstance(parent_snapshot_max_targets, bool)
            or not isinstance(parent_snapshot_max_targets, int)
            or parent_snapshot_max_targets < 1
        ):
            raise ValueError("parent_snapshot_max_targets must be a positive integer")
        if not isinstance(block_nonessential_resources, bool):
            raise ValueError("block_nonessential_resources must be a boolean")
        if (
            isinstance(browser_recycle_max_pages, bool)
            or not isinstance(browser_recycle_max_pages, int)
            or browser_recycle_max_pages < 0
        ):
            raise ValueError("browser_recycle_max_pages must be a non-negative integer")
        if (
            isinstance(browser_recycle_max_seconds, bool)
            or not isinstance(browser_recycle_max_seconds, (int, float))
            or browser_recycle_max_seconds < 0
        ):
            raise ValueError("browser_recycle_max_seconds must be non-negative")
        if keep_login_page and headless:
            raise BrowserProviderConfigurationError("keep_login_page requires headless=False")
        if profile_dir is not None:
            _reject_default_chrome_profile(Path(profile_dir))
        self.budget = budget
        self.profile_dir = Path(profile_dir) if profile_dir is not None else None
        self._external_context = context
        self._context = context
        self._owned_context = False
        self._route_installed = False
        self._playwright_factory = playwright_factory
        self._manager = None
        self._playwright = None
        self._max_expansions = max_expansions
        self._timeout_seconds = timeout_seconds
        self._max_pages = max_pages
        self._headless = headless
        self._keep_login_page = keep_login_page
        self._reuse_parent_snapshots = reuse_parent_snapshots
        self._parent_snapshot_ttl_seconds = float(parent_snapshot_ttl_seconds)
        self._parent_snapshot_max_targets = parent_snapshot_max_targets
        self._block_nonessential_resources = block_nonessential_resources
        self._browser_recycle_max_pages = browser_recycle_max_pages
        self._browser_recycle_max_seconds = float(browser_recycle_max_seconds)
        self._pages_opened_since_launch = 0
        self._context_launched_at: float | None = None
        self._on_blocked = on_blocked
        self._target_semaphore = asyncio.Semaphore(1)
        self._closed = False
        self._manual_login_page = None
        self._cached_post_page: _CachedPostPage | None = None
        self._cached_parent_snapshot: _CachedParentSnapshot | None = None
        self._run_scope_id: str | None = None
        self._active_collect_task: asyncio.Task | None = None
        self._close_task: asyncio.Task | None = None
        self._close_deferred = False
        self._collect_timeout = contextvars.ContextVar(
            f"web_fallback_timeout_{id(self)}", default=None
        )
        self._callback_context = contextvars.ContextVar(
            f"web_fallback_callback_{id(self)}", default=False
        )

    @property
    def has_manual_login_page(self) -> bool:
        return self._manual_login_page is not None

    @property
    def browser_started(self) -> bool:
        return self._context is not None

    def set_run_scope(self, run_id: str) -> None:
        if self._run_scope_id != run_id:
            self._cached_parent_snapshot = None
            self._run_scope_id = run_id

    async def collect(self, target: Target) -> BrowserRunResult:
        """Visit at most max_pages and naturally trigger bounded expansions."""
        if self._closed:
            raise RuntimeError("provider is closed")
        state: dict[str, Any] = {
            "requests": 0,
            "budgeted_actions": 0,
            "observed_subresource_requests": 0,
            "nested_floor_requests": 0,
            "page_pc_requests": 0,
            "verified_page_pc_response_pages": [],
            "user_card_requests": 0,
            "pages": 0,
            "page_cache_hits": 0,
            "parent_snapshot_hits": 0,
            "parent_snapshot_misses": 0,
            "post_owner_scrolls": 0,
            "growth_hover_attempts": 0,
            "expansions": 0,
            "user_card_status": "NOT_TESTED",
            "user_card_reason": None,
            "blocked_reason": None,
            "block_callback_notified": False,
        }
        deadline = asyncio.get_running_loop().time() + self._timeout_seconds
        worker = asyncio.create_task(self._collect_worker(target, state, deadline))
        try:
            result = await asyncio.shield(worker)
        except asyncio.CancelledError:
            worker.cancel()
            await _await_cleanup(asyncio.create_task(asyncio.wait({worker})))
            await self._finish_deferred_close()
            raise
        await self._finish_deferred_close()
        return result

    async def _collect_worker(
        self, target: Target, state: dict[str, Any], deadline: float
    ) -> BrowserRunResult:
        timeout_scope = asyncio.timeout(self._timeout_seconds)
        timeout_token = self._collect_timeout.set(timeout_scope)
        try:
            async with timeout_scope:
                async with self._target_semaphore:
                    if self._closed:
                        raise RuntimeError("provider is closed")
                    if self.has_manual_login_page:
                        raise BrowserProviderConfigurationError(
                            "close the retained login page before collecting another target"
                        )
                    current_task = asyncio.current_task()
                    self._active_collect_task = current_task
                    try:
                        return await self._collect(target, state, deadline)
                    finally:
                        if self._active_collect_task is current_task:
                            self._active_collect_task = None
        except TimeoutError:
            self._cached_parent_snapshot = None
            if state.get("blocked_reason") == "http_429":
                return BrowserRunResult("blocked", "http_429", (), dict(state))
            return BrowserRunResult("timeout", "browser_task_timeout", (), dict(state))
        except _TRANSPORT_ERRORS as error:
            self._cached_parent_snapshot = None
            if state.get("blocked_reason") == "http_429":
                _record_transport_error(state, error, "browser_worker_cleanup")
                return BrowserRunResult("blocked", "http_429", (), dict(state))
            if not state.get("transport_error_type"):
                _record_transport_error(state, error, "browser_worker_cleanup")
            return BrowserRunResult("failed_retryable", "transport_reset", (), dict(state))
        except Exception as error:
            if not _is_browser_closed_error(error):
                raise
            self._cached_parent_snapshot = None
            if not state.get("transport_error_type"):
                _record_transport_error(state, error, "browser_worker_cleanup")
            if self._owned_context:
                await self._reset_dead_context()
            return BrowserRunResult("failed_retryable", "browser_context_closed", (), dict(state))
        finally:
            self._collect_timeout.reset(timeout_token)

    async def _finish_deferred_close(self) -> None:
        if not self._close_deferred:
            return
        self._close_deferred = False
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close_resources())
        await _await_cleanup(self._close_task)

    async def _open_target_page(
        self, target: Target, state: dict[str, Any]
    ) -> tuple[Any, _CachedPostPage | None, bool, BrowserRunResult | None]:
        for attempt in range(2):
            try:
                state["operation_phase"] = "browser_context_start"
                context = await self._ensure_context()
                cached_page = self._cached_post_page
                reuse_page = (
                    target.target_type in {"thread", "post"}
                    and cached_page is not None
                    and cached_page.tid == target.tid
                )
                if reuse_page and cached_page is not None:
                    is_closed = getattr(cached_page.page, "is_closed", None)
                    if callable(is_closed) and is_closed():
                        self._cached_post_page = None
                        cached_page = None
                        reuse_page = False
                if not reuse_page and self._should_recycle_owned_context():
                    age_seconds = (
                        0.0
                        if self._context_launched_at is None
                        else max(0.0, time.monotonic() - self._context_launched_at)
                    )
                    logger.info(
                        "Recycling owned Playwright browser and driver to bound memory "
                        "(pages_opened=%d, age_seconds=%.1f)",
                        self._pages_opened_since_launch,
                        age_seconds,
                    )
                    state["browser_recycles"] = state.get("browser_recycles", 0) + 1
                    await self._reset_dead_context()
                    cached_page = None
                    state["operation_phase"] = "browser_context_start"
                    context = await self._ensure_context()
                if cached_page is not None and not reuse_page:
                    self._cached_post_page = None
                    state["operation_phase"] = "cached_page_close"
                    await _await_cleanup(asyncio.create_task(cached_page.page.close()))
                state["operation_phase"] = "page_create"
                page = cached_page.page if reuse_page and cached_page is not None else await context.new_page()
                if not reuse_page:
                    self._pages_opened_since_launch += 1
                return page, cached_page, reuse_page, None
            except _TRANSPORT_ERRORS as error:
                _record_transport_error(
                    state, error, state.get("operation_phase", "page_create")
                )
                return None, None, False, BrowserRunResult("failed_retryable", "transport_reset", (), dict(state))
            except Exception as error:
                if not _is_browser_closed_error(error):
                    raise
                phase = state.get("operation_phase", "page_create")
                if attempt == 0 and (self._owned_context or self.profile_dir is not None):
                    state["browser_relaunch_attempts"] = state.get("browser_relaunch_attempts", 0) + 1
                    logger.warning(
                        "Playwright browser/context closed during %s (%s); resetting and relaunching Chromium",
                        phase,
                        type(error).__name__,
                    )
                    await self._reset_dead_context()
                    continue
                _record_transport_error(state, error, phase)
                if self._owned_context:
                    await self._reset_dead_context()
                return None, None, False, BrowserRunResult(
                    "failed_retryable", "browser_context_closed", (), dict(state)
                )
        return None, None, False, BrowserRunResult("failed_retryable", "browser_context_closed", (), dict(state))

    async def _collect(self, target: Target, state: dict[str, Any], deadline: float) -> BrowserRunResult:
        loop = asyncio.get_running_loop()
        cached_result = self._collect_from_parent_snapshot(target, state)
        if cached_result is not None:
            return cached_result
        page, cached_page, reuse_page, open_failure = await self._open_target_page(target, state)
        if open_failure is not None:
            return open_failure
        request_contexts: dict[Any, ImmutableRequestContext] = {}
        request_page_numbers: dict[Any, int] = {}
        request_page_urls: dict[Any, str] = {}
        page_network_results: dict[int, list[NetworkExtractionResult]] = {}
        capture_tasks: dict[Any, asyncio.Task] = {}
        response_tasks: set[asyncio.Task] = set()
        callback_tasks: set[asyncio.Task] = set()
        network_results: list[NetworkExtractionResult] = []
        parent_snapshot_pending = []
        identity_mismatch = False
        post_page_snapshot: _CachedPostPage | None = None

        async def capture_response(response) -> None:
            key = _request_key(response.request)
            task = capture_tasks.get(key)
            if task is None:
                task = asyncio.create_task(read_and_parse_response(response, key))
                capture_tasks[key] = task
            await task

        async def read_and_parse_response(response, key: int) -> None:
            nonlocal identity_mismatch, post_page_snapshot
            context_snapshot = request_contexts.pop(key, None)
            response_page_number = request_page_numbers.pop(key, None)
            response_page_url = request_page_urls.pop(key, None)
            if context_snapshot is None:
                identity_mismatch = True
                state["network_request_context_unavailable"] = True
                return
            path = urlparse(response.request.url).path
            try:
                response_text = "" if response.status != 200 else await asyncio.wait_for(
                    response.text(), timeout=self._timeout_seconds
                )
            except TimeoutError:
                network_results.append(NetworkExtractionResult("timeout", "response_text_timeout", False, ()))
                return
            except _TRANSPORT_ERRORS as error:
                _record_transport_error(state, error, "playwright_response_body")
                return
            if path == PAGE_PC_PATH:
                parser = (
                    extract_page_pc_thread_counts
                    if target.target_type == "thread"
                    else extract_page_pc_post
                    if target.target_type == "post"
                    else extract_page_pc_comment
                )
            else:
                parser = extract_nested_floor
            result = parser(
                target,
                response_text,
                context_snapshot,
                response_status=response.status,
            )
            network_results.append(result)
            if (
                path == PAGE_PC_PATH
                and target.target_type == "comment"
                and response_page_number is not None
                and result.status == "ok"
                and result.identity_verified
            ):
                verified_pages = state["verified_page_pc_response_pages"]
                if response_page_number not in verified_pages:
                    verified_pages.append(response_page_number)
            if (
                self._reuse_parent_snapshots
                and path in {NESTED_FLOOR_PATH, PAGE_PC_PATH}
                and target.target_type == "comment"
                and result.status == "ok"
                and result.identity_verified
            ):
                snapshot = verify_parent_snapshot(
                    target,
                    response_text,
                    context_snapshot,
                    response_status=response.status,
                )
                if snapshot is not None:
                    parent_snapshot_pending.append(snapshot)
            elif (
                self._reuse_parent_snapshots
                and path == NESTED_FLOOR_PATH
                and target.target_type == "comment"
                and result.status == "identity_unverified"
                and result.reason == "cid_missing_from_response"
            ):
                snapshot = verify_parent_nested_floor_page(
                    target,
                    response_text,
                    context_snapshot,
                    response_status=response.status,
                )
                if snapshot is not None:
                    parent_snapshot_pending.append(snapshot)
            if (
                path == PAGE_PC_PATH
                and target.target_type in {"thread", "post"}
                and result.identity_verified
                and context_snapshot.target.target_type in {"thread", "post"}
            ):
                post_page_snapshot = _CachedPostPage(
                    page=page,
                    tid=target.tid,
                    page_url=response_page_url or page.url,
                    request_context=context_snapshot,
                    response_text=response_text,
                    response_status=response.status,
                )
            if response_page_number is not None:
                page_network_results.setdefault(response_page_number, []).append(result)
            if result.status == "identity_unverified" and result.reason not in {
                "cid_missing_from_response",
                "parent_post_missing_from_response",
            }:
                state["identity_failure"] = result.reason

        def on_request(request) -> None:
            state["requests"] += 1
            if not _is_document_request(request):
                state["observed_subresource_requests"] += 1
            path = urlparse(request.url).path
            if path == USER_CARD_PATH:
                state["user_card_requests"] += 1
                state["user_card_status"] = "needs_evidence"
                state["user_card_reason"] = "unverified_source_schema"
            if path == NESTED_FLOOR_PATH:
                state["nested_floor_requests"] += 1
            if path == PAGE_PC_PATH and target.target_type in {"thread", "post", "comment"}:
                state["page_pc_requests"] += 1
            if path == NESTED_FLOOR_PATH or (
                path == PAGE_PC_PATH and target.target_type in {"thread", "post", "comment"}
            ):
                request_contexts[_request_key(request)] = make_request_context(
                    target,
                    page_url=page.url,
                    request_url=request.url,
                    request_method=request.method,
                    post_data=request.post_data,
                    context_id=(
                        f"{target.target_type}:{target.target_id}:request-{state['nested_floor_requests']}"
                        f":{uuid.uuid4().hex}"
                    ),
                )
                request_page_numbers[_request_key(request)] = state["pages"]
                request_page_urls[_request_key(request)] = page.url

        def schedule_blocked(reason: str) -> None:
            if state["block_callback_notified"]:
                return
            state["block_callback_notified"] = True

            async def invoke_callback() -> None:
                token = self._callback_context.set(True)
                try:
                    try:
                        await self._notify_blocked(reason)
                    except Exception:
                        return
                finally:
                    self._callback_context.reset(token)

            if self._on_blocked is not None:
                task = asyncio.create_task(invoke_callback())
                callback_tasks.add(task)
                task.add_done_callback(callback_tasks.discard)

        async def notify_blocked_once(reason: str) -> None:
            if state["block_callback_notified"]:
                return
            state["block_callback_notified"] = True
            await self._notify_blocked(reason)

        def on_response(response) -> None:
            path = urlparse(response.request.url).path
            status = response.status
            if status == 429:
                state["blocked_reason"] = "http_429"
                schedule_blocked("http_429")
            elif state.get("blocked_reason") != "http_429" and status in {401, 403} and (
                path in {NESTED_FLOOR_PATH, USER_CARD_PATH}
                or (path == PAGE_PC_PATH and target.target_type in {"thread", "post", "comment"})
                or _is_document_request(response.request)
            ):
                state["blocked_reason"] = "http_auth_or_verification"
                schedule_blocked("http_auth_or_verification")
            if path == NESTED_FLOOR_PATH or (
                path == PAGE_PC_PATH and target.target_type in {"thread", "post", "comment"}
            ):
                task = asyncio.create_task(capture_response(response))
                response_tasks.add(task)

        async def readiness_timeout_result(page) -> BrowserRunResult:
            self._cached_parent_snapshot = None
            state.update(
                await _page_readiness_diagnostics(
                    page,
                    target,
                    state,
                    headless=self._headless,
                    max_pages=self._max_pages,
                    max_expansions=self._max_expansions,
                )
            )
            if state.get("blocked_reason") == "http_429":
                return BrowserRunResult("blocked", "http_429", (), dict(state))
            gate_reason = state.get("readiness_gate_reason")
            if gate_reason in {"needs_login", "blocked", "security_verification"}:
                state["blocked_reason"] = gate_reason
                state["manual_gate_detected"] = True
                try:
                    async with asyncio.timeout(_PAGE_READINESS_BLOCK_NOTICE_TIMEOUT_SECONDS):
                        await notify_blocked_once(gate_reason)
                except TimeoutError:
                    pass
                if state.get("blocked_reason") == "http_429":
                    return BrowserRunResult("blocked", "http_429", (), dict(state))
                return BrowserRunResult("blocked", gate_reason, (), dict(state))
            if state.get("blocked_reason") == "http_auth_or_verification":
                return BrowserRunResult("blocked", "http_auth_or_verification", (), dict(state))
            return BrowserRunResult("timeout", "browser_task_timeout", (), dict(state))

        page.on("request", on_request)
        page.on("response", on_response)
        dom_result: DOMExtractionResult | None = None
        terminal_readiness: str | None = None
        cache_ready = False
        comment_owner_exhausted = False
        comment_page_url: str | None = None
        comment_dom_html: str | None = None
        try:
            if reuse_page and cached_page is not None:
                cached_context = replace(
                    cached_page.request_context,
                    target=target,
                    context_id=f"{cached_page.request_context.context_id}:cached:{uuid.uuid4().hex}",
                )
                cached_parser = (
                    extract_page_pc_thread_counts
                    if target.target_type == "thread"
                    else extract_page_pc_post
                )
                cached_result = cached_parser(
                    target,
                    cached_page.response_text,
                    cached_context,
                    response_status=cached_page.response_status,
                )
                if cached_result.status == "ok" and cached_result.identity_verified:
                    network_results.append(cached_result)
                    post_page_snapshot = _CachedPostPage(
                        page=page,
                        tid=target.tid,
                        page_url=cached_page.page_url,
                        request_context=cached_context,
                        response_text=cached_page.response_text,
                        response_status=cached_page.response_status,
                    )
                    state["page_cache_hits"] = 1
                    dom_result = (
                        _extract_dom_or_empty(target, page.url, await page.content())
                        if target.target_type == "thread"
                        or _network_results_satisfy_target(target, network_results)
                        else await _extract_post_dom_with_scroll(page, target, deadline, state)
                    )
                    if dom_result.identity_verified:
                        dom_result = await _hover_growth_and_extract_dom(
                            page, target, dom_result, network_results, deadline, state
                        )
                    cache_ready = True
                else:
                    self._cached_post_page = None

            for page_number in (() if cache_ready else range(1, self._max_pages + 1)):
                state["pages"] += 1
                page_url = _target_page_url(target, page_number)
                state["operation_phase"] = "page_navigation"
                async with self._budget(state):
                    cached_parent = self._cached_parent_snapshot
                    target_key = str(target.cid if target.cid is not None else target.target_id)
                    preserve_growth_miss = (
                        target.target_type == "comment"
                        and target.scope_generation is not None
                        and target.parent_scope_generation is not None
                        and cached_parent is not None
                        and cached_parent.run_id == self._run_scope_id
                        and cached_parent.group_key == _parent_snapshot_group_key(target)
                        and time.monotonic() - cached_parent.cached_at <= self._parent_snapshot_ttl_seconds
                        and target_key in cached_parent.missed_target_ids
                    )
                    if not preserve_growth_miss:
                        self._cached_parent_snapshot = None
                    response = await page.goto(
                        page_url,
                        wait_until="domcontentloaded",
                        timeout=self._remaining_ms(deadline),
                    )
                if response is not None and _is_document_request(response.request):
                    status = response.status
                    state["main_document_status"] = status if type(status) is int else None
                if response is not None and response.status == 429:
                    state["blocked_reason"] = "http_429"
                    await notify_blocked_once("http_429")
                elif (
                    response is not None
                    and response.status in {401, 403}
                    and state.get("blocked_reason") != "http_429"
                ):
                    state["blocked_reason"] = "http_auth_or_verification"
                    await notify_blocked_once("http_auth_or_verification")
                if state["blocked_reason"] == "http_auth_or_verification":
                    explicit_gate = await _page_gate_reason(page)
                    if explicit_gate in {"needs_login", "blocked", "security_verification"}:
                        state["blocked_reason"] = explicit_gate
                        state["manual_gate_detected"] = True
                if state["blocked_reason"]:
                    self._cached_parent_snapshot = None
                    break

                pages_left = self._max_pages - page_number + 1
                remaining = max(0.0, deadline - loop.time())
                page_deadline = loop.time() + remaining / pages_left
                state["operation_phase"] = "page_readiness"
                try:
                    readiness = await self._wait_for_target(
                        page,
                        target,
                        page_deadline,
                        deadline,
                        state,
                        page_network_results,
                        page_number,
                    )
                except asyncio.CancelledError:
                    timeout_scope = self._collect_timeout.get()
                    if timeout_scope is None or not timeout_scope.expired():
                        raise
                    return await readiness_timeout_result(page)
                if readiness in {"needs_login", "blocked", "security_verification"}:
                    if state.get("blocked_reason") != "http_429":
                        state["blocked_reason"] = readiness
                        state["manual_gate_detected"] = True
                        await notify_blocked_once(readiness)
                    break
                if readiness == "state_blocked":
                    self._cached_parent_snapshot = None
                    break
                if readiness in {"content_unavailable", "page_pc_error"}:
                    terminal_readiness = readiness
                    break
                if readiness == "timeout":
                    timeout_scope = self._collect_timeout.get()
                    if timeout_scope is not None and not timeout_scope.expired():
                        try:
                            timeout_scope.reschedule(
                                loop.time() + _PAGE_READINESS_DIAGNOSTIC_GRACE_SECONDS
                            )
                        except RuntimeError:
                            pass
                    return await readiness_timeout_result(page)
                if readiness in {"network_ready", "network_invalid"}:
                    dom_result = (
                        await _extract_post_dom_with_scroll(page, target, deadline, state)
                        if (
                            target.target_type == "post"
                            and readiness == "network_ready"
                            and not _network_results_satisfy_target(target, network_results)
                        )
                        else _extract_dom_or_empty(target, page.url, await page.content())
                    )
                    if dom_result.identity_verified:
                        dom_result = await _hover_growth_and_extract_dom(
                            page, target, dom_result, network_results, deadline, state
                        )
                    break
                if readiness != "ready":
                    if target.target_type in {"thread", "post"}:
                        dom_result = extract_dom_candidates(target, page.url, await page.content())
                    continue

                if target.target_type in {"thread", "post"}:
                    dom_result = _extract_dom_or_empty(target, page.url, await page.content())
                    if dom_result.identity_verified:
                        dom_result = await _hover_growth_and_extract_dom(
                            page, target, dom_result, network_results, deadline, state
                        )
                    if dom_result.identity_verified:
                        break
                    if dom_result.reason not in {"post_data_id_missing", "first_floor_owner_missing"}:
                        break
                elif target.target_type == "comment":
                    state["operation_phase"] = "comment_expansion"
                    comment_owner_exhausted = await self._expand_comment_owner(
                        page, target, state, capture_response, deadline
                    )
                    comment_page_url = page.url
                    comment_dom_html = await page.content()
                    dom_result = _extract_dom_or_empty(target, comment_page_url, comment_dom_html)
                    if dom_result.identity_verified:
                        dom_result = await _hover_growth_and_extract_dom(
                            page, target, dom_result, network_results, deadline, state
                        )
                    comment_growth_result = None
                    if not state.get("identity_failure") and not state["blocked_reason"]:
                        comment_growth_result = await _extract_comment_author_growth(
                            page, target, network_results, dom_result, deadline, state
                        )
                    if comment_growth_result is not None:
                        if (
                            comment_growth_result.status == "identity_unverified"
                            and _comment_growth_identity_conflict(comment_growth_result)
                        ):
                            state["identity_failure"] = comment_growth_result.reason
                        elif comment_growth_result.identity_verified:
                            dom_result = _merge_dom_results(dom_result, comment_growth_result)
                    if state["nested_floor_requests"] or state["blocked_reason"] or state.get("identity_failure"):
                        break

            if response_tasks:
                task_results = await asyncio.gather(*tuple(response_tasks), return_exceptions=True)
                transport_error = next(
                    (result for result in task_results if isinstance(result, _TRANSPORT_ERRORS)),
                    None,
                )
                if transport_error is not None:
                    _record_transport_error(state, transport_error, "playwright_response_capture")
            if state["blocked_reason"]:
                self._cached_parent_snapshot = None
                return BrowserRunResult("blocked", state["blocked_reason"], (), dict(state))
            if state.get("transport_error_type"):
                self._cached_parent_snapshot = None
                return BrowserRunResult("failed_retryable", "transport_reset", (), dict(state))
            if target.target_type == "post" and dom_result is not None and dom_result.status == "identity_unverified":
                return BrowserRunResult(
                    "identity_unverified",
                    dom_result.reason,
                    (),
                    dict(state),
                    _field_outcomes(target, network_results, None),
                    False,
                )
            if identity_mismatch:
                self._cached_parent_snapshot = None
                return BrowserRunResult("identity_unverified", "network_request_context_unavailable", (), dict(state))
            if state.get("identity_failure"):
                self._cached_parent_snapshot = None
                return BrowserRunResult("identity_unverified", state["identity_failure"], (), dict(state))
            if any(
                result.status == "identity_unverified"
                and result.reason
                not in {"cid_missing_from_response", "parent_post_missing_from_response"}
                for result in network_results
            ):
                self._cached_parent_snapshot = None
                return BrowserRunResult("identity_unverified", "network_identity_mismatch", (), dict(state))
            if terminal_readiness == "content_unavailable":
                self._cached_parent_snapshot = None
                return BrowserRunResult(
                    "not_applicable",
                    "thread_deleted_or_unavailable",
                    (),
                    dict(state),
                    {
                        name: {"status": "not_applicable", "reason": "thread_deleted_or_unavailable"}
                        for name in target.requested_fields
                    },
                    False,
                )
            if terminal_readiness == "page_pc_error":
                self._cached_parent_snapshot = None
                return BrowserRunResult(
                    "dom_changed",
                    "response_error_code_nonzero",
                    (),
                    dict(state),
                    {
                        name: {"status": "not_tested", "reason": "response_error_code_nonzero"}
                        for name in target.requested_fields
                    },
                    False,
                )

            if (
                target.target_type in {"thread", "post"}
                and any(result.identity_verified for result in network_results)
                and dom_result is not None
                and not dom_result.identity_verified
                and dom_result.status != "identity_unverified"
            ):
                dom_result = None

            candidates = _merge_candidates(network_results, dom_result)
            identity_verified = any(result.identity_verified for result in network_results) or (
                dom_result is not None and dom_result.identity_verified
            )
            identity_methods = _identity_methods(target, network_results, dom_result)
            if target.target_type in {"thread", "post"} and identity_verified and post_page_snapshot is not None:
                self._cached_post_page = post_page_snapshot
            if candidates:
                self._cache_parent_snapshots(
                    target,
                    parent_snapshot_pending,
                    exhausted=comment_owner_exhausted and self._max_pages == 1,
                    page_url=comment_page_url,
                    dom_html=comment_dom_html,
                )
                return BrowserRunResult(
                    "ok",
                    None,
                    tuple(candidates),
                    dict(state),
                    _field_outcomes(target, network_results, dom_result),
                    identity_verified,
                    identity_methods,
                )
            if identity_verified:
                self._cache_parent_snapshots(
                    target,
                    parent_snapshot_pending,
                    exhausted=comment_owner_exhausted and self._max_pages == 1,
                    page_url=comment_page_url,
                    dom_html=comment_dom_html,
                )
                return BrowserRunResult(
                    "ok",
                    None,
                    (),
                    dict(state),
                    _field_outcomes(target, network_results, dom_result),
                    True,
                    identity_methods,
                )
            if (
                target.target_type == "post"
                and dom_result is not None
                and not dom_result.identity_verified
                and any(
                    result.status == "not_tested"
                    and result.reason == "target_post_missing_from_response"
                    for result in network_results
                )
            ):
                return BrowserRunResult(
                    "not_tested",
                    "target_post_missing_from_response",
                    (),
                    dict(state),
                    _field_outcomes(target, network_results, None),
                    False,
                )
            if target.target_type == "comment":
                if dom_result is not None and dom_result.status == "identity_unverified":
                    self._cached_parent_snapshot = None
                reason = next(
                    (result.reason for result in reversed(network_results) if result.reason),
                    "target_cid_not_observed",
                )
                return BrowserRunResult(
                    "identity_unverified",
                    reason,
                    (),
                    dict(state),
                    _field_outcomes(target, network_results, dom_result),
                    False,
                )
            if dom_result is not None:
                return BrowserRunResult(
                    dom_result.status,
                    dom_result.reason,
                    (),
                    dict(state),
                    _field_outcomes(target, network_results, dom_result),
                    dom_result.identity_verified,
                )
            return BrowserRunResult("dom_changed", "target_owner_not_found", (), dict(state))
        except asyncio.CancelledError:
            self._cached_parent_snapshot = None
            raise
        except Exception as error:
            self._cached_parent_snapshot = None
            if state.get("blocked_reason") == "http_429":
                if isinstance(error, _TRANSPORT_ERRORS):
                    _record_transport_error(state, error, state.get("operation_phase", "page_readiness"))
                return BrowserRunResult("blocked", "http_429", (), dict(state))
            if isinstance(error, _TRANSPORT_ERRORS):
                _record_transport_error(
                    state, error, state.get("operation_phase", "page_readiness")
                )
                return BrowserRunResult("failed_retryable", "transport_reset", (), dict(state))
            if _is_browser_closed_error(error):
                phase = state.get("operation_phase", "page_readiness")
                _record_transport_error(state, error, phase)
                if self._owned_context:
                    logger.warning(
                        "Playwright browser/context closed mid-task during %s (%s); resetting dead context",
                        phase,
                        type(error).__name__,
                    )
                    await self._reset_dead_context()
                return BrowserRunResult("failed_retryable", "browser_context_closed", (), dict(state))
            if _looks_like_timeout(error):
                return BrowserRunResult("timeout", "browser_operation_timeout", (), dict(state))
            return BrowserRunResult("dom_changed", "browser_operation_failed", (), dict(state))
        finally:
            _remove_page_listener(page, "request", on_request)
            _remove_page_listener(page, "response", on_response)
            keep_page = (
                self._keep_login_page
                and not self._closed
                and not state.get("blocked_reason") == "http_429"
                and state.get("manual_gate_detected") is True
            )
            cleanup = asyncio.create_task(
                _cleanup_capture_tasks(response_tasks, callback_tasks)
            )
            try:
                await _await_cleanup(cleanup)
            finally:
                if keep_page:
                    self._manual_login_page = page
                elif (
                    self._cached_post_page is not None
                    and self._cached_post_page.page is page
                    and not self._closed
                    and state.get("blocked_reason") != "http_429"
                ):
                    pass
                else:
                    if self._cached_post_page is not None and self._cached_post_page.page is page:
                        self._cached_post_page = None
                    try:
                        await _await_cleanup(asyncio.create_task(page.close()))
                    except asyncio.CancelledError:
                        raise
                    except _TRANSPORT_ERRORS as error:
                        self._cached_parent_snapshot = None
                        _record_transport_error(state, error, "page_close")
                        task = asyncio.current_task()
                        if (
                            (task is None or not task.cancelling())
                            and not state.get("blocked_reason")
                            and not state.get("identity_failure")
                            and not identity_mismatch
                        ):
                            raise
                    except Exception as close_error:
                        if not _is_browser_closed_error(close_error):
                            raise
                        self._cached_parent_snapshot = None
                        if self._owned_context and not _is_context_connected(self._context):
                            await self._reset_dead_context()

    def _cache_parent_snapshots(
        self,
        target: Target,
        snapshots: list[Any],
        *,
        exhausted: bool = False,
        page_url: str | None = None,
        dom_html: str | None = None,
    ) -> None:
        if target.scope_generation is None or target.parent_scope_generation is None:
            self._cached_parent_snapshot = None
            return
        if not snapshots:
            return
        normalized_html = dom_html if (dom_html and dom_html.strip()) else None
        group_key = _parent_snapshot_group_key(target)
        cached = self._cached_parent_snapshot
        if (
            cached is not None
            and cached.run_id == self._run_scope_id
            and cached.group_key == group_key
            and time.monotonic() - cached.cached_at <= self._parent_snapshot_ttl_seconds
        ):
            existing_keys = {_snapshot_dedup_key(existing) for existing in cached.snapshots}
            added_snapshot = False
            for snapshot in snapshots:
                dedup_key = _snapshot_dedup_key(snapshot)
                if dedup_key not in existing_keys:
                    cached.snapshots.append(snapshot)
                    existing_keys.add(dedup_key)
                    added_snapshot = True
            if added_snapshot:
                cached.missed_target_ids.intersection_update(cached.growth_missed_target_ids)
            if exhausted:
                cached.exhausted = True
            if normalized_html is not None and page_url:
                cached.page_url = page_url
                cached.dom_html = normalized_html
        else:
            deduped_snapshots = []
            seen_keys = set()
            for snapshot in snapshots:
                dedup_key = _snapshot_dedup_key(snapshot)
                if dedup_key not in seen_keys:
                    seen_keys.add(dedup_key)
                    deduped_snapshots.append(snapshot)
            self._cached_parent_snapshot = _CachedParentSnapshot(
                self._run_scope_id,
                group_key,
                deduped_snapshots,
                time.monotonic(),
                exhausted=exhausted,
                exhausted_reason="cid_missing_from_response",
                page_url=page_url if (normalized_html is not None and page_url) else None,
                dom_html=normalized_html if (normalized_html is not None and page_url) else None,
            )

    def _collect_from_parent_snapshot(
        self, target: Target, state: dict[str, Any]
    ) -> BrowserRunResult | None:
        cached = self._cached_parent_snapshot
        if (
            not self._reuse_parent_snapshots
            or target.target_type != "comment"
            or target.scope_generation is None
            or target.parent_scope_generation is None
        ):
            self._cached_parent_snapshot = None
            return None
        if cached is None:
            return None
        group_key = _parent_snapshot_group_key(target)
        if (
            cached.run_id != self._run_scope_id
            or cached.group_key != group_key
            or time.monotonic() - cached.cached_at > self._parent_snapshot_ttl_seconds
            or cached.target_count >= self._parent_snapshot_max_targets
        ):
            self._cached_parent_snapshot = None
            state["parent_snapshot_misses"] = 1
            return None
        target_key = str(target.cid if target.cid is not None else target.target_id)
        if target_key in cached.missed_target_ids:
            return None
        cached.target_count += 1
        results = []
        identity_failure = None
        for snapshot in cached.snapshots:
            result = extract_from_parent_snapshot(target, snapshot)
            if result.status == "ok" and result.identity_verified:
                results.append(result)
            elif result.status == "identity_unverified" and result.reason not in {
                "cid_missing_from_response",
                "parent_post_missing_from_response",
            }:
                identity_failure = result.reason or "parent_snapshot_unverified"
                break
        if identity_failure is not None:
            self._cached_parent_snapshot = None
            state["parent_snapshot_misses"] = 1
            return BrowserRunResult(
                "identity_unverified",
                identity_failure,
                (),
                {**state, "identity_failure": identity_failure},
                {
                    name: {"status": "identity_unverified", "reason": identity_failure}
                    for name in target.requested_fields
                },
                False,
            )
        if not results:
            if cached.exhausted and self._max_pages == 1:
                state["parent_snapshot_hits"] = 1
                reason = cached.exhausted_reason or "cid_missing_from_response"
                if cached.target_count >= self._parent_snapshot_max_targets:
                    self._cached_parent_snapshot = None
                return BrowserRunResult(
                    "identity_unverified",
                    reason,
                    (),
                    dict(state),
                    {
                        name: {"status": "identity_unverified", "reason": reason}
                        for name in target.requested_fields
                    },
                    False,
                )
            cached.missed_target_ids.add(target_key)
            state["parent_snapshot_misses"] = 1
            if cached.target_count >= self._parent_snapshot_max_targets:
                self._cached_parent_snapshot = None
            return None

        growth_fields = {"global_growth_level", "global_growth_icon_url"}
        dom_growth_result: DOMExtractionResult | None = None
        if set(target.requested_fields) & growth_fields and not any(
            candidate.field_name in growth_fields for result in results for candidate in result.candidates
        ):
            if cached.dom_html and cached.page_url:
                cached_dom = _extract_dom_or_empty(target, cached.page_url, cached.dom_html)
                if cached_dom.identity_verified:
                    requested_growth = set(target.requested_fields) & growth_fields
                    has_growth = any(c.field_name in growth_fields for c in cached_dom.candidates)
                    all_absent = all(
                        cached_dom.field_outcomes.get(f, {}).get("status") == "absent_on_page"
                        for f in requested_growth
                    )
                    if has_growth or (all_absent and not _comment_growth_needs_hover(cached_dom)):
                        dom_growth_result = cached_dom
                else:
                    network_identities = [
                        result.identity_evidence
                        for result in results
                        if result.status == "ok"
                        and result.identity_verified
                        and result.identity_evidence is not None
                    ]
                    if network_identities:
                        dom_growth = extract_comment_author_growth(
                            target, cached.page_url, cached.dom_html, network_identities[-1]
                        )
                        if _comment_growth_identity_conflict(dom_growth):
                            self._cached_parent_snapshot = None
                            state["parent_snapshot_misses"] = 1
                            return BrowserRunResult(
                                "identity_unverified",
                                dom_growth.reason,
                                (),
                                {**state, "identity_failure": dom_growth.reason},
                                {
                                    name: {"status": "identity_unverified", "reason": dom_growth.reason}
                                    for name in target.requested_fields
                                },
                                False,
                            )
                        if dom_growth.identity_verified and dom_growth.reason != "author_profile_header_not_observed":
                            if any(
                                c.field_name in growth_fields for c in dom_growth.candidates
                            ) or not _comment_growth_needs_hover(dom_growth):
                                dom_growth_result = dom_growth
            if dom_growth_result is None:
                cached.missed_target_ids.add(target_key)
                cached.growth_missed_target_ids.add(target_key)
                state["parent_snapshot_misses"] = 1
                if cached.target_count >= self._parent_snapshot_max_targets:
                    self._cached_parent_snapshot = None
                return None

        candidates_by_field = {}
        outcomes = {}
        identity_methods = []
        all_results = [*results, dom_growth_result] if dom_growth_result is not None else results
        for result in all_results:
            outcomes.update(result.field_outcomes)
            evidence = getattr(result, "identity_evidence", None)
            if evidence is not None:
                identity_methods.extend(method for method in evidence.match_methods if method not in identity_methods)
            for candidate in result.candidates:
                if candidate.identity is not None:
                    identity_methods.extend(
                        method for method in candidate.identity.match_methods if method not in identity_methods
                    )
                existing = candidates_by_field.get(candidate.field_name)
                if existing is not None and existing.normalized_value != candidate.normalized_value:
                    self._cached_parent_snapshot = None
                    reason = "parent_snapshot_candidate_conflict"
                    return BrowserRunResult(
                        "identity_unverified",
                        reason,
                        (),
                        {**state, "identity_failure": reason},
                        {
                            name: {"status": "identity_unverified", "reason": reason}
                            for name in target.requested_fields
                        },
                        False,
                    )
                candidates_by_field.setdefault(candidate.field_name, candidate)
        for field_name in candidates_by_field:
            outcomes.pop(field_name, None)
        if cached.target_count >= self._parent_snapshot_max_targets:
            self._cached_parent_snapshot = None
        state["parent_snapshot_hits"] = 1
        return BrowserRunResult(
            "ok",
            None,
            tuple(candidates_by_field.values()),
            dict(state),
            outcomes,
            True,
            tuple(identity_methods),
        )

    async def _wait_for_target(
        self,
        page,
        target,
        page_deadline,
        task_deadline,
        state,
        page_network_results=None,
        page_number=None,
    ) -> str:
        loop = asyncio.get_running_loop()
        previous_html = None
        stable_count = 0
        comment_readiness_signature = None
        comment_readiness_stable_since = None
        comment_readiness_samples = 0
        error_since = None
        error_samples = 0
        thread_net_ready_since = None
        thread_net_ready_samples = 0
        while loop.time() < page_deadline:
            if loop.time() >= task_deadline:
                return "timeout"
            gate_reason = await _page_gate_reason(page)
            if gate_reason:
                return gate_reason
            if state.get("blocked_reason"):
                return "state_blocked"
            current_results = (
                page_network_results.get(page_number, ())
                if page_network_results is not None and page_number is not None
                else ()
            )
            page_pc_nonzero_error = any(
                result.status == "dom_changed" and result.reason == "response_error_code_nonzero"
                for result in current_results
            )
            if target.target_type in {"thread", "post"}:
                if state.get("network_request_context_unavailable") or state.get("identity_failure"):
                    return "network_invalid"
                if any(result.status == "identity_unverified" for result in current_results):
                    return "network_invalid"
            if target.target_type == "post":
                if any(result.identity_verified for result in current_results):
                    return "network_ready"
                if any(
                    result.status == "not_tested"
                    and result.reason == "target_post_missing_from_response"
                    for result in current_results
                ):
                    return "ready"
            if target.target_type in {"thread", "post"}:
                state["readiness_step"] = "content_snapshot"
                html_text = await page.content()
                state["readiness_step"] = "target_check"
                if target_dom_structure_ready(target, page.url, html_text):
                    return "ready"
                if _page_content_unavailable_reason(page.url, html_text) is not None:
                    return "content_unavailable"
                if target.target_type == "thread" and any(
                    result.identity_verified for result in current_results
                ):
                    if thread_net_ready_since is None:
                        thread_net_ready_since = loop.time()
                    thread_net_ready_samples += 1
                    if (
                        thread_net_ready_samples >= _COMMENT_SELECTOR_STABLE_SAMPLES
                        and loop.time() - thread_net_ready_since >= _THREAD_NETWORK_READY_STABLE_SECONDS
                    ):
                        return "network_ready"
                else:
                    thread_net_ready_since = None
                    thread_net_ready_samples = 0
                if page_pc_nonzero_error:
                    if error_since is None:
                        error_since = loop.time()
                    error_samples += 1
                    if (
                        error_samples >= _COMMENT_SELECTOR_STABLE_SAMPLES
                        and loop.time() - error_since >= _COMMENT_SELECTOR_STABLE_SECONDS
                    ):
                        return "page_pc_error"
                else:
                    error_since = None
                    error_samples = 0
            else:
                state["readiness_step"] = "selector_wait"
                owner = page.locator(f'.pb-comment-item[data-id="{target.parent_post_pid}"]')
                owner_count = await owner.count()
                wrapper_count = None
                if owner_count == 1:
                    wrapper = owner.locator(":scope > .comment-content > .lzl-wrapper")
                    wrapper_count = await wrapper.count()
                    if wrapper_count == 1:
                        expansion = wrapper.locator(":scope > .show-more-lzl")
                        nested_items = wrapper.locator(":scope > .pb-lzl-item")
                        if (
                            state["nested_floor_requests"]
                            or await expansion.count() == 1
                            or await nested_items.count() > 0
                        ):
                            return "ready"
                        html_text = await page.content()
                        if html_text == previous_html:
                            stable_count += 1
                            if stable_count >= 3:
                                return "ready"
                        else:
                            previous_html = html_text
                            stable_count = 0
                        comment_readiness_signature = None
                        comment_readiness_stable_since = None
                        comment_readiness_samples = 0
                if owner_count != 1 or wrapper_count != 1:
                    try:
                        readiness_state = await page.evaluate(_COMMENT_SELECTOR_STABILITY_SCRIPT)
                    except Exception:
                        readiness_state = None
                    if isinstance(readiness_state, dict):
                        document_state = readiness_state.get("readyState")
                        visible_owner_count = readiness_state.get("visibleOwnerCount")
                        page_pc_verified = page_number in state.get("verified_page_pc_response_pages", ())
                        if (
                            document_state == "complete"
                            and type(visible_owner_count) is int
                            and visible_owner_count == 0
                        ):
                            html_text = await page.content()
                            if _page_content_unavailable_reason(page.url, html_text) is not None:
                                return "content_unavailable"
                        if (
                            document_state == "complete"
                            and type(visible_owner_count) is int
                            and visible_owner_count >= 0
                            and (visible_owner_count > 0 or page_pc_verified)
                        ):
                            ready_signature = ("ready", document_state, visible_owner_count)
                            if ready_signature == comment_readiness_signature:
                                comment_readiness_samples += 1
                            else:
                                comment_readiness_signature = ready_signature
                                comment_readiness_stable_since = loop.time()
                                comment_readiness_samples = 1
                            if (
                                comment_readiness_samples >= _COMMENT_SELECTOR_STABLE_SAMPLES
                                and comment_readiness_stable_since is not None
                                and loop.time() - comment_readiness_stable_since >= _COMMENT_SELECTOR_STABLE_SECONDS
                            ):
                                return "ready"
                        elif (
                            document_state == "complete"
                            and type(visible_owner_count) is int
                            and visible_owner_count == 0
                            and page_pc_nonzero_error
                        ):
                            ready_signature = ("page_pc_error", document_state, visible_owner_count)
                            if ready_signature == comment_readiness_signature:
                                comment_readiness_samples += 1
                            else:
                                comment_readiness_signature = ready_signature
                                comment_readiness_stable_since = loop.time()
                                comment_readiness_samples = 1
                            if (
                                comment_readiness_samples >= _COMMENT_SELECTOR_STABLE_SAMPLES
                                and comment_readiness_stable_since is not None
                                and loop.time() - comment_readiness_stable_since >= _COMMENT_SELECTOR_STABLE_SECONDS
                            ):
                                return "page_pc_error"
                        else:
                            comment_readiness_signature = None
                            comment_readiness_stable_since = None
                            comment_readiness_samples = 0
            remaining = min(page_deadline, task_deadline) - loop.time()
            if remaining > 0:
                await asyncio.sleep(min(0.05, remaining))
        return "timeout" if loop.time() >= task_deadline else "not_ready"

    async def _expand_comment_owner(self, page, target, state, capture_response, deadline) -> bool:
        owner = page.locator(f'.pb-comment-item[data-id="{target.parent_post_pid}"]')
        if await owner.count() != 1:
            return False
        wrapper = owner.locator(":scope > .comment-content > .lzl-wrapper")
        if await wrapper.count() != 1:
            return False
        expansion = wrapper.locator(":scope > .show-more-lzl")
        while state["expansions"] < self._max_expansions:
            if await expansion.count() != 1:
                return not state["blocked_reason"]
            try:
                async with page.expect_response(
                    lambda response: urlparse(response.request.url).path == NESTED_FLOOR_PATH,
                    timeout=self._remaining_ms(deadline),
                ) as response_info:
                    async with self._budget(state):
                        await expansion.first.click(timeout=self._remaining_ms(deadline))
                response = await response_info.value
            except Exception as error:
                if _looks_like_timeout(error):
                    return False
                raise
            state["expansions"] += 1
            await capture_response(response)
            owner = page.locator(f'.pb-comment-item[data-id="{target.parent_post_pid}"]')
            if await owner.count() != 1:
                return False
            wrapper = owner.locator(":scope > .comment-content > .lzl-wrapper")
            if await wrapper.count() != 1:
                return False
            expansion = wrapper.locator(":scope > .show-more-lzl")
            if state["blocked_reason"]:
                return False
        return await expansion.count() != 1 and not state["blocked_reason"]

    async def _install_resource_route(self, context: Any) -> None:
        route_fn = getattr(context, "route", None)
        if not callable(route_fn) or self._route_installed:
            return

        async def _route_handler(route) -> None:
            request = getattr(route, "request", None)
            resource_type = (getattr(request, "resource_type", None) or "").lower()
            host = (urlparse(getattr(request, "url", "") or "").hostname or "").lower()
            try:
                if resource_type in _BLOCKED_RESOURCE_TYPES or host in _BLOCKED_ANALYTICS_HOSTS:
                    await route.abort()
                else:
                    await route.continue_()
            except Exception:
                pass

        result = route_fn("**/*", _route_handler)
        if asyncio.iscoroutine(result):
            await result
        self._route_installed = True

    def _should_recycle_owned_context(self) -> bool:
        if not self._owned_context or self._context is None or self.has_manual_login_page:
            return False
        if (
            self._browser_recycle_max_pages > 0
            and self._pages_opened_since_launch >= self._browser_recycle_max_pages
        ):
            return True
        if (
            self._browser_recycle_max_seconds > 0
            and self._context_launched_at is not None
            and (time.monotonic() - self._context_launched_at) >= self._browser_recycle_max_seconds
        ):
            return True
        return False

    async def _reset_dead_context(self) -> None:
        self._cached_parent_snapshot = None
        self._cached_post_page = None
        self._manual_login_page = None
        self._route_installed = False
        self._pages_opened_since_launch = 0
        self._context_launched_at = None
        if not (self._owned_context or self._playwright is not None or self._manager is not None):
            return
        owned_context = self._context if self._owned_context else None
        playwright = self._playwright
        manager = self._manager
        self._context = self._external_context
        self._playwright = None
        self._manager = None
        self._owned_context = False
        if owned_context is not None:
            await _unroute_context(owned_context)
            try:
                await asyncio.wait_for(owned_context.close(), timeout=5.0)
            except Exception:
                pass
        if playwright is not None:
            try:
                await asyncio.wait_for(playwright.stop(), timeout=5.0)
            except Exception:
                pass
        elif manager is not None:
            try:
                await asyncio.wait_for(manager.stop(), timeout=5.0)
            except Exception:
                pass
        gc.collect()

    async def _ensure_context(self):
        if self._context is not None:
            if self._owned_context and not _is_context_connected(self._context):
                logger.warning(
                    "Playwright owned browser disconnected before reuse; resetting and relaunching Chromium"
                )
                await self._reset_dead_context()
            else:
                if self._block_nonessential_resources and not self._route_installed:
                    await self._install_resource_route(self._context)
                return self._context
        if self.profile_dir is None:
            raise BrowserProviderConfigurationError("no browser context available")
        if self._playwright_factory is None:
            try:
                from playwright.async_api import async_playwright
            except ImportError:
                raise BrowserProviderConfigurationError(
                    "Playwright is not installed. Run `uv sync`, then "
                    "`uv run playwright install chromium`."
                ) from None
            factory = async_playwright
        else:
            factory = self._playwright_factory
        self._manager = factory()
        self._route_installed = False
        try:
            self._playwright = await self._manager.start()
            self._context = await self._playwright.chromium.launch_persistent_context(
                user_data_dir=str(self.profile_dir),
                headless=self._headless,
            )
            self._owned_context = True
            self._pages_opened_since_launch = 0
            self._context_launched_at = time.monotonic()
            if self._block_nonessential_resources:
                await self._install_resource_route(self._context)
            return self._context
        except Exception:
            await self._reset_dead_context()
            raise

    @asynccontextmanager
    async def _budget(self, state: dict[str, Any] | None = None):
        bypass_auth_gate = getattr(self.budget, "bypass_auth_gate", None)
        if callable(bypass_auth_gate):
            async with bypass_auth_gate():
                async with self.budget:
                    if state is not None:
                        state["budgeted_actions"] += 1
                    yield
        else:
            async with self.budget:
                if state is not None:
                    state["budgeted_actions"] += 1
                yield

    def _remaining_ms(self, deadline: float | None = None) -> int:
        if deadline is None:
            return max(1, int(self._timeout_seconds * 1000))
        return max(1, int((deadline - asyncio.get_running_loop().time()) * 1000))

    async def _notify_blocked(self, reason: str) -> None:
        if self._on_blocked is None:
            return
        result = self._on_blocked(reason)
        if asyncio.iscoroutine(result):
            await result

    async def close(self) -> None:
        """Close after active collection cleanup; callback self-close is deferred."""
        current_task = asyncio.current_task()
        if self._callback_context.get() or current_task is self._active_collect_task:
            self._closed = True
            self._close_deferred = True
            return

        if self._close_task is None:
            self._closed = True
            self._close_deferred = False
            self._close_task = asyncio.create_task(self._close_resources())
        await _await_cleanup(self._close_task)

    async def _close_resources(self) -> None:
        self._cached_parent_snapshot = None
        self._route_installed = False
        self._pages_opened_since_launch = 0
        self._context_launched_at = None
        active_task = self._active_collect_task
        if active_task is not None and active_task is not asyncio.current_task():
            active_task.cancel()
            await asyncio.gather(active_task, return_exceptions=True)
        await self.close_manual_login_page()
        cached_page = self._cached_post_page
        self._cached_post_page = None
        if cached_page is not None:
            try:
                await _await_cleanup(asyncio.create_task(cached_page.page.close()))
            except Exception as error:
                if not _is_browser_closed_error(error):
                    raise
        owned_context = self._context if self._owned_context else None
        self._owned_context = False
        self._context = self._external_context
        playwright = self._playwright
        manager = self._manager
        self._playwright = None
        self._manager = None
        if owned_context is not None:
            await _unroute_context(owned_context)
            try:
                await owned_context.close()
            except Exception as error:
                if not _is_browser_closed_error(error):
                    raise
        if playwright is not None:
            try:
                await playwright.stop()
            except Exception as error:
                if not _is_browser_closed_error(error):
                    raise
        elif manager is not None:
            try:
                await manager.stop()
            except Exception as error:
                if not _is_browser_closed_error(error):
                    raise

    async def close_manual_login_page(self) -> None:
        page = self._manual_login_page
        self._manual_login_page = None
        if page is not None:
            self._cached_parent_snapshot = None
            try:
                await page.close()
            except Exception as error:
                if not _is_browser_closed_error(error):
                    raise


def _field_outcomes(target, network_results, dom_result):
    outcomes = {}
    candidates = []
    for result in network_results:
        outcomes.update(result.field_outcomes)
        candidates.extend(result.candidates)
    if dom_result is not None:
        outcomes.update(dom_result.field_outcomes)
        candidates.extend(dom_result.candidates)
    candidate_fields = {candidate.field_name for candidate in candidates}
    for field_name in candidate_fields:
        outcomes.pop(field_name, None)
    for field_name in target.requested_fields:
        if field_name not in candidate_fields:
            outcomes.setdefault(
                field_name,
                {"status": "not_tested", "reason": "not_observed_in_bounded_page"},
            )
    return outcomes


def _network_results_satisfy_target(
    target: Target, network_results: Sequence[NetworkExtractionResult]
) -> bool:
    if target.target_type not in {"thread", "post"} or not target.requested_fields:
        return False
    verified = [r for r in network_results if r.status == "ok" and r.identity_verified]
    if not verified:
        return False
    candidate_fields = {c.field_name for r in verified for c in r.candidates}
    outcomes: dict[str, dict[str, str]] = {}
    for result in verified:
        outcomes.update(result.field_outcomes)
    for field_name in target.requested_fields:
        if field_name in candidate_fields:
            continue
        if (
            field_name == "ip_location_text"
            and outcomes.get("ip_location_text")
            == {"status": "absent_on_page", "reason": "ip_location_empty_in_response"}
        ):
            continue
        return False
    return True


async def _extract_post_dom_with_scroll(page, target: Target, deadline: float, state: dict[str, Any]):
    """Give a virtualized post owner a bounded chance to render before DOM extraction."""
    result: DOMExtractionResult | None = None
    loop = asyncio.get_running_loop()
    hydration_deadline = min(deadline - 0.1, loop.time() + 1.0)
    for attempt in range(21):
        html_text = await page.content()
        result = _extract_dom_or_empty(target, page.url, html_text)
        if result.identity_verified or result.reason != "post_data_id_missing":
            if result.reason != "dom_content_empty":
                return result
        remaining = hydration_deadline - loop.time()
        if attempt == 20 or remaining <= 0.01:
            break

        selector = f'.pb-comment-item[data-id="{target.pid}"]'
        try:
            locator = page.locator(selector)
            if await locator.count() == 1:
                scroll_into_view = getattr(locator, "scroll_into_view_if_needed", None)
                if callable(scroll_into_view):
                    await scroll_into_view(timeout=max(1, min(1000, int(remaining * 1000))))
        except Exception:
            # Vue may detach the exact owner between the locator check and scroll.
            pass

        evaluate = getattr(page, "evaluate", None)
        if not callable(evaluate):
            break
        try:
            await evaluate("() => window.scrollBy(0, Math.max(window.innerHeight * 0.8, 600))")
        except Exception:
            break
        state["post_owner_scrolls"] += 1
        await asyncio.sleep(min(0.05, max(0, hydration_deadline - loop.time())))
    return result or _extract_dom_or_empty(target, page.url, "")


def _extract_dom_or_empty(target: Target, page_url: str, html_text: str) -> DOMExtractionResult:
    if not html_text.strip():
        return DOMExtractionResult("not_tested", "dom_content_empty", False, ())
    return extract_dom_candidates(target, page_url, html_text)


async def _extract_comment_author_growth(
    page,
    target: Target,
    network_results,
    dom_result: DOMExtractionResult | None,
    deadline: float,
    state: dict[str, Any],
) -> DOMExtractionResult | None:
    growth_fields = {"global_growth_level", "global_growth_icon_url"}
    if target.target_type != "comment" or not set(target.requested_fields) & growth_fields:
        return None
    if dom_result is not None and dom_result.identity_verified:
        return None
    if any(
        candidate.field_name in growth_fields
        for result in network_results
        for candidate in result.candidates
    ):
        return None

    network_identities = [
        result.identity_evidence
        for result in network_results
        if result.status == "ok"
        and result.identity_verified
        and result.identity_evidence is not None
    ]
    if not network_identities:
        return None
    network_identity = network_identities[-1]

    loop = asyncio.get_running_loop()
    hydration_deadline = min(deadline, loop.time() + _COMMENT_GROWTH_HYDRATION_WAIT_SECONDS)
    last_result = None
    while True:
        try:
            html_text = await page.content()
        except Exception:
            html_text = ""
        result = (
            extract_comment_author_growth(
                target,
                page.url,
                html_text,
                network_identity,
            )
            if html_text.strip()
            else DOMExtractionResult("not_tested", "dom_content_empty", False, ())
        )
        last_result = result
        if _comment_growth_identity_conflict(result):
            return result
        if result.identity_verified and result.reason != "author_profile_header_not_observed":
            if any(candidate.field_name in growth_fields for candidate in result.candidates):
                return result
            if _comment_growth_needs_hover(result):
                result = await _hover_comment_author_growth(
                    page,
                    target,
                    network_identity,
                    result,
                    deadline,
                    state,
                )
                if _comment_growth_identity_conflict(result):
                    return result
            return result

        remaining = hydration_deadline - loop.time()
        if remaining <= 0:
            return last_result
        state["comment_growth_hydration_waits"] = (
            state.get("comment_growth_hydration_waits", 0) + 1
        )
        await asyncio.sleep(min(_COMMENT_GROWTH_HYDRATION_POLL_SECONDS, remaining))


def _comment_growth_identity_conflict(result: DOMExtractionResult) -> bool:
    if result.status != "identity_unverified":
        return False
    transient_dom_reasons = {
        "parent_post_data_id_missing",
        "comment_content_not_unique",
        "comment_wrapper_not_unique",
        "comment_owner_not_present",
        "thread_context_not_exposed",
    }
    return result.reason not in transient_dom_reasons


def _comment_growth_needs_hover(result: DOMExtractionResult) -> bool:
    hover_reasons = {
        "icon_semantics_unverified",
        "numeric_level_not_exposed_in_page",
        "growth_icon_image_not_found",
    }
    return any(
        outcome.get("status") == "needs_evidence"
        and outcome.get("reason") in hover_reasons
        for outcome in result.field_outcomes.values()
    )


async def _hover_comment_author_growth(
    page,
    target: Target,
    network_identity,
    current: DOMExtractionResult,
    deadline: float,
    state: dict[str, Any],
) -> DOMExtractionResult:
    loop = asyncio.get_running_loop()
    remaining = deadline - loop.time()
    if remaining <= 0:
        return current
    evaluate = getattr(page, "evaluate", None)
    mouse = getattr(page, "mouse", None)
    move = getattr(mouse, "move", None)
    if not callable(evaluate) or not callable(move):
        return current

    try:
        async with asyncio.timeout(min(1.0, remaining)):
            points = await evaluate(
                _COMMENT_GROWTH_HOVER_POINTS_SCRIPT,
                {
                    "parentPid": target.parent_post_pid,
                    "portrait": target.author_portrait,
                    "limit": _MAX_COMMENT_GROWTH_HOVERS,
                },
            )
    except Exception:
        return current
    if not isinstance(points, (list, tuple)):
        return current

    result = current
    for point in points[:_MAX_COMMENT_GROWTH_HOVERS]:
        if not isinstance(point, dict):
            continue
        x, y = point.get("x"), point.get("y")
        if not isinstance(x, (int, float)) or not isinstance(y, (int, float)):
            continue
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        try:
            async with asyncio.timeout(min(1.0, remaining)):
                await move(x, y)
                state["growth_hover_attempts"] += 1
                await asyncio.sleep(min(0.1, max(0, deadline - loop.time())))
                html_text = await page.content()
        except Exception:
            continue
        updated = extract_comment_author_growth(
            target,
            page.url,
            html_text,
            network_identity,
        )
        if _comment_growth_identity_conflict(updated):
            return updated
        if updated.identity_verified:
            result = updated
            if any(
                candidate.field_name in {"global_growth_level", "global_growth_icon_url"}
                for candidate in updated.candidates
            ):
                return updated
    return result


def _merge_dom_results(
    current: DOMExtractionResult | None,
    auxiliary: DOMExtractionResult,
) -> DOMExtractionResult:
    results = [
        result
        for result in (current, auxiliary)
        if result is not None and result.identity_verified
    ]
    candidates = []
    outcomes = {}
    for result in results:
        candidates.extend(result.candidates)
        outcomes.update(result.field_outcomes)
    candidate_fields = {candidate.field_name for candidate in candidates}
    for field_name in candidate_fields:
        outcomes.pop(field_name, None)
    return DOMExtractionResult("ok", None, bool(results), tuple(candidates), outcomes)


async def _hover_growth_and_extract_dom(
    page,
    target: Target,
    current: DOMExtractionResult,
    network_results,
    deadline: float,
    state: dict[str, Any],
) -> DOMExtractionResult:
    growth_fields = {"global_growth_level", "global_growth_icon_url"}
    if not set(target.requested_fields) & growth_fields:
        return current
    if any(candidate.field_name in growth_fields for result in network_results for candidate in result.candidates):
        return current
    if any(candidate.field_name in growth_fields for candidate in current.candidates):
        return current

    try:
        if target.target_type == "post":
            owner = page.locator(f'.pb-comment-item[data-id="{target.pid}"]')
        elif target.target_type == "comment":
            parent = page.locator(f'.pb-comment-item[data-id="{target.parent_post_pid}"]')
            if await parent.count() != 1:
                return current
            owner = parent.locator(
                f':scope .pb-lzl-item[data-cid="{target.cid}"], '
                f':scope .pb-lzl-item[data-comment-id="{target.cid}"], '
                f':scope .pb-lzl-item[data-id="{target.cid}"], '
                f':scope .pb-lzl-item[cid="{target.cid}"]'
            )
        else:
            owner = page.locator(
                f'.image-text:has(.pb-content-wrap [tid="{target.tid}"][fid="{target.fid}"])'
            )
        if await owner.count() != 1:
            return current
        headers = owner.locator(":scope > .head-line.user-info")
        if await headers.count() != 1:
            return current
        references = headers.locator(
            ".icon_tshows.tooltip__reference, .icon_tshows .tooltip__reference"
        )
        reference_count = min(3, await references.count())
    except Exception:
        return current

    result = current
    for index in range(reference_count):
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            break
        try:
            await references.nth(index).hover(timeout=max(1, min(1000, int(remaining * 1000))))
            state["growth_hover_attempts"] += 1
            await asyncio.sleep(min(0.1, max(0, deadline - asyncio.get_running_loop().time())))
            updated = _extract_dom_or_empty(target, page.url, await page.content())
        except Exception:
            continue
        if updated.identity_verified:
            result = updated
            if any(candidate.field_name in growth_fields for candidate in updated.candidates):
                return updated
    return result


def _identity_methods(target, network_results, dom_result) -> tuple[str, ...]:
    methods = {
        method
        for result in network_results
        for candidate in result.candidates
        for method in candidate.identity.match_methods
    }
    if (
        target.target_type == "thread"
        and any(result.status == "ok" and result.identity_verified for result in network_results)
    ):
        # extract_page_pc_thread_counts returns ok only after its exact TID/FID,
        # creator, and first-floor author checks have all passed.
        methods.update(
            {
                "response_forum_id",
                "response_thread_id",
                "thread_post_id_matches_first_floor_id",
                "response_author_id",
            }
        )
    if dom_result is not None:
        methods.update(
            method
            for candidate in dom_result.candidates
            for method in candidate.identity.match_methods
        )
    return tuple(sorted(methods))


def _target_page_url(target: Target, page_number: int) -> str:
    if target.target_type == "post":
        query = {"pid": target.pid}
    elif target.target_type == "comment":
        query = {"pid": target.parent_post_pid}
    else:
        query = {"pn": page_number}
    return f"https://tieba.baidu.com/p/{target.tid}?{urlencode(query)}"


def _merge_candidates(network_results, dom_result):
    candidates = [candidate for result in network_results for candidate in result.candidates]
    if dom_result is not None and dom_result.identity_verified:
        candidates.extend(dom_result.candidates)
    candidates.sort(
        key=lambda item: (
            0 if item.source_path.startswith("page_pc.") else 1 if item.source_kind == "web_network" else 2
        )
    )
    merged = []
    for candidate in candidates:
        if any(
            existing.field_name == candidate.field_name
            and existing.normalized_value == candidate.normalized_value
            for existing in merged
        ):
            continue
        merged.append(candidate)
    return merged


def _request_key(request):
    return getattr(request, "_impl_obj", request)


def _remove_page_listener(page, event: str, callback) -> None:
    remover = getattr(page, "remove_listener", None)
    if remover is not None:
        remover(event, callback)


async def _await_cleanup(task: asyncio.Task):
    """Finish essential cleanup under cancellation, then preserve cancellation."""
    interrupted = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.cancelled():
                raise
            interrupted = True
    if task.cancelled():
        raise asyncio.CancelledError
    result = task.result()
    if interrupted:
        raise asyncio.CancelledError
    return result


async def _cleanup_capture_tasks(
    response_tasks: set[asyncio.Task], callback_tasks: set[asyncio.Task]
) -> None:
    responses = tuple(response_tasks)
    for task in responses:
        if not task.done():
            task.cancel()
    if responses:
        await asyncio.gather(*responses, return_exceptions=True)

    callbacks = tuple(callback_tasks)
    if callbacks:
        _done, pending = await asyncio.wait(
            callbacks, timeout=_CALLBACK_CLEANUP_TIMEOUT_SECONDS
        )
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)


def _is_document_request(request) -> bool:
    try:
        return request.resource_type == "document"
    except Exception:
        return False


async def _page_gate_reason(page) -> str | None:
    parsed = urlparse(page.url)
    host = (parsed.hostname or "").lower()
    try:
        port = parsed.port
    except ValueError:
        return None
    if (
        parsed.scheme.lower() != "https"
        or host not in {"tieba.baidu.com", "www.tieba.baidu.com", "passport.baidu.com", "wappass.baidu.com"}
        or parsed.username is not None
        or parsed.password is not None
        or port not in {None, 443}
    ):
        return None
    if host == "passport.baidu.com":
        return "needs_login"
    if host == "wappass.baidu.com" and any(
        marker in parsed.path.lower() for marker in ("verify", "captcha", "appeal")
    ):
        return "security_verification"
    title = " ".join((await page.title()).split())
    if title in {"百度账号登录", "百度帐号登录", "百度登录", "贴吧登录"}:
        return "needs_login"
    if title in {"百度安全验证", "安全验证", "百度安全中心验证"}:
        return "security_verification"
    return None


def _page_url_class(page_url: str) -> str:
    try:
        parsed = urlparse(page_url)
        host = (parsed.hostname or "").lower()
    except Exception:
        return "other"
    if parsed.scheme.lower() != "https" or host not in {
        "tieba.baidu.com",
        "www.tieba.baidu.com",
        "passport.baidu.com",
        "wappass.baidu.com",
    }:
        return "other"
    path = parsed.path.lower()
    if host in {"passport.baidu.com", "wappass.baidu.com"} or any(
        marker in path for marker in ("verify", "captcha", "appeal")
    ):
        return "official_gate"
    parts = path.strip("/").split("/")
    if (
        host in {"tieba.baidu.com", "www.tieba.baidu.com"}
        and len(parts) == 2
        and parts[0] == "p"
        and parts[1].isdigit()
    ):
        return "official_thread"
    return "other"


def _page_content_unavailable_reason(page_url: str, html_text: str) -> str | None:
    if _page_url_class(page_url) != "official_thread" or not isinstance(html_text, str) or not html_text:
        return None
    if any(marker in html_text for marker in _LIVE_CONTENT_OWNER_MARKERS):
        return None
    if any(marker in html_text for marker in _DELETED_THREAD_PAGE_MARKERS):
        return "thread_deleted_or_unavailable"
    return None


async def _page_readiness_diagnostics(
    page,
    target: Target,
    state: dict[str, Any],
    *,
    headless: bool,
    max_pages: int,
    max_expansions: int,
) -> dict[str, Any]:
    selectors = {
        "thread": _THREAD_READINESS_SELECTORS,
        "post": _POST_READINESS_SELECTORS,
        "comment": _COMMENT_READINESS_SELECTORS,
    }[target.target_type]
    page_count = state.get("pages", 0)
    expansion_count = state.get("expansions", 0)
    diagnostics: dict[str, Any] = {
        "readiness_diagnostic_status": "unavailable",
        "readiness_url_class": "other",
        "readiness_document_state": "unknown",
        "readiness_step": state.get("readiness_step")
        if state.get("readiness_step") in {"content_snapshot", "target_check", "selector_wait"}
        else "unknown",
        "readiness_headed": not headless,
        "readiness_main_document_status_known": False,
        "readiness_budget_pages_limit": max_pages,
        "readiness_budget_pages_exhausted": page_count >= max_pages,
        "readiness_budget_expansions_limit": max_expansions,
        "readiness_budget_expansions_exhausted": expansion_count >= max_expansions,
        "readiness_resource_request_budget": "unknown",
    }
    status = state.get("main_document_status")
    if type(status) is int and 100 <= status <= 599:
        diagnostics["readiness_main_document_status"] = status
        diagnostics["readiness_main_document_status_known"] = True
    for name in (
        "requests",
        "observed_subresource_requests",
        "page_pc_requests",
        "nested_floor_requests",
        "user_card_requests",
        "budgeted_actions",
    ):
        value = state.get(name)
        if type(value) is int and value >= 0:
            diagnostics[f"readiness_{name}"] = value

    try:
        page_url = page.url
        diagnostics["readiness_url_class"] = _page_url_class(page_url)
    except Exception:
        page_url = ""

    try:
        async with asyncio.timeout(_PAGE_READINESS_DIAGNOSTIC_TIMEOUT_SECONDS):
            gate_reason = await _page_gate_reason(page)
            if gate_reason:
                diagnostics["readiness_url_class"] = "official_gate"
                diagnostics["readiness_diagnostic_status"] = "gate"
                diagnostics["readiness_gate_reason"] = gate_reason
                return diagnostics
            result = await page.evaluate(
                _PAGE_READINESS_DIAGNOSTIC_SCRIPT,
                list(selectors),
            )
            if not isinstance(result, dict):
                return diagnostics
            ready_state = result.get("readyState")
            if ready_state in {"loading", "interactive", "complete"}:
                diagnostics["readiness_document_state"] = ready_state
            selector_results = result.get("selectors")
            if isinstance(selector_results, dict):
                for key, _selector in selectors:
                    counts = selector_results.get(key)
                    if not isinstance(counts, dict):
                        continue
                    for metric in ("count", "visible"):
                        value = counts.get(metric)
                        if type(value) is int and value >= 0:
                            diagnostics[f"readiness_{key}_{metric}"] = value
            gate_reason = await _page_gate_reason(page)
            if gate_reason:
                diagnostics["readiness_url_class"] = "official_gate"
                diagnostics["readiness_diagnostic_status"] = "gate"
                diagnostics["readiness_gate_reason"] = gate_reason
            else:
                diagnostics["readiness_diagnostic_status"] = "ok"
    except Exception:
        return diagnostics
    return diagnostics


async def _unroute_context(context: Any) -> None:
    """Best-effort route handler teardown before closing a Playwright context."""
    unroute_all = getattr(context, "unroute_all", None)
    if not callable(unroute_all):
        return
    try:
        try:
            result = unroute_all(behavior="ignoreErrors")
        except TypeError:
            result = unroute_all()
        if asyncio.iscoroutine(result):
            await asyncio.wait_for(result, timeout=2.0)
    except Exception:
        pass


def _is_browser_closed_error(error: BaseException) -> bool:
    if type(error).__name__ == "TargetClosedError":
        return True
    message = str(error).lower()
    return any(marker in message for marker in _BROWSER_CLOSED_ERROR_MARKERS)


def _is_context_connected(context: Any) -> bool:
    if context is None:
        return False
    browser = getattr(context, "browser", None)
    is_connected = getattr(browser, "is_connected", None)
    if callable(is_connected):
        try:
            return bool(is_connected())
        except Exception:
            return False
    return True


def _looks_like_timeout(error: Exception) -> bool:
    return "timeout" in type(error).__name__.lower() or "timed out" in str(error).lower()


def _record_transport_error(state: dict[str, Any], error: BaseException, component: str) -> None:
    state["transport_error_type"] = type(error).__name__
    state["transport_component"] = component
    state["transport_error_at"] = datetime.now(UTC).isoformat()


def _reject_default_chrome_profile(path: Path) -> None:
    resolved = path.expanduser().resolve()
    home = Path.home().resolve()
    default_roots = (
        home / ".config" / "google-chrome",
        home / ".config" / "chromium",
        home / "Library" / "Application Support" / "Google" / "Chrome",
    )
    windows_default_root = home / "AppData" / "Local" / "Google" / "Chrome" / "User Data"
    if any(resolved == root or root in resolved.parents for root in (*default_roots, windows_default_root)):
        raise BrowserProviderConfigurationError("the user's default Chrome profile cannot be used")
