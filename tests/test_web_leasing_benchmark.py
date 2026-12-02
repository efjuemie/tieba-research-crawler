"""Safety and CLI contract tests for the isolated PostgreSQL benchmark."""

from datetime import datetime

import pytest
from sqlalchemy.dialects.postgresql.asyncpg import dialect as asyncpg_dialect
from sqlalchemy.engine import make_url

from scripts.benchmark_web_leasing import (
    BenchmarkSafetyError,
    _classify_statement,
    build_explain_statements,
    build_parser,
    cutoff_for_year,
    interleaved_schedule,
    resolve_database_url,
    summarize_samples,
    temporary_unknown_year_fixture,
    validate_database_identity,
    validate_database_url,
)


def test_benchmark_cli_requires_the_isolated_database_variable_and_positive_samples():
    parser = build_parser()

    with pytest.raises(SystemExit):
        parser.parse_args(
            [
                "--database-url-env",
                "DATABASE_URL",
                "--run-id",
                "run-1",
                "--priority-min-thread-year",
                "2021",
                "--prioritize-comments",
                "--samples",
                "30",
                "--strategy",
                "tiered",
            ]
        )

    with pytest.raises(SystemExit):
        parser.parse_args(
            [
                "--database-url-env",
                "TIEBA_LEASE_TEST_DATABASE_URL",
                "--run-id",
                "run-1",
                "--priority-min-thread-year",
                "2021",
                "--prioritize-comments",
                "--samples",
                "0",
                "--strategy",
                "tiered",
            ]
        )


def test_resolve_database_url_rejects_a_missing_env_without_echoing_values():
    with pytest.raises(BenchmarkSafetyError, match="environment variable") as error:
        resolve_database_url(
            "TIEBA_LEASE_TEST_DATABASE_URL",
            environ={},
        )
    assert "postgresql" not in str(error.value)


@pytest.mark.parametrize(
    "value",
    [
        "sqlite+aiosqlite:///benchmark.db",
        "postgresql+psycopg://user:secret@localhost/tieba_data_lease_test",
        "postgresql+asyncpg://user:secret@localhost/tieba_data",
    ],
)
def test_validate_database_url_rejects_unsafe_targets_without_echoing_url(value):
    with pytest.raises(BenchmarkSafetyError) as error:
        validate_database_url(value)

    assert value not in str(error.value)
    assert "secret" not in str(error.value)


def test_validate_database_url_accepts_only_asyncpg_on_lease_test_database():
    value = "postgresql+asyncpg://user:secret@127.0.0.1:55432/tieba_data_lease_test"

    parsed = validate_database_url(value)

    assert parsed.drivername == "postgresql+asyncpg"
    assert parsed.database == "tieba_data_lease_test"
    assert "secret" not in parsed.render_as_string(hide_password=True)


def test_database_identity_must_match_the_isolated_url_database():
    expected = make_url(
        "postgresql+asyncpg://user@127.0.0.1/tieba_data_lease_test"
    )

    validate_database_identity("tieba_data_lease_test", expected)

    with pytest.raises(BenchmarkSafetyError):
        validate_database_identity("tieba_data", expected)
    with pytest.raises(BenchmarkSafetyError):
        validate_database_identity("other_lease_test", expected)


def test_year_cutoff_uses_main_shanghai_midnight_semantics():
    cutoff = cutoff_for_year(2021)

    assert cutoff == datetime.fromisoformat("2021-01-01T00:00:00+08:00")
    assert cutoff.utcoffset().total_seconds() == 8 * 60 * 60


@pytest.mark.parametrize("year", [1989, 2101])
def test_year_cutoff_rejects_values_outside_main_cli_range(year):
    with pytest.raises(ValueError, match="priority year"):
        cutoff_for_year(year)


def test_summary_uses_linear_percentiles_for_overall_and_candidate_timing():
    summary = summarize_samples(
        [
            {"total_ms": 10.0, "candidate_ms": 5.0},
            {"total_ms": 20.0, "candidate_ms": 15.0},
            {"total_ms": 30.0, "candidate_ms": 25.0},
        ]
    )

    assert summary["sample_count"] == 3
    assert summary["total_ms"] == {"p50": 20.0, "p95": 29.0, "max": 30.0}
    assert summary["candidate_ms"] == pytest.approx({"p50": 15.0, "p95": 24.0})


def test_interleaved_schedule_alternates_the_first_strategy_by_pair():
    assert interleaved_schedule(2) == [
        (1, 1, "tiered"),
        (1, 2, "priority-keys"),
        (2, 1, "priority-keys"),
        (2, 2, "tiered"),
    ]


def test_interleaved_schedule_accepts_the_old_tids_probe_arm():
    assert interleaved_schedule(
        2,
        ("tiered", "priority-keys", "priority-preaggregated-old-tids"),
    ) == [
        (1, 1, "tiered"),
        (1, 2, "priority-keys"),
        (1, 3, "priority-preaggregated-old-tids"),
        (2, 1, "priority-preaggregated-old-tids"),
        (2, 2, "priority-keys"),
        (2, 3, "tiered"),
    ]


def test_three_arm_schedule_assigns_distinct_sample_worker_indices():
    schedule = interleaved_schedule(
        2,
        ("tiered", "priority-keys", "priority-preaggregated-old-tids"),
    )
    indices = [(pair - 1) * 3 + order for pair, order, _ in schedule]

    assert indices == [1, 2, 3, 4, 5, 6]


def test_interleaved_schedule_rejects_nonpositive_sample_counts():
    with pytest.raises(ValueError, match="samples must be positive"):
        interleaved_schedule(0)


def test_explain_shapes_keep_locking_and_old_tid_aggregation_explicit():
    statements = build_explain_statements(
        run_id="run-1",
        now=datetime.fromisoformat("2026-12-02T15:03:00+00:00"),
        cutoff=cutoff_for_year(2021),
        limit=8,
    )
    compiled = {
        name: statement.compile(dialect=asyncpg_dialect())
        for name, statement in statements.items()
    }

    assert set(statements) == {
        "tiered_first_modern_comment",
        "priority_correlated_exists",
        "priority_preaggregated_old_tids",
    }
    assert "FOR UPDATE SKIP LOCKED" in compiled["tiered_first_modern_comment"].string
    assert "FOR UPDATE OF research_web_enrichment_task SKIP LOCKED" in compiled[
        "priority_correlated_exists"
    ].string
    assert "SELECT DISTINCT thread.tid" in compiled["priority_preaggregated_old_tids"].string
    assert all("LIMIT" in item.string for item in compiled.values())


def test_sql_timings_separate_exhaustion_scan_from_key_readback():
    assert _classify_statement(
        "SELECT research_web_enrichment_task.task_key FROM research_web_enrichment_task "
        "WHERE research_web_enrichment_task.task_key IN ($1)"
    ) == "readback"
    assert _classify_statement(
        "SELECT research_web_enrichment_task.task_key FROM research_web_enrichment_task "
        "WHERE research_web_enrichment_task.run_id = $1 AND attempts >= max_attempts"
    ) == "exhaustion"
    assert _classify_statement(
        "SELECT research_web_enrichment_task.task_key FROM research_web_enrichment_task "
        "WHERE research_web_enrichment_task.task_key IN ($1) AND attempts >= max_attempts"
    ) == "exhaustion"
    assert _classify_statement(
        "SELECT task_key FROM research_web_enrichment_task FOR UPDATE SKIP LOCKED"
    ) == "candidate"


def test_unknown_year_fixture_is_one_explicit_pending_row_for_rollback_only_scenario():
    now = datetime.fromisoformat("2026-12-02T15:03:00+00:00")

    fixture = temporary_unknown_year_fixture(now)

    assert len(fixture["task_key"]) == 64
    assert fixture["run_values"]["run_id"] == fixture["run_id"]
    assert fixture["task_values"]["task_key"] == fixture["task_key"]
    assert fixture["task_values"]["run_id"] == fixture["run_id"]
    assert fixture["task_values"]["status"] == "pending_web"
    assert fixture["task_values"]["attempts"] == 0
    assert fixture["tid"] == fixture["task_values"]["tid"] < 0
    assert fixture["task_values"]["requested_fields_json"] == ["ip_location_text"]
