from __future__ import annotations

import argparse
from datetime import UTC, datetime

import pytest

from scripts import benchmark_web_leasing as benchmark

TEST_URL = "postgresql+asyncpg://postgres@127.0.0.1:55432/tieba_p0_lease_test"


def test_validate_test_url_accepts_only_explicit_local_clone() -> None:
    parsed = benchmark.validate_database_url(TEST_URL)

    assert parsed.database == "tieba_p0_lease_test"
    assert parsed.host == "127.0.0.1"
    assert parsed.port == 55432


def test_cli_exposes_only_the_public_baseline_callable() -> None:
    assert benchmark.STRATEGIES == ("baseline",)
    assert benchmark.lease_callable_for_strategy("baseline") is benchmark.lease_web_enrichment_tasks
    with pytest.raises(ValueError, match="unknown benchmark strategy"):
        benchmark.lease_callable_for_strategy("set-membership")


@pytest.mark.parametrize(
    "value",
    [
        "sqlite+aiosqlite:///tmp/lease.db",
        "postgresql+asyncpg://postgres@127.0.0.1:5432/tieba_data",
        "postgresql+asyncpg://postgres@127.0.0.1:55432/tieba_data",
        "postgresql+asyncpg://postgres@localhost:55432/tieba_p0_lease_test",
        "postgresql+asyncpg://postgres:secret@127.0.0.1:55432/tieba_p0_lease_test",
    ],
)
def test_validate_test_url_rejects_nonclone_targets(value: str) -> None:
    with pytest.raises(benchmark.BenchmarkSafetyError) as error:
        benchmark.validate_database_url(value)

    assert "secret" not in str(error.value)
    assert value not in str(error.value)


def test_resolve_database_url_rejects_fallback_and_missing_value() -> None:
    with pytest.raises(benchmark.BenchmarkSafetyError):
        benchmark.resolve_database_url("DATABASE_URL", environ={"DATABASE_URL": TEST_URL})
    with pytest.raises(benchmark.BenchmarkSafetyError):
        benchmark.resolve_database_url(benchmark.DATABASE_URL_ENV, environ={})


def test_resolve_pgdata_requires_existing_dedicated_directory(tmp_path) -> None:
    clone_dir = tmp_path / "clone" / "pgdata"
    clone_dir.mkdir(parents=True)

    assert benchmark.resolve_pgdata(
        benchmark.PGDATA_ENV,
        environ={benchmark.PGDATA_ENV: str(clone_dir)},
    ) == clone_dir.resolve()

    with pytest.raises(benchmark.BenchmarkSafetyError):
        benchmark.resolve_pgdata(benchmark.PGDATA_ENV, environ={})
    with pytest.raises(benchmark.BenchmarkSafetyError):
        benchmark.resolve_pgdata(
            benchmark.PGDATA_ENV,
            environ={benchmark.PGDATA_ENV: str(tmp_path / "missing")},
        )


def test_resolve_pgdata_rejects_original_local_postgres_directory(tmp_path) -> None:
    original_path = tmp_path / ".local" / "postgresql" / "data"
    original_path.mkdir(parents=True)

    with pytest.raises(benchmark.BenchmarkSafetyError):
        benchmark.resolve_pgdata(
            benchmark.PGDATA_ENV,
            environ={benchmark.PGDATA_ENV: str(original_path)},
        )


def test_validate_database_identity_requires_clone_port_path_and_schema(tmp_path) -> None:
    expected_url = benchmark.validate_database_url(TEST_URL)
    common = {
        "actual_database": "tieba_p0_lease_test",
        "actual_port": 55432,
        "actual_data_directory": str(tmp_path),
        "actual_schema": "public",
        "expected_url": expected_url,
        "expected_data_directory": tmp_path,
    }

    benchmark.validate_database_identity(**common)

    for changes in (
        {"actual_database": "tieba_data"},
        {"actual_port": 5432},
        {"actual_data_directory": str(tmp_path / "other")},
        {"actual_schema": "research"},
    ):
        with pytest.raises(benchmark.BenchmarkSafetyError):
            benchmark.validate_database_identity(**(common | changes))


def test_exhaustion_sql_is_not_misclassified_as_candidate_sql() -> None:
    assert (
        benchmark._classify_statement(
            "SELECT task_key FROM research_web_enrichment_task "
            "WHERE attempts < max_attempts FOR UPDATE SKIP LOCKED"
        )
        == "candidate"
    )
    assert (
        benchmark._classify_statement(
            "SELECT task_key FROM research_web_enrichment_task "
            "WHERE attempts >= max_attempts AND status = ANY($1)"
        )
        == "exhaustion"
    )
    assert benchmark._classify_statement("UPDATE research_web_enrichment_task SET attempts=1") == "write"


def test_execute_literal_quotes_values_and_keeps_parameter_types() -> None:
    assert (
        benchmark._execute_literal("pending_web' OR TRUE --", "character varying")
        == "'pending_web'' OR TRUE --'::character varying"
    )
    assert (
        benchmark._execute_literal(
            ["pending_web", "failed_retryable"], "character varying[]"
        )
        == "ARRAY['pending_web'::character varying, 'failed_retryable'::character varying]"
        "::character varying[]"
    )


def test_parse_now_requires_timezone_and_normalizes_to_utc() -> None:
    value = benchmark._parse_now("2026-12-04T01:02:03+08:00")

    assert value == datetime(2026, 12, 3, 17, 2, 3, tzinfo=UTC)
    with pytest.raises(argparse.ArgumentTypeError):
        benchmark._parse_now("2026-12-04T01:02:03")


def test_cutoff_uses_shanghai_year_boundary() -> None:
    assert benchmark.cutoff_for_year(2021).isoformat() == "2021-01-01T00:00:00+08:00"
