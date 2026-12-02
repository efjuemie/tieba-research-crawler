"""Read-only logical hash comparison for isolated web leasing clone data."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

if TYPE_CHECKING:
    from collections.abc import Mapping

ALLOWED_ENV = {
    "TIEBA_LEASE_AUDIT_DATABASE_URL": "tieba_data_lease_audit_test",
    "TIEBA_LEASE_TEST_DATABASE_URL": "tieba_data_lease_test",
}


def _resolve_url(env_name: str, values: Mapping[str, str]) -> str:
    if env_name not in ALLOWED_ENV:
        raise ValueError("only the named isolated audit and lease-test URL variables are accepted")
    raw_url = values.get(env_name)
    if not raw_url:
        raise ValueError(f"required environment variable {env_name} is missing")
    try:
        url = make_url(raw_url)
    except Exception as error:
        raise ValueError(f"{env_name} is not a valid SQLAlchemy URL") from error
    if (
        url.drivername != "postgresql+asyncpg"
        or url.host not in {"127.0.0.1", "localhost"}
        or url.port != 55432
        or url.database != ALLOWED_ENV[env_name]
    ):
        raise ValueError(f"{env_name} must point to its exact isolated database on port 55432")
    return raw_url


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-env", choices=("TIEBA_LEASE_AUDIT_DATABASE_URL",), required=True)
    parser.add_argument("--candidate-env", choices=("TIEBA_LEASE_TEST_DATABASE_URL",), required=True)
    parser.add_argument("--output", type=Path, required=True)
    return parser


async def _database_manifest(raw_url: str, expected_database: str) -> dict[str, Any]:
    engine = create_async_engine(raw_url)
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                await connection.exec_driver_sql(
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
                )
                identity = (
                    await connection.execute(
                        text(
                            "SELECT current_database(), inet_server_port(), "
                            "current_setting('server_version'), "
                            "current_setting('transaction_read_only')"
                        )
                    )
                ).one()
                if (
                    identity[0] != expected_database
                    or identity[1] != 55432
                    or identity[3] != "on"
                ):
                    raise ValueError("connected database identity or read-only transaction check failed")

                table_names = list(
                    (
                        await connection.scalars(
                            text(
                                "SELECT table_name FROM information_schema.tables "
                                "WHERE table_schema='public' AND table_type='BASE TABLE' "
                                "ORDER BY table_name"
                            )
                        )
                    ).all()
                )
                quote = connection.dialect.identifier_preparer.quote
                tables: dict[str, dict[str, Any]] = {}
                for table_name in table_names:
                    columns = list(
                        (
                            await connection.scalars(
                                text(
                                    "SELECT column_name FROM information_schema.columns "
                                    "WHERE table_schema='public' AND table_name=:table_name "
                                    "ORDER BY ordinal_position"
                                ),
                                {"table_name": table_name},
                            )
                        ).all()
                    )
                    primary_key = list(
                        (
                            await connection.scalars(
                                text(
                                    "SELECT a.attname "
                                    "FROM pg_index AS i "
                                    "CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ordinality) "
                                    "JOIN pg_attribute AS a "
                                    "ON a.attrelid=i.indrelid AND a.attnum=k.attnum "
                                    "WHERE i.indisprimary AND i.indrelid=to_regclass(:table_name) "
                                    "ORDER BY k.ordinality"
                                ),
                                {"table_name": f"public.{quote(table_name)}"},
                            )
                        ).all()
                    )
                    schema_table = f"{quote('public')}.{quote(table_name)}"
                    alias = quote("row_data")
                    if primary_key:
                        order_by = ", ".join(f"{alias}.{quote(name)}" for name in primary_key)
                    else:
                        order_by = f"row_to_json({alias})::text"
                    statement = text(
                        f"SELECT row_to_json({alias})::text "
                        f"FROM {schema_table} AS {alias} ORDER BY {order_by}"
                    )
                    digest = hashlib.sha256()
                    row_count = 0
                    async with connection.stream(statement) as result:
                        async for row in result:
                            digest.update(row[0].encode("utf-8"))
                            digest.update(b"\n")
                            row_count += 1
                    tables[table_name] = {
                        "columns": columns,
                        "primary_key": primary_key,
                        "row_count": row_count,
                        "sha256": digest.hexdigest().upper(),
                    }

                return {
                    "database": expected_database,
                    "postgres_version": identity[2],
                    "transaction_read_only": identity[3],
                    "tables": tables,
                }
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


def _differences(baseline: dict[str, Any], candidate: dict[str, Any]) -> list[str]:
    table_names = sorted(set(baseline["tables"]) | set(candidate["tables"]))
    return [
        table_name
        for table_name in table_names
        if baseline["tables"].get(table_name) != candidate["tables"].get(table_name)
    ]


async def _run(args: argparse.Namespace) -> int:
    baseline_url = _resolve_url(args.baseline_env, os.environ)
    candidate_url = _resolve_url(args.candidate_env, os.environ)
    baseline = await _database_manifest(baseline_url, ALLOWED_ENV[args.baseline_env])
    candidate = await _database_manifest(candidate_url, ALLOWED_ENV[args.candidate_env])
    changed_tables = _differences(baseline, candidate)
    report = {
        "baseline_source": "full snapshot restored to a read-only audit database",
        "baseline": baseline,
        "candidate": candidate,
        "changed_tables": changed_tables,
        "equal": not changed_tables,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(
        f"baseline={baseline['database']} candidate={candidate['database']} "
        f"baseline_tables={len(baseline['tables'])} candidate_tables={len(candidate['tables'])} "
        f"changed_tables={len(changed_tables)} equal={not changed_tables}"
    )
    return 0 if not changed_tables else 1


def main() -> int:
    args = build_parser().parse_args()
    try:
        return asyncio.run(_run(args))
    except Exception as error:
        print(f"manifest failed: {type(error).__name__}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
