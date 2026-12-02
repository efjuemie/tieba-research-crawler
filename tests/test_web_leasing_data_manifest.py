import pytest
from sqlalchemy.engine import make_url

from scripts.web_leasing_data_manifest import _differences, _resolve_url


def test_manifest_accepts_only_its_exact_local_clone_urls():
    url = "postgresql+asyncpg://postgres@127.0.0.1:55432/tieba_data_lease_audit_test"

    assert make_url(
        _resolve_url("TIEBA_LEASE_AUDIT_DATABASE_URL", {"TIEBA_LEASE_AUDIT_DATABASE_URL": url})
    ).database == "tieba_data_lease_audit_test"


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+psycopg://postgres@127.0.0.1:55432/tieba_data_lease_audit_test",
        "postgresql+asyncpg://postgres@127.0.0.1:5432/tieba_data_lease_audit_test",
        "postgresql+asyncpg://postgres@example.invalid:55432/tieba_data_lease_audit_test",
        "postgresql+asyncpg://postgres@127.0.0.1:55432/tieba_data_lease_test",
    ],
)
def test_manifest_rejects_urls_outside_the_named_clone(url):
    with pytest.raises(ValueError, match="exact isolated database") as error:
        _resolve_url("TIEBA_LEASE_AUDIT_DATABASE_URL", {"TIEBA_LEASE_AUDIT_DATABASE_URL": url})

    assert url not in str(error.value)


def test_manifest_differences_report_changed_or_missing_tables():
    baseline = {
        "tables": {
            "attempt": {"row_count": 1, "sha256": "a"},
            "task": {"row_count": 2, "sha256": "b"},
        }
    }
    same = {"tables": {name: dict(value) for name, value in baseline["tables"].items()}}
    changed = {"tables": {**same["tables"], "task": {"row_count": 2, "sha256": "changed"}}}

    assert _differences(baseline, same) == []
    assert _differences(baseline, changed) == ["task"]
