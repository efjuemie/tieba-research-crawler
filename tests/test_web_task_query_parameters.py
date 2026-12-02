from datetime import datetime

from sqlalchemy import and_, select
from sqlalchemy.dialects import postgresql
from tiebameow.models.orm import Thread
from tiebameow.utils.time_utils import SHANGHAI_TZ

from scripts.web_leasing_experiment import priority_key_statement
from src.research.models import ResearchComment, ResearchWebEnrichmentTask
from src.research.web_fallback.tasks import _membership_predicate


def test_postgresql_web_enrichment_lists_use_one_array_bind_each():
    tids = list(range(4_889))
    parent_pids = list(range(27_882))
    cids = [1]
    statement = select(ResearchComment.cid).where(
        _membership_predicate(ResearchComment.tid, tids, use_postgres_array=True),
        _membership_predicate(ResearchComment.parent_post_pid, parent_pids, use_postgres_array=True),
        _membership_predicate(ResearchComment.cid, cids, use_postgres_array=True),
    )

    compiled = statement.compile(dialect=postgresql.dialect())

    assert len(compiled.params) == 3
    assert str(compiled).count("ANY (") == 3
    assert sorted(len(value) for value in compiled.params.values()) == [1, 4_889, 27_882]


def test_postgresql_priority_lease_locks_limited_candidate_keys_in_one_query():
    task = ResearchWebEnrichmentTask
    eligible = and_(
        task.run_id == "run-web-001",
        task.status == "pending_web",
        task.attempts < task.max_attempts,
    )
    statement = priority_key_statement(
        eligible=eligible,
        cutoff=datetime(2021, 1, 1, tzinfo=SHANGHAI_TZ),
        limit=8,
    )

    compiled = statement.compile(dialect=postgresql.dialect())
    sql = str(compiled)

    assert "FOR UPDATE OF research_web_enrichment_task SKIP LOCKED" in sql
    assert sql.index("LIMIT") < sql.index("FOR UPDATE")
    assert "OFFSET" not in sql
    assert "DISTINCT" not in sql
    assert sql.count("SELECT") == 2  # the outer candidate query and its correlated year EXISTS
    assert Thread.__tablename__ in sql
    assert any(value == datetime(2021, 1, 1, tzinfo=SHANGHAI_TZ) for value in compiled.params.values())
