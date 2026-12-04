-- Optional manual reference for the two indexes measured on isolated P0 clones.
-- This file is not imported by migrations or application startup and has not been
-- executed against production. Any future non-clone use needs separate approval.
--
-- Run each CREATE INDEX CONCURRENTLY outside BEGIN/COMMIT, in autocommit mode.
-- Before execution, verify the target database and public schema, disk headroom,
-- and an acceptable I/O window. Check any same-name index definition and its
-- indisvalid/indisready state; do not treat IF NOT EXISTS as definition validation.
-- Run this preflight separately and inspect its output before either CREATE:
-- SELECT c.relname, i.indisvalid, i.indisready, pg_get_indexdef(c.oid),
--        pg_get_expr(i.indpred, i.indrelid)
-- FROM pg_class AS c JOIN pg_index AS i ON i.indexrelid = c.oid
-- JOIN pg_namespace AS n ON n.oid = c.relnamespace
-- WHERE n.nspname = 'public'
--   AND c.relname IN ('ix_rwt_exhausted_sweep_p0', 'ix_rwt_ip_only_lease_p0');

SET lock_timeout = '5s';
SET statement_timeout = '30min';

CREATE INDEX CONCURRENTLY ix_rwt_exhausted_sweep_p0
ON public.research_web_enrichment_task (run_id, lease_until)
WHERE attempts >= max_attempts
  AND status IN ('pending_web', 'failed_retryable', 'running');

CREATE INDEX CONCURRENTLY ix_rwt_ip_only_lease_p0
ON public.research_web_enrichment_task
USING btree (
    run_id,
    attempts,
    priority DESC,
    target_type,
    tid,
    parent_post_pid,
    target_id,
    created_at,
    task_key
)
WHERE attempts < max_attempts
  AND status IN ('pending_web', 'failed_retryable', 'running')
  AND target_type IN ('thread', 'post')
  AND replace((requested_fields_json)::character varying, ' ', '') = '["ip_location_text"]';

SELECT c.relname AS index_name,
       i.indisvalid AS valid,
       i.indisready AS ready,
       pg_get_indexdef(c.oid) AS definition,
       pg_get_expr(i.indpred, i.indrelid) AS predicate
FROM pg_class AS c
JOIN pg_index AS i ON i.indexrelid = c.oid
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relname IN ('ix_rwt_exhausted_sweep_p0', 'ix_rwt_ip_only_lease_p0')
ORDER BY c.relname;

-- Manual rollback only, after separately authorized change review. Each command
-- must also run outside BEGIN/COMMIT. These names are only the new P0 indexes.
-- DROP INDEX CONCURRENTLY IF EXISTS public.ix_rwt_ip_only_lease_p0;
-- DROP INDEX CONCURRENTLY IF EXISTS public.ix_rwt_exhausted_sweep_p0;
