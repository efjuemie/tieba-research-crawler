# Reply backfill repeat-boundary resume

The saved reply-list checkpoint showed page 1003 at duplicate streak 1, page 1004 at streak 2, and page 1005 paused at streak 3 with `high_duplicate_pause_reason=three_consecutive_pages_at_least_90_percent_seen`. Page 1005 retained `next_page=1006`, `total_pages=3304`, and `has_more=true`; this is a saved safety boundary, not a completed forum scan.

The scheduler now treats only a contract-valid saved reply checkpoint with that exact trusted reason, streak at least 3, and no untrusted terminal reason as a controlled list pause. It preserves the checkpoint and leaves the run incomplete while the normal recovery, comment dispatch, and WEB drain finish. Unknown or untrusted cursors and real stream/auth/database failures still fail normally.

The two approved lease indexes were verified valid and ready: `ix_rwt_exhausted_sweep_p0` and `ix_rwt_ip_only_lease_p0`. `drain-pending` is not an equivalent resume command: it uses separate scope/time limits and does not preserve the reply-backfill filters and worker options. Resume the same run with the original CLI and opt-in flags (the process reads these on startup):

```powershell
$env:WEB_FALLBACK__FORCE_EXHAUSTION_CUSTOM_PLAN = 'true'
$env:WEB_FALLBACK__USE_IP_ONLY_INDEX_GUARD = 'true'
Set-Location 'C:\Users\efjuemie\Documents\ChatGPT\tieba-data-mining'
& '.\.venv\Scripts\python.exe' main.py --mode backfill --resume --run-id 43f340ad-66c4-493f-91c7-fc5612b5b93f --backfill-sort reply
```

This task did not start the crawler or change configuration, checkpoint, run status, or database rows.
