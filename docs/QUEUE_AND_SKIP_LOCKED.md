# Queue mechanics, `SKIP LOCKED`, backoff, and DLQ

## Job state machine

```text
queued ──(claim lease)──> processing ──(all stages succeed)──> active
   ^                          │  │
   │                          │  └──(permanent error)──> dead_letter
   │                          │                              │
   └──(backoff + jitter)──────┘                              │
   ^                                                         │
   └──────────────────(manual replay + optional patch)───────┘

Any non-tombstoned state ──(DELETE /api/documents/{doc_id})──> tombstoned
```

## PostgreSQL `FOR UPDATE SKIP LOCKED`

Multiple worker processes can poll `ingestq_claim_next_job` concurrently without blocking or double-claiming:

```sql
WITH next_job AS (
  SELECT id
  FROM public.ingestq_jobs
  WHERE workspace_id = p_workspace_id
    AND (
      (status = 'queued' AND next_run_at <= now())
      OR (status = 'processing' AND lease_expires_at < now())
    )
    AND (p_target_job_id IS NULL OR id = p_target_job_id)
  ORDER BY priority DESC, created_at ASC
  FOR UPDATE SKIP LOCKED
  LIMIT 1
)
UPDATE public.ingestq_jobs j
SET status = 'processing',
    worker_id = p_worker_id,
    attempt_count = j.attempt_count + 1,
    lease_expires_at = now() + make_interval(secs => p_lease_seconds),
    started_at = COALESCE(j.started_at, now()),
    updated_at = now()
FROM next_job
WHERE j.id = next_job.id
RETURNING j.*;
```

Two conditions make a row eligible:

1. Normal queue pickup: `status = 'queued'` and `next_run_at <= now()`.
2. Crash recovery: `status = 'processing'` and `lease_expires_at < now()`. If a worker dies mid-execution, the next healthy worker takes over the row automatically.

## SQLite WAL parity

Local mode uses SQLite with `PRAGMA journal_mode = WAL`, `PRAGMA busy_timeout = 5000`, and `BEGIN IMMEDIATE` transactions inside `claim_next_job`. Because `BEGIN IMMEDIATE` acquires the SQLite write lock before selecting and updating the row, concurrent threads and CLI workers cannot claim the same job.

## Exponential backoff with full jitter

When a transient failure occurs (`rate_limit_429`, `upstream_timeout`, `worker_lease_expired`):

- If `attempt_count < max_attempts`, the job returns to `queued`.
- Delay is computed as `random.uniform(0, min(max_delay, base_delay * 2^(attempt_count - 1)))`.
- With defaults (`base_delay = 2s`, `max_delay = 60s`, `max_attempts = 3`):
  - Attempt 1 failure waits between `0s` and `2s`.
  - Attempt 2 failure waits between `0s` and `4s`.
  - Attempt 3 failure transitions to `dead_letter`.

Full jitter spreads retries across the backoff window instead of synchronizing bursts against an upstream rate limit.

## Permanent vs transient errors

| Error code | Classification | Action |
| --- | --- | --- |
| `rate_limit_429` | Transient | Exponential backoff + jitter, then DLQ at `max_attempts` |
| `upstream_timeout` | Transient | Exponential backoff + jitter, then DLQ at `max_attempts` |
| `worker_lease_expired` | Transient (reclaimed) | Reclaimed by next worker tick after lease expires |
| `corrupt_encoding` | Permanent | Immediate DLQ; patch `encoding` to `latin-1` or `utf-8-replace` and replay |
| `encrypted_file` | Permanent | Immediate DLQ; upload decrypted PDF |
| `corrupt_pdf` | Permanent | Immediate DLQ; re-export PDF or override tier |
| `empty_document` | Permanent | Immediate DLQ; replace with non-empty file |
| `unsupported_mime` | Rejected at intake | HTTP `415` before queuing |

## DLQ replay semantics

Replaying a DLQ job:

1. Verifies the job is currently in `dead_letter` (returns HTTP `409` otherwise).
2. Merges safe override keys (`force_tier`, `encoding`, `simulate_recovery`, `max_attempts`) into `override_config`.
3. Resets `attempt_count = 0`, `status = 'queued'`, `next_run_at = now()`, clears `worker_id`, `lease_expires_at`, `error_code`, and `error_message`.
4. If `simulate_recovery = true`, clears `fault_mode` so a sandbox fault-injected job completes cleanly on replay.
5. Records a `replayed` event in `ingestq_events`.
