-- ingestq isolated schema for PostgreSQL + Supabase
-- Uses pgvector (extensions schema), tsvector GIN, FOR UPDATE SKIP LOCKED leases,
-- atomic tombstones, SECURITY INVOKER RPCs, and workspace-scoped RLS policies.

CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA extensions;

-- 1. Visitor workspace registry
CREATE TABLE IF NOT EXISTS public.ingestq_workspaces (
  id text PRIMARY KEY CHECK (id ~ '^[a-zA-Z0-9_-]{8,64}$'),
  created_at timestamptz NOT NULL DEFAULT now(),
  last_seen_at timestamptz NOT NULL DEFAULT now()
);

-- 2. Documents registry (active and tombstoned)
CREATE TABLE IF NOT EXISTS public.ingestq_documents (
  workspace_id text NOT NULL REFERENCES public.ingestq_workspaces(id) ON DELETE CASCADE,
  doc_id text NOT NULL CHECK (length(doc_id) BETWEEN 1 AND 128),
  filename text NOT NULL,
  mime_type text NOT NULL,
  file_hash text NOT NULL,
  version integer NOT NULL DEFAULT 1 CHECK (version >= 1),
  status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'processing', 'active', 'dead_letter', 'tombstoned')),
  parse_tier text,
  page_count integer NOT NULL DEFAULT 1 CHECK (page_count >= 1),
  total_chunks integer NOT NULL DEFAULT 0 CHECK (total_chunks >= 0),
  dedup_skipped_chunks integer NOT NULL DEFAULT 0 CHECK (dedup_skipped_chunks >= 0),
  tokens_saved integer NOT NULL DEFAULT 0 CHECK (tokens_saved >= 0),
  cost_saved_usd numeric(12, 6) NOT NULL DEFAULT 0,
  parse_cost_usd numeric(12, 6) NOT NULL DEFAULT 0,
  baseline_ocr_cost_usd numeric(12, 6) NOT NULL DEFAULT 0,
  tombstoned_at timestamptz,
  tombstone_reason text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (workspace_id, doc_id)
);

CREATE INDEX IF NOT EXISTS idx_ingestq_documents_ws_status
  ON public.ingestq_documents (workspace_id, status, updated_at DESC);

-- 3. Durable job queue table with worker lease and retry metadata
CREATE TABLE IF NOT EXISTS public.ingestq_jobs (
  id text PRIMARY KEY,
  workspace_id text NOT NULL REFERENCES public.ingestq_workspaces(id) ON DELETE CASCADE,
  doc_id text NOT NULL,
  filename text NOT NULL,
  mime_type text NOT NULL,
  file_hash text NOT NULL,
  version integer NOT NULL DEFAULT 1 CHECK (version >= 1),
  raw_content_b64 text NOT NULL,
  size_bytes integer NOT NULL CHECK (size_bytes >= 0),
  status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'processing', 'active', 'dead_letter', 'tombstoned')),
  current_stage text NOT NULL DEFAULT 'queued',
  priority integer NOT NULL DEFAULT 50 CHECK (priority BETWEEN 1 AND 100),
  attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
  max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts BETWEEN 1 AND 10),
  worker_id text,
  lease_expires_at timestamptz,
  next_run_at timestamptz NOT NULL DEFAULT now(),
  error_code text,
  error_message text,
  remediation_hint text,
  fault_mode text,
  webhook_url text,
  idempotency_key text NOT NULL,
  override_config jsonb NOT NULL DEFAULT '{}'::jsonb,
  metrics_json jsonb NOT NULL DEFAULT '{}'::jsonb,
  started_at timestamptz,
  completed_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_ingestq_jobs_ws_idempotency
  ON public.ingestq_jobs (workspace_id, idempotency_key);

CREATE INDEX IF NOT EXISTS idx_ingestq_jobs_claimable
  ON public.ingestq_jobs (workspace_id, status, priority DESC, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_ingestq_jobs_doc_id
  ON public.ingestq_jobs (workspace_id, doc_id);

-- 4. Indexed chunks with SHA-256 content hash, pgvector HNSW, and tsvector GIN
CREATE TABLE IF NOT EXISTS public.ingestq_chunks (
  id text PRIMARY KEY,
  workspace_id text NOT NULL REFERENCES public.ingestq_workspaces(id) ON DELETE CASCADE,
  doc_id text NOT NULL,
  chunk_index integer NOT NULL CHECK (chunk_index >= 0),
  section_path text NOT NULL,
  content text NOT NULL,
  chunk_hash text NOT NULL,
  token_count integer NOT NULL DEFAULT 0 CHECK (token_count >= 0),
  parse_tier text NOT NULL,
  is_active boolean NOT NULL DEFAULT true,
  dedup_reused boolean NOT NULL DEFAULT false,
  tombstoned_at timestamptz,
  embedding extensions.vector(384) NOT NULL,
  tsv tsvector GENERATED ALWAYS AS (
    to_tsvector('english', coalesce(section_path, '') || ' ' || coalesce(content, '')) ||
    to_tsvector('simple', coalesce(section_path, '') || ' ' || coalesce(content, ''))
  ) STORED,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (workspace_id, doc_id, chunk_index)
);

CREATE INDEX IF NOT EXISTS idx_ingestq_chunks_ws_active_hash
  ON public.ingestq_chunks (workspace_id, chunk_hash)
  WHERE is_active = true;

CREATE INDEX IF NOT EXISTS idx_ingestq_chunks_ws_doc
  ON public.ingestq_chunks (workspace_id, doc_id, is_active);

CREATE INDEX IF NOT EXISTS idx_ingestq_chunks_hnsw
  ON public.ingestq_chunks
  USING hnsw (embedding extensions.vector_cosine_ops)
  WITH (m = 16, ef_construction = 64);

CREATE INDEX IF NOT EXISTS idx_ingestq_chunks_tsv_gin
  ON public.ingestq_chunks
  USING gin (tsv);

-- 5. Per-stage execution timeline events
CREATE TABLE IF NOT EXISTS public.ingestq_events (
  id bigserial PRIMARY KEY,
  job_id text NOT NULL,
  workspace_id text NOT NULL REFERENCES public.ingestq_workspaces(id) ON DELETE CASCADE,
  doc_id text NOT NULL,
  stage text NOT NULL,
  level text NOT NULL DEFAULT 'info' CHECK (level IN ('info', 'warn', 'error')),
  message text NOT NULL,
  duration_ms integer NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
  metadata_json jsonb NOT NULL DEFAULT '{}'::jsonb,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_ingestq_events_ws_job
  ON public.ingestq_events (workspace_id, job_id, created_at ASC);

-- 6. Immutable tombstone deletion ledger
CREATE TABLE IF NOT EXISTS public.ingestq_tombstones (
  id bigserial PRIMARY KEY,
  workspace_id text NOT NULL REFERENCES public.ingestq_workspaces(id) ON DELETE CASCADE,
  doc_id text NOT NULL,
  filename text NOT NULL,
  reason text NOT NULL,
  chunks_revoked integer NOT NULL DEFAULT 0 CHECK (chunks_revoked >= 0),
  previous_file_hash text,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_ingestq_tombstones_ws_created
  ON public.ingestq_tombstones (workspace_id, created_at DESC);

-- 7. Rate-limit buckets
CREATE TABLE IF NOT EXISTS public.ingestq_rate_limits (
  bucket_key text PRIMARY KEY,
  request_count integer NOT NULL DEFAULT 0,
  window_reset_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);

-- Enable Row Level Security on all tables
ALTER TABLE public.ingestq_workspaces ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.ingestq_documents ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.ingestq_jobs ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.ingestq_chunks ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.ingestq_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.ingestq_tombstones ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.ingestq_rate_limits ENABLE ROW LEVEL SECURITY;

-- Workspace-scoped RLS policies (created idempotently without DROP)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = 'public' AND tablename = 'ingestq_workspaces' AND policyname = 'ingestq_workspaces_scope') THEN
    CREATE POLICY ingestq_workspaces_scope ON public.ingestq_workspaces
      FOR ALL USING (id = current_setting('app.workspace_id', true))
      WITH CHECK (id = current_setting('app.workspace_id', true));
  END IF;

  IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = 'public' AND tablename = 'ingestq_documents' AND policyname = 'ingestq_documents_scope') THEN
    CREATE POLICY ingestq_documents_scope ON public.ingestq_documents
      FOR ALL USING (workspace_id = current_setting('app.workspace_id', true))
      WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
  END IF;

  IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = 'public' AND tablename = 'ingestq_jobs' AND policyname = 'ingestq_jobs_scope') THEN
    CREATE POLICY ingestq_jobs_scope ON public.ingestq_jobs
      FOR ALL USING (workspace_id = current_setting('app.workspace_id', true))
      WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
  END IF;

  IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = 'public' AND tablename = 'ingestq_chunks' AND policyname = 'ingestq_chunks_scope') THEN
    CREATE POLICY ingestq_chunks_scope ON public.ingestq_chunks
      FOR ALL USING (workspace_id = current_setting('app.workspace_id', true))
      WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
  END IF;

  IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = 'public' AND tablename = 'ingestq_events' AND policyname = 'ingestq_events_scope') THEN
    CREATE POLICY ingestq_events_scope ON public.ingestq_events
      FOR ALL USING (workspace_id = current_setting('app.workspace_id', true))
      WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
  END IF;

  IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = 'public' AND tablename = 'ingestq_tombstones' AND policyname = 'ingestq_tombstones_scope') THEN
    CREATE POLICY ingestq_tombstones_scope ON public.ingestq_tombstones
      FOR ALL USING (workspace_id = current_setting('app.workspace_id', true))
      WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
  END IF;

  IF NOT EXISTS (SELECT 1 FROM pg_policies WHERE schemaname = 'public' AND tablename = 'ingestq_rate_limits' AND policyname = 'ingestq_rate_limits_scope') THEN
    CREATE POLICY ingestq_rate_limits_scope ON public.ingestq_rate_limits
      FOR ALL USING (bucket_key = current_setting('app.rate_bucket', true))
      WITH CHECK (bucket_key = current_setting('app.rate_bucket', true));
  END IF;
END $$;

-- RPC 1: Ensure workspace exists
CREATE OR REPLACE FUNCTION public.ingestq_ensure_workspace(p_workspace_id text)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);
  INSERT INTO public.ingestq_workspaces (id, created_at, last_seen_at)
  VALUES (p_workspace_id, now(), now())
  ON CONFLICT (id) DO UPDATE SET last_seen_at = now();
END;
$$;

-- RPC 2: Idempotent enqueue job + document stub
CREATE OR REPLACE FUNCTION public.ingestq_enqueue_job(
  p_workspace_id text,
  p_job_id text,
  p_doc_id text,
  p_filename text,
  p_mime_type text,
  p_file_hash text,
  p_version integer,
  p_raw_content_b64 text,
  p_size_bytes integer,
  p_priority integer,
  p_max_attempts integer,
  p_idempotency_key text,
  p_fault_mode text DEFAULT NULL,
  p_webhook_url text DEFAULT NULL,
  p_override_config jsonb DEFAULT '{}'::jsonb
)
RETURNS TABLE (
  job jsonb,
  deduplicated_request boolean
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_existing public.ingestq_jobs%ROWTYPE;
  v_inserted public.ingestq_jobs%ROWTYPE;
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);

  INSERT INTO public.ingestq_workspaces (id, created_at, last_seen_at)
  VALUES (p_workspace_id, now(), now())
  ON CONFLICT (id) DO UPDATE SET last_seen_at = now();

  SELECT * INTO v_existing
  FROM public.ingestq_jobs j
  WHERE j.workspace_id = p_workspace_id
    AND j.idempotency_key = p_idempotency_key
  LIMIT 1;

  IF FOUND THEN
    RETURN QUERY SELECT to_jsonb(v_existing), true;
    RETURN;
  END IF;

  INSERT INTO public.ingestq_documents (
    workspace_id, doc_id, filename, mime_type, file_hash, version, status, updated_at
  )
  VALUES (
    p_workspace_id, p_doc_id, p_filename, p_mime_type, p_file_hash, p_version, 'queued', now()
  )
  ON CONFLICT (workspace_id, doc_id) DO UPDATE SET
    filename = EXCLUDED.filename,
    mime_type = EXCLUDED.mime_type,
    file_hash = EXCLUDED.file_hash,
    version = GREATEST(public.ingestq_documents.version, EXCLUDED.version),
    status = 'queued',
    tombstoned_at = NULL,
    tombstone_reason = NULL,
    updated_at = now();

  INSERT INTO public.ingestq_jobs (
    id, workspace_id, doc_id, filename, mime_type, file_hash, version,
    raw_content_b64, size_bytes, status, current_stage, priority,
    attempt_count, max_attempts, next_run_at, fault_mode, webhook_url,
    idempotency_key, override_config, created_at, updated_at
  )
  VALUES (
    p_job_id, p_workspace_id, p_doc_id, p_filename, p_mime_type, p_file_hash, p_version,
    p_raw_content_b64, p_size_bytes, 'queued', 'queued',
    LEAST(GREATEST(coalesce(p_priority, 50), 1), 100),
    0, LEAST(GREATEST(coalesce(p_max_attempts, 3), 1), 10),
    now(), p_fault_mode, p_webhook_url, p_idempotency_key,
    coalesce(p_override_config, '{}'::jsonb), now(), now()
  )
  ON CONFLICT (workspace_id, idempotency_key) DO NOTHING
  RETURNING * INTO v_inserted;

  IF v_inserted.id IS NULL THEN
    SELECT * INTO v_existing
    FROM public.ingestq_jobs j
    WHERE j.workspace_id = p_workspace_id
      AND j.idempotency_key = p_idempotency_key
    LIMIT 1;
    RETURN QUERY SELECT to_jsonb(v_existing), true;
    RETURN;
  END IF;

  INSERT INTO public.ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json)
  VALUES (
    v_inserted.id, p_workspace_id, p_doc_id, 'queued', 'info',
    format('Accepted %s (v%s, %s bytes) into queue', p_filename, p_version, p_size_bytes),
    0, jsonb_build_object('priority', v_inserted.priority, 'idempotency_key', left(p_idempotency_key, 12))
  );

  RETURN QUERY SELECT to_jsonb(v_inserted), false;
END;
$$;

-- RPC 3: Atomic job claim with FOR UPDATE SKIP LOCKED and expired lease recovery
CREATE OR REPLACE FUNCTION public.ingestq_claim_next_job(
  p_workspace_id text,
  p_worker_id text,
  p_lease_seconds integer DEFAULT 30,
  p_target_job_id text DEFAULT NULL
)
RETURNS TABLE (job jsonb, reclaimed_lease boolean)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_job_id text;
  v_prev_status text;
  v_job public.ingestq_jobs%ROWTYPE;
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);

  WITH next_job AS (
    SELECT j.id, j.status AS prev_status
    FROM public.ingestq_jobs j
    WHERE j.workspace_id = p_workspace_id
      AND (
        (j.status = 'queued' AND j.next_run_at <= now())
        OR (j.status = 'processing' AND j.lease_expires_at < now())
      )
      AND (p_target_job_id IS NULL OR j.id = p_target_job_id)
    ORDER BY j.priority DESC, j.created_at ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1
  )
  UPDATE public.ingestq_jobs target
  SET
    status = 'processing',
    worker_id = p_worker_id,
    attempt_count = target.attempt_count + 1,
    lease_expires_at = now() + make_interval(secs => GREATEST(coalesce(p_lease_seconds, 30), 5)),
    started_at = COALESCE(target.started_at, now()),
    updated_at = now()
  FROM next_job
  WHERE target.id = next_job.id
  RETURNING target.id, next_job.prev_status INTO v_job_id, v_prev_status;

  IF v_job_id IS NULL THEN
    RETURN;
  END IF;

  SELECT * INTO v_job
  FROM public.ingestq_jobs
  WHERE id = v_job_id;

  INSERT INTO public.ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json)
  VALUES (
    v_job.id, p_workspace_id, v_job.doc_id, 'claimed',
    CASE WHEN v_prev_status = 'processing' THEN 'warn' ELSE 'info' END,
    CASE
      WHEN v_prev_status = 'processing' THEN format('Reclaimed expired lease on attempt %s by %s', v_job.attempt_count, p_worker_id)
      ELSE format('Claimed lease on attempt %s by %s', v_job.attempt_count, p_worker_id)
    END,
    0,
    jsonb_build_object('worker_id', p_worker_id, 'reclaimed_lease', v_prev_status = 'processing')
  );

  RETURN QUERY SELECT to_jsonb(v_job), (v_prev_status = 'processing');
END;
$$;

-- RPC 4: Read active chunk hashes for SHA-256 deduplication lookup
CREATE OR REPLACE FUNCTION public.ingestq_get_active_hashes(
  p_workspace_id text,
  p_hashes text[]
)
RETURNS TABLE (
  chunk_hash text,
  embedding_text text,
  doc_id text,
  token_count integer
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);

  RETURN QUERY
  SELECT DISTINCT ON (c.chunk_hash)
    c.chunk_hash,
    c.embedding::text,
    c.doc_id,
    c.token_count
  FROM public.ingestq_chunks c
  WHERE c.workspace_id = p_workspace_id
    AND c.is_active = true
    AND c.chunk_hash = ANY(p_hashes)
  ORDER BY c.chunk_hash, c.updated_at DESC;
END;
$$;

-- RPC 5: Commit processed chunks, tombstone stale trailing indices, and finalize job/doc atomically
CREATE OR REPLACE FUNCTION public.ingestq_commit_job_success(
  p_workspace_id text,
  p_job_id text,
  p_doc_id text,
  p_parse_tier text,
  p_page_count integer,
  p_total_chunks integer,
  p_dedup_skipped integer,
  p_tokens_saved integer,
  p_cost_saved_usd numeric,
  p_parse_cost_usd numeric,
  p_baseline_ocr_cost_usd numeric,
  p_metrics_json jsonb,
  p_chunks jsonb
)
RETURNS integer
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_chunk jsonb;
  v_max_idx integer := -1;
  v_stale_count integer := 0;
  v_job_version integer;
  v_doc_status text;
  v_doc_version integer;
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);

  SELECT j.version INTO v_job_version
  FROM public.ingestq_jobs j
  WHERE j.workspace_id = p_workspace_id AND j.id = p_job_id
  FOR UPDATE;

  SELECT d.status, d.version INTO v_doc_status, v_doc_version
  FROM public.ingestq_documents d
  WHERE d.workspace_id = p_workspace_id AND d.doc_id = p_doc_id
  FOR UPDATE;

  IF v_doc_status = 'tombstoned' THEN
    UPDATE public.ingestq_jobs
    SET status = 'tombstoned',
        current_stage = 'tombstoned',
        worker_id = NULL,
        lease_expires_at = NULL,
        metrics_json = coalesce(p_metrics_json, '{}'::jsonb) || jsonb_build_object('skipped_reason', 'tombstoned_mid_flight'),
        updated_at = now()
    WHERE workspace_id = p_workspace_id AND id = p_job_id;
    RETURN -1;
  END IF;

  IF v_doc_status = 'active' AND v_job_version IS NOT NULL AND v_doc_version IS NOT NULL AND v_job_version < v_doc_version THEN
    UPDATE public.ingestq_jobs
    SET status = 'active',
        current_stage = 'active',
        worker_id = NULL,
        lease_expires_at = NULL,
        metrics_json = coalesce(p_metrics_json, '{}'::jsonb) || jsonb_build_object('skipped_reason', 'superseded_by_newer_version', 'superseded_by_version', v_doc_version),
        completed_at = now(),
        updated_at = now()
    WHERE workspace_id = p_workspace_id AND id = p_job_id;
    RETURN -1;
  END IF;

  FOR v_chunk IN SELECT * FROM jsonb_array_elements(coalesce(p_chunks, '[]'::jsonb))
  LOOP
    INSERT INTO public.ingestq_chunks (
      id, workspace_id, doc_id, chunk_index, section_path, content,
      chunk_hash, token_count, parse_tier, is_active, dedup_reused,
      tombstoned_at, embedding, created_at, updated_at
    )
    VALUES (
      v_chunk->>'id',
      p_workspace_id,
      p_doc_id,
      (v_chunk->>'chunk_index')::integer,
      v_chunk->>'section_path',
      v_chunk->>'content',
      v_chunk->>'chunk_hash',
      (v_chunk->>'token_count')::integer,
      v_chunk->>'parse_tier',
      true,
      coalesce((v_chunk->>'dedup_reused')::boolean, false),
      NULL,
      (v_chunk->>'embedding')::extensions.vector(384),
      now(),
      now()
    )
    ON CONFLICT (workspace_id, doc_id, chunk_index) DO UPDATE SET
      id = EXCLUDED.id,
      section_path = EXCLUDED.section_path,
      content = EXCLUDED.content,
      chunk_hash = EXCLUDED.chunk_hash,
      token_count = EXCLUDED.token_count,
      parse_tier = EXCLUDED.parse_tier,
      is_active = true,
      dedup_reused = EXCLUDED.dedup_reused,
      tombstoned_at = NULL,
      embedding = EXCLUDED.embedding,
      updated_at = now();

    IF (v_chunk->>'chunk_index')::integer > v_max_idx THEN
      v_max_idx := (v_chunk->>'chunk_index')::integer;
    END IF;
  END LOOP;

  -- Tombstone any trailing chunks from a previous longer version atomically
  UPDATE public.ingestq_chunks
  SET is_active = false,
      tombstoned_at = now(),
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND doc_id = p_doc_id
    AND chunk_index > v_max_idx
    AND is_active = true;
  GET DIAGNOSTICS v_stale_count = ROW_COUNT;

  UPDATE public.ingestq_documents
  SET status = 'active',
      parse_tier = p_parse_tier,
      page_count = GREATEST(coalesce(p_page_count, 1), 1),
      total_chunks = p_total_chunks,
      dedup_skipped_chunks = p_dedup_skipped,
      tokens_saved = p_tokens_saved,
      cost_saved_usd = p_cost_saved_usd,
      parse_cost_usd = p_parse_cost_usd,
      baseline_ocr_cost_usd = p_baseline_ocr_cost_usd,
      tombstoned_at = NULL,
      tombstone_reason = NULL,
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND doc_id = p_doc_id;

  UPDATE public.ingestq_jobs
  SET status = 'active',
      current_stage = 'active',
      worker_id = NULL,
      lease_expires_at = NULL,
      error_code = NULL,
      error_message = NULL,
      remediation_hint = NULL,
      metrics_json = coalesce(p_metrics_json, '{}'::jsonb),
      completed_at = now(),
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND id = p_job_id;

  RETURN v_stale_count;
END;
$$;

-- RPC 6: Record job failure (retry with backoff OR transition to dead_letter)
CREATE OR REPLACE FUNCTION public.ingestq_record_job_failure(
  p_workspace_id text,
  p_job_id text,
  p_doc_id text,
  p_next_status text,
  p_stage text,
  p_error_code text,
  p_error_message text,
  p_remediation_hint text,
  p_backoff_seconds numeric DEFAULT 0,
  p_metrics_json jsonb DEFAULT '{}'::jsonb
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);

  UPDATE public.ingestq_jobs
  SET status = p_next_status,
      current_stage = p_stage,
      worker_id = NULL,
      lease_expires_at = NULL,
      next_run_at = CASE
        WHEN p_next_status = 'queued' THEN now() + make_interval(secs => GREATEST(coalesce(p_backoff_seconds, 0)::double precision, 0))
        ELSE next_run_at
      END,
      error_code = p_error_code,
      error_message = p_error_message,
      remediation_hint = p_remediation_hint,
      metrics_json = coalesce(p_metrics_json, metrics_json),
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND id = p_job_id;

  UPDATE public.ingestq_documents
  SET status = p_next_status,
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND doc_id = p_doc_id
    AND status <> 'tombstoned';
END;
$$;

-- RPC 7: Replay DLQ job with optional override config patch
CREATE OR REPLACE FUNCTION public.ingestq_replay_dlq_job(
  p_workspace_id text,
  p_job_id text,
  p_override_config jsonb DEFAULT '{}'::jsonb,
  p_clear_fault boolean DEFAULT false
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_job public.ingestq_jobs%ROWTYPE;
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);

  UPDATE public.ingestq_jobs
  SET status = 'queued',
      current_stage = 'queued',
      attempt_count = 0,
      max_attempts = COALESCE((p_override_config->>'max_attempts')::integer, max_attempts),
      worker_id = NULL,
      lease_expires_at = NULL,
      next_run_at = now(),
      error_code = NULL,
      error_message = NULL,
      remediation_hint = NULL,
      fault_mode = CASE WHEN p_clear_fault THEN NULL ELSE public.ingestq_jobs.fault_mode END,
      override_config = public.ingestq_jobs.override_config || coalesce(p_override_config, '{}'::jsonb),
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND id = p_job_id
    AND status = 'dead_letter'
  RETURNING * INTO v_job;

  IF v_job.id IS NULL THEN
    RETURN NULL;
  END IF;

  UPDATE public.ingestq_documents
  SET status = 'queued',
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND doc_id = v_job.doc_id
    AND status <> 'tombstoned';

  INSERT INTO public.ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json)
  VALUES (
    v_job.id, p_workspace_id, v_job.doc_id, 'replayed', 'info',
    'Replayed job from dead-letter queue with patched overrides',
    0, coalesce(p_override_config, '{}'::jsonb)
  );

  RETURN to_jsonb(v_job);
END;
$$;

-- RPC 8: Atomic document tombstone revocation
CREATE OR REPLACE FUNCTION public.ingestq_tombstone_document(
  p_workspace_id text,
  p_doc_id text,
  p_reason text DEFAULT 'user_requested'
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_doc public.ingestq_documents%ROWTYPE;
  v_revoked integer := 0;
  v_tombstone_id bigint;
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);

  SELECT * INTO v_doc
  FROM public.ingestq_documents
  WHERE workspace_id = p_workspace_id
    AND doc_id = p_doc_id
  FOR UPDATE;

  IF NOT FOUND THEN
    RETURN NULL;
  END IF;

  UPDATE public.ingestq_chunks
  SET is_active = false,
      tombstoned_at = now(),
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND doc_id = p_doc_id
    AND is_active = true;
  GET DIAGNOSTICS v_revoked = ROW_COUNT;

  UPDATE public.ingestq_documents
  SET status = 'tombstoned',
      tombstoned_at = now(),
      tombstone_reason = coalesce(p_reason, 'user_requested'),
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND doc_id = p_doc_id;

  UPDATE public.ingestq_jobs
  SET status = 'tombstoned',
      current_stage = 'tombstoned',
      worker_id = NULL,
      lease_expires_at = NULL,
      updated_at = now()
  WHERE workspace_id = p_workspace_id
    AND doc_id = p_doc_id
    AND status IN ('queued', 'processing', 'dead_letter', 'active');

  INSERT INTO public.ingestq_tombstones (
    workspace_id, doc_id, filename, reason, chunks_revoked, previous_file_hash, created_at
  )
  VALUES (
    p_workspace_id, p_doc_id, v_doc.filename, coalesce(p_reason, 'user_requested'),
    v_revoked, v_doc.file_hash, now()
  )
  RETURNING id INTO v_tombstone_id;

  INSERT INTO public.ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json)
  SELECT
    j.id, p_workspace_id, p_doc_id, 'tombstoned', 'warn',
    format('Atomically tombstoned %s chunks (reason: %s)', v_revoked, coalesce(p_reason, 'user_requested')),
    0, jsonb_build_object('chunks_revoked', v_revoked, 'tombstone_id', v_tombstone_id)
  FROM (
    SELECT id FROM public.ingestq_jobs
    WHERE workspace_id = p_workspace_id AND doc_id = p_doc_id
    ORDER BY created_at DESC LIMIT 1
  ) j;

  RETURN jsonb_build_object(
    'tombstone_id', v_tombstone_id,
    'doc_id', p_doc_id,
    'filename', v_doc.filename,
    'chunks_revoked', v_revoked,
    'reason', coalesce(p_reason, 'user_requested')
  );
END;
$$;

-- RPC 9: Hybrid pgvector + tsvector search strictly honoring tombstones
CREATE OR REPLACE FUNCTION public.ingestq_search_chunks(
  p_workspace_id text,
  p_query_text text,
  p_query_embedding extensions.vector(384),
  p_limit integer DEFAULT 10,
  p_include_tombstoned boolean DEFAULT false
)
RETURNS TABLE (
  id text,
  doc_id text,
  filename text,
  chunk_index integer,
  section_path text,
  content text,
  chunk_hash text,
  token_count integer,
  parse_tier text,
  is_active boolean,
  dedup_reused boolean,
  tombstoned_at timestamptz,
  vector_score double precision,
  lexical_score double precision,
  combined_score double precision
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_tsquery tsquery;
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);
  v_tsquery := websearch_to_tsquery('english', coalesce(p_query_text, ''));

  RETURN QUERY
  SELECT
    c.id,
    c.doc_id,
    coalesce(d.filename, c.doc_id) AS filename,
    c.chunk_index,
    c.section_path,
    c.content,
    c.chunk_hash,
    c.token_count,
    c.parse_tier,
    c.is_active,
    c.dedup_reused,
    c.tombstoned_at,
    GREATEST(0.0, 1.0 - (c.embedding <=> p_query_embedding))::double precision AS vector_score,
    COALESCE(ts_rank_cd(c.tsv, v_tsquery), 0.0)::double precision AS lexical_score,
    (
      0.68 * GREATEST(0.0, 1.0 - (c.embedding <=> p_query_embedding)) +
      0.32 * LEAST(1.0, COALESCE(ts_rank_cd(c.tsv, v_tsquery), 0.0))
    )::double precision AS combined_score
  FROM public.ingestq_chunks c
  LEFT JOIN public.ingestq_documents d
    ON d.workspace_id = c.workspace_id AND d.doc_id = c.doc_id
  WHERE c.workspace_id = p_workspace_id
    AND (p_include_tombstoned OR c.is_active = true)
  ORDER BY combined_score DESC, c.doc_id ASC, c.chunk_index ASC
  LIMIT LEAST(GREATEST(coalesce(p_limit, 10), 1), 50);
END;
$$;

-- RPC 10: Query/update helper RPCs for listing workspace data via scoped RLS
CREATE OR REPLACE FUNCTION public.ingestq_list_jobs(
  p_workspace_id text,
  p_status text DEFAULT NULL,
  p_limit integer DEFAULT 100
)
RETURNS SETOF public.ingestq_jobs
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);
  RETURN QUERY
  SELECT j.*
  FROM public.ingestq_jobs j
  WHERE j.workspace_id = p_workspace_id
    AND (p_status IS NULL OR p_status = '' OR j.status = p_status)
  ORDER BY j.created_at DESC
  LIMIT LEAST(GREATEST(coalesce(p_limit, 100), 1), 200);
END;
$$;

CREATE OR REPLACE FUNCTION public.ingestq_get_job_detail(
  p_workspace_id text,
  p_job_id text
)
RETURNS TABLE (
  job jsonb,
  events jsonb
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_job jsonb;
  v_events jsonb;
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);

  SELECT to_jsonb(j) INTO v_job
  FROM public.ingestq_jobs j
  WHERE j.workspace_id = p_workspace_id AND j.id = p_job_id;

  IF v_job IS NULL THEN
    RETURN;
  END IF;

  SELECT COALESCE(jsonb_agg(to_jsonb(e) ORDER BY e.id ASC), '[]'::jsonb) INTO v_events
  FROM public.ingestq_events e
  WHERE e.workspace_id = p_workspace_id AND e.job_id = p_job_id;

  RETURN QUERY SELECT v_job, v_events;
END;
$$;

CREATE OR REPLACE FUNCTION public.ingestq_append_event(
  p_workspace_id text,
  p_job_id text,
  p_doc_id text,
  p_stage text,
  p_level text,
  p_message text,
  p_duration_ms integer DEFAULT 0,
  p_metadata_json jsonb DEFAULT '{}'::jsonb
)
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);
  INSERT INTO public.ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json)
  VALUES (
    p_job_id, p_workspace_id, p_doc_id, p_stage,
    CASE WHEN p_level IN ('info', 'warn', 'error') THEN p_level ELSE 'info' END,
    p_message, GREATEST(coalesce(p_duration_ms, 0), 0), coalesce(p_metadata_json, '{}'::jsonb)
  );
END;
$$;

CREATE OR REPLACE FUNCTION public.ingestq_set_fault_mode(
  p_workspace_id text,
  p_job_id text,
  p_fault_mode text
)
RETURNS jsonb
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_job public.ingestq_jobs%ROWTYPE;
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);

  IF p_fault_mode = 'lease_expiry' THEN
    UPDATE public.ingestq_jobs
    SET status = 'processing',
        current_stage = 'tiered_parse',
        worker_id = 'stalled-worker-sim',
        lease_expires_at = now() - interval '10 seconds',
        fault_mode = NULL,
        updated_at = now()
    WHERE workspace_id = p_workspace_id
      AND id = p_job_id
      AND status IN ('queued', 'processing', 'dead_letter')
    RETURNING * INTO v_job;
  ELSIF p_fault_mode = 'clear' THEN
    UPDATE public.ingestq_jobs
    SET fault_mode = NULL,
        updated_at = now()
    WHERE workspace_id = p_workspace_id
      AND id = p_job_id
    RETURNING * INTO v_job;
  ELSE
    UPDATE public.ingestq_jobs
    SET fault_mode = p_fault_mode,
        next_run_at = now(),
        updated_at = now()
    WHERE workspace_id = p_workspace_id
      AND id = p_job_id
    RETURNING * INTO v_job;
  END IF;

  IF v_job.id IS NULL THEN
    RETURN NULL;
  END IF;

  INSERT INTO public.ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json)
  VALUES (
    v_job.id, p_workspace_id, v_job.doc_id, 'fault_control',
    CASE WHEN p_fault_mode = 'clear' THEN 'info' ELSE 'warn' END,
    format('Sandbox fault mode set to %s', p_fault_mode),
    0, jsonb_build_object('fault_mode', p_fault_mode)
  );

  RETURN to_jsonb(v_job);
END;
$$;

CREATE OR REPLACE FUNCTION public.ingestq_list_documents(p_workspace_id text)
RETURNS SETOF public.ingestq_documents
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);
  RETURN QUERY
  SELECT d.*
  FROM public.ingestq_documents d
  WHERE d.workspace_id = p_workspace_id
  ORDER BY d.updated_at DESC;
END;
$$;

CREATE OR REPLACE FUNCTION public.ingestq_list_chunks(
  p_workspace_id text,
  p_doc_id text DEFAULT NULL
)
RETURNS TABLE (
  id text,
  doc_id text,
  chunk_index integer,
  section_path text,
  content text,
  chunk_hash text,
  token_count integer,
  parse_tier text,
  is_active boolean,
  dedup_reused boolean,
  tombstoned_at timestamptz,
  created_at timestamptz
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);
  RETURN QUERY
  SELECT
    c.id, c.doc_id, c.chunk_index, c.section_path, c.content,
    c.chunk_hash, c.token_count, c.parse_tier, c.is_active,
    c.dedup_reused, c.tombstoned_at, c.created_at
  FROM public.ingestq_chunks c
  WHERE c.workspace_id = p_workspace_id
    AND (p_doc_id IS NULL OR p_doc_id = '' OR c.doc_id = p_doc_id)
  ORDER BY c.doc_id ASC, c.chunk_index ASC;
END;
$$;

CREATE OR REPLACE FUNCTION public.ingestq_list_tombstones(p_workspace_id text)
RETURNS SETOF public.ingestq_tombstones
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);
  RETURN QUERY
  SELECT t.*
  FROM public.ingestq_tombstones t
  WHERE t.workspace_id = p_workspace_id
  ORDER BY t.created_at DESC
  LIMIT 200;
END;
$$;

CREATE OR REPLACE FUNCTION public.ingestq_count_active_chunks(
  p_workspace_id text,
  p_exclude_doc_id text DEFAULT NULL
)
RETURNS integer
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_cnt integer;
BEGIN
  PERFORM set_config('app.workspace_id', coalesce(p_workspace_id, ''), true);
  SELECT count(*)::integer INTO v_cnt
  FROM public.ingestq_chunks c
  WHERE c.workspace_id = p_workspace_id
    AND c.is_active = true
    AND (p_exclude_doc_id IS NULL OR c.doc_id <> p_exclude_doc_id);
  RETURN coalesce(v_cnt, 0);
END;
$$;

-- RPC 11: Atomic rate limit check
CREATE OR REPLACE FUNCTION public.ingestq_consume_rate_limit(
  p_bucket_key text,
  p_limit integer,
  p_window_seconds integer
)
RETURNS TABLE (
  allowed boolean,
  current_count integer,
  reset_at timestamptz
)
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = public, extensions
AS $$
DECLARE
  v_now timestamptz := now();
  v_next_reset timestamptz := v_now + make_interval(secs => GREATEST(coalesce(p_window_seconds, 60), 1));
  v_count integer;
  v_reset timestamptz;
BEGIN
  PERFORM set_config('app.rate_bucket', coalesce(p_bucket_key, ''), true);

  INSERT INTO public.ingestq_rate_limits (bucket_key, request_count, window_reset_at, updated_at)
  VALUES (p_bucket_key, 1, v_next_reset, v_now)
  ON CONFLICT (bucket_key) DO UPDATE
  SET
    request_count = CASE
      WHEN public.ingestq_rate_limits.window_reset_at <= v_now THEN 1
      ELSE public.ingestq_rate_limits.request_count + 1
    END,
    window_reset_at = CASE
      WHEN public.ingestq_rate_limits.window_reset_at <= v_now THEN v_next_reset
      ELSE public.ingestq_rate_limits.window_reset_at
    END,
    updated_at = v_now
  RETURNING public.ingestq_rate_limits.request_count, public.ingestq_rate_limits.window_reset_at
  INTO v_count, v_reset;

  RETURN QUERY SELECT (v_count <= p_limit), v_count, v_reset;
END;
$$;
