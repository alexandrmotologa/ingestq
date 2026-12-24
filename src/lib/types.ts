export type JobStatus = "queued" | "processing" | "active" | "dead_letter" | "tombstoned";
export type ParseTier = "fast_text" | "table_struct" | "ocr_vlm_route";
export type FaultMode = "rate_limit_429" | "upstream_timeout" | "lease_expiry" | "clear";
export type EncodingOverride = "utf-8" | "latin-1" | "utf-8-replace";

export interface OverrideConfig {
  force_tier?: ParseTier;
  encoding?: EncodingOverride;
  simulate_recovery?: boolean;
  max_attempts?: number;
}

export interface JobRecord {
  id: string;
  workspace_id: string;
  doc_id: string;
  filename: string;
  mime_type: string;
  file_hash: string;
  version: number;
  size_bytes: number;
  status: JobStatus;
  current_stage: string;
  priority: number;
  attempt_count: number;
  max_attempts: number;
  worker_id: string | null;
  lease_expires_at: string | null;
  next_run_at: string | null;
  error_code: string | null;
  error_message: string | null;
  remediation_hint: string | null;
  fault_mode: string | null;
  webhook_url: string | null;
  idempotency_key: string;
  override_config: Record<string, unknown>;
  metrics_json: Record<string, unknown>;
  started_at: string | null;
  completed_at: string | null;
  created_at: string | null;
  updated_at: string | null;
}

export interface JobEvent {
  id: number;
  job_id: string;
  doc_id: string;
  stage: string;
  level: "info" | "warn" | "error";
  message: string;
  duration_ms: number;
  metadata_json: Record<string, unknown>;
  created_at: string | null;
}

export interface QueueTelemetry {
  queued: number;
  processing: number;
  active: number;
  dead_letter: number;
  tombstoned: number;
  total_jobs: number;
  total_chunks: number;
  dedup_skipped_chunks: number;
  dedup_savings_pct: number;
  tokens_saved: number;
  cost_saved_usd: number;
  parse_cost_usd: number;
  baseline_ocr_cost_usd: number;
  tier_savings_usd: number;
  tier_counts: Record<string, number>;
}

export interface DocumentRecord {
  workspace_id: string;
  doc_id: string;
  filename: string;
  mime_type: string;
  file_hash: string;
  version: number;
  status: JobStatus;
  parse_tier: ParseTier | null;
  page_count: number;
  total_chunks: number;
  dedup_skipped_chunks: number;
  tokens_saved: number;
  cost_saved_usd: number;
  parse_cost_usd: number;
  baseline_ocr_cost_usd: number;
  tombstoned_at: string | null;
  tombstone_reason: string | null;
  created_at: string | null;
  updated_at: string | null;
}

export interface ChunkRecord {
  id: string;
  doc_id: string;
  chunk_index: number;
  section_path: string;
  content: string;
  chunk_hash: string;
  token_count: number;
  parse_tier: string;
  is_active: boolean;
  dedup_reused: boolean;
  tombstoned_at: string | null;
  created_at: string | null;
}

export interface TombstoneRecord {
  id: number;
  workspace_id: string;
  doc_id: string;
  filename: string;
  reason: string;
  chunks_revoked: number;
  previous_file_hash: string | null;
  created_at: string | null;
}

export interface SearchHit {
  id: string;
  doc_id: string;
  filename: string;
  chunk_index: number;
  section_path: string;
  content: string;
  chunk_hash: string;
  token_count: number;
  parse_tier: string;
  is_active: boolean;
  dedup_reused: boolean;
  tombstoned_at: string | null;
  vector_score: number;
  lexical_score: number;
  combined_score: number;
}

export interface JobsResponse {
  jobs: JobRecord[];
  telemetry: QueueTelemetry;
  storage_backend: string;
  search_engine: string;
}

export interface IngestFilePayload {
  doc_id?: string;
  filename: string;
  mime_type: string;
  content?: string;
  content_b64?: string;
  version?: number;
  priority?: number;
  fault_mode?: "rate_limit_429" | "upstream_timeout";
  webhook_url?: string;
}
