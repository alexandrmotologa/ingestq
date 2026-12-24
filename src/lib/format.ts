export function formatStatusLabel(status: string): string {
  switch (status) {
    case "queued":
      return "Queued";
    case "processing":
      return "Processing";
    case "active":
      return "Active";
    case "dead_letter":
      return "Dead Letter";
    case "tombstoned":
      return "Tombstoned";
    default:
      return status;
  }
}

export function formatTierLabel(tier: string | null | undefined): string {
  switch (tier) {
    case "fast_text":
      return "Fast Text";
    case "table_struct":
      return "Table Struct";
    case "ocr_vlm_route":
      return "OCR / VLM";
    default:
      return "Pending";
  }
}

export function formatStageLabel(stage: string): string {
  switch (stage) {
    case "queued":
      return "Queued";
    case "claimed":
      return "Lease Claimed";
    case "tiered_parse":
      return "Tiered Parse";
    case "chunk_struct":
      return "Chunking";
    case "sha256_dedup":
      return "SHA-256 Dedup";
    case "embed_upsert":
      return "Embed & Upsert";
    case "retry_backoff":
    case "retry_scheduled":
      return "Backoff Retry";
    case "dead_letter":
      return "Dead Letter";
    case "replayed":
      return "Replayed";
    case "tombstoned":
      return "Tombstoned";
    case "fault_control":
      return "Fault Control";
    case "webhook_notify":
      return "Webhook";
    case "active":
      return "Active";
    default:
      return stage.replaceAll("_", " ");
  }
}

export function formatErrorCode(code: string | null | undefined): string {
  switch (code) {
    case "corrupt_encoding":
      return "Corrupt Encoding";
    case "encrypted_file":
      return "Encrypted PDF";
    case "corrupt_pdf":
      return "Corrupt PDF";
    case "empty_document":
      return "Empty Document";
    case "rate_limit_429":
      return "Rate Limit (429)";
    case "upstream_timeout":
      return "Upstream Timeout";
    case "workspace_quota_exceeded":
      return "Chunk Quota Reached";
    default:
      return code ? code.replaceAll("_", " ") : "Unknown Error";
  }
}

export function formatBackendLabel(backend: string | null | undefined): string {
  if (backend === "supabase_pgvector") return "PostgreSQL pgvector";
  if (backend === "sqlite_wal") return "SQLite WAL";
  return "Connecting";
}

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

export function formatUsd(amount: number): string {
  if (amount <= 0) return "$0.00";
  if (amount < 0.01) return `$${amount.toFixed(4)}`;
  return `$${amount.toFixed(2)}`;
}

export function formatTime(iso: string | null | undefined): string {
  if (!iso) return "Not set";
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "Invalid";
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}
