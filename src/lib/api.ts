import type {
  ChunkRecord,
  DocumentRecord,
  FaultMode,
  IngestFilePayload,
  JobEvent,
  JobRecord,
  JobsResponse,
  OverrideConfig,
  SearchHit,
  TombstoneRecord,
} from "./types";

const WORKSPACE_STORAGE_KEY = "ingestq_workspace_id";

export function getWorkspaceId(): string {
  if (typeof window === "undefined") {
    return "default-workspace";
  }
  const existing = window.localStorage.getItem(WORKSPACE_STORAGE_KEY);
  if (existing && /^[a-zA-Z0-9_-]{8,64}$/.test(existing)) {
    return existing;
  }
  const bytes = new Uint8Array(6);
  window.crypto.getRandomValues(bytes);
  const suffix = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  const generated = `ws_${suffix}`;
  window.localStorage.setItem(WORKSPACE_STORAGE_KEY, generated);
  return generated;
}

async function apiRequest<T>(path: string, init?: RequestInit): Promise<T> {
  const ws = getWorkspaceId();
  const headers = new Headers(init?.headers);
  headers.set("X-Workspace-Id", ws);
  if (init?.body && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  const res = await fetch(path, { ...init, headers, cache: "no-store" });
  if (!res.ok) {
    let detail = `Request failed (${res.status})`;
    try {
      const data = (await res.json()) as { detail?: string };
      if (data?.detail) detail = data.detail;
    } catch {
      // keep fallback detail
    }
    throw new Error(detail);
  }
  return (await res.json()) as T;
}

export function fetchJobs(status?: string): Promise<JobsResponse> {
  const qs = status ? `?status=${encodeURIComponent(status)}` : "";
  return apiRequest<JobsResponse>(`/api/jobs${qs}`);
}

export function fetchJobDetail(
  jobId: string,
): Promise<{ job: JobRecord; events: JobEvent[] }> {
  return apiRequest(`/api/jobs/${encodeURIComponent(jobId)}`);
}

export function seedSampleBatch(autoDrain = false): Promise<{
  accepted: number;
  created: number;
  deduplicated: number;
}> {
  return apiRequest("/api/seed", {
    method: "POST",
    body: JSON.stringify({ auto_drain: autoDrain, include_v2_update: true }),
  });
}

export function ingestFiles(
  files: IngestFilePayload[],
  autoDrain = false,
): Promise<{
  accepted: number;
  created: number;
  deduplicated: number;
  items: Array<{ job: JobRecord; deduplicated_request: boolean }>;
}> {
  return apiRequest("/api/ingest", {
    method: "POST",
    body: JSON.stringify({ files, auto_drain: autoDrain }),
  });
}

export function runWorkerTick(jobId?: string): Promise<{
  claimed: boolean;
  result: Record<string, unknown> | null;
}> {
  return apiRequest("/api/workers/tick", {
    method: "POST",
    body: JSON.stringify({
      worker_id: "worker-console-1",
      job_id: jobId ?? null,
    }),
  });
}

export function runWorkerDrain(maxJobs = 12): Promise<{
  processed: number;
  pending_backoff_count: number;
  results: Array<Record<string, unknown>>;
}> {
  return apiRequest("/api/workers/drain", {
    method: "POST",
    body: JSON.stringify({ worker_id: "worker-pool-1", max_jobs: maxJobs }),
  });
}

export function setJobFaultMode(
  jobId: string,
  faultMode: FaultMode,
): Promise<{ job: JobRecord }> {
  return apiRequest(`/api/jobs/${encodeURIComponent(jobId)}/fault`, {
    method: "POST",
    body: JSON.stringify({ fault_mode: faultMode }),
  });
}

export function fetchDlqJobs(): Promise<{ jobs: JobRecord[]; count: number }> {
  return apiRequest("/api/dlq");
}

export function replayDlqJob(
  jobId: string,
  overrideConfig: OverrideConfig,
  simulateRecovery: boolean,
): Promise<{ job: JobRecord }> {
  return apiRequest(`/api/dlq/${encodeURIComponent(jobId)}/replay`, {
    method: "POST",
    body: JSON.stringify({
      override_config: overrideConfig,
      simulate_recovery: simulateRecovery,
    }),
  });
}

export function replayDlqBulk(
  jobIds: string[],
  overrideConfig: OverrideConfig,
  simulateRecovery: boolean,
  overridesByJob: Record<string, OverrideConfig> = {},
): Promise<{ replayed: string[]; skipped: string[] }> {
  return apiRequest("/api/dlq/replay-bulk", {
    method: "POST",
    body: JSON.stringify({
      job_ids: jobIds,
      override_config: overrideConfig,
      overrides_by_job: overridesByJob,
      simulate_recovery: simulateRecovery,
    }),
  });
}

export function fetchDocuments(): Promise<{ documents: DocumentRecord[] }> {
  return apiRequest("/api/documents");
}

export function fetchDocumentChunks(
  docId: string,
): Promise<{ doc_id: string; chunks: ChunkRecord[] }> {
  return apiRequest(`/api/documents/${encodeURIComponent(docId)}/chunks`);
}

export function deleteDocumentAtomic(
  docId: string,
  reason = "user_requested",
): Promise<{
  tombstone_id: number;
  doc_id: string;
  filename: string;
  chunks_revoked: number;
  reason: string;
}> {
  return apiRequest(
    `/api/documents/${encodeURIComponent(docId)}?reason=${encodeURIComponent(reason)}`,
    { method: "DELETE" },
  );
}

export function fetchTombstones(): Promise<{ tombstones: TombstoneRecord[] }> {
  return apiRequest("/api/tombstones");
}

export function searchCorpus(
  query: string,
  includeTombstoned: boolean,
  limit = 10,
): Promise<{
  query: string;
  include_tombstoned: boolean;
  search_engine: string;
  results: SearchHit[];
}> {
  return apiRequest("/api/search", {
    method: "POST",
    body: JSON.stringify({
      query,
      include_tombstoned: includeTombstoned,
      limit,
    }),
  });
}

export async function downloadExport(format: "csv" | "json"): Promise<void> {
  const ws = getWorkspaceId();
  const res = await fetch(`/api/export?format=${format}`, {
    headers: { "X-Workspace-Id": ws },
    cache: "no-store",
  });
  if (!res.ok) {
    throw new Error(`Export failed (${res.status})`);
  }
  const blob = await res.blob();
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = `ingestq-audit-ledger.${format}`;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}
