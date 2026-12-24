# `ingestq`: Architecture, Engineering and Deployment Master Plan

Asynchronous RAG document ingestion queue, tiered PDF and table parsing router, content-hash deduplication, tombstone deletion sync, and Dead-Letter Queue (DLQ) console built with Python 3.12, FastAPI, PostgreSQL (`FOR UPDATE SKIP LOCKED` and `pgvector`), and Next.js.

## 1. Strategic positioning and problem statement

### 1.1 Production failure modes

Parsing uploaded documents, splitting text, calling embedding providers, and writing to PostgreSQL inside one synchronous HTTP request breaks down under realistic load:

1. Gateway timeouts (`504`): processing dozens of policy files or multi-page PDFs takes 30 to 180 seconds, which exceeds serverless and reverse-proxy request limits.
2. Duplicate re-embedding spend: re-uploading unchanged files or editing one section re-embeds every paragraph, inflating token usage and storing duplicate chunks.
3. Poison-pill batch failures: one corrupt encoding, encrypted PDF, or upstream `429 Rate Limit` response aborts the batch unless jobs use atomic leases, exponential backoff with jitter, and a DLQ for inspection and replay.
4. Ghost chunks after deletion: removing a document without atomic tombstone propagation leaves revoked chunks visible in `pgvector` search results.
5. Uniform expensive parsing: routing plain Markdown or text-dense PDFs through OCR or Vision-Language Models multiplies latency and cost instead of reserving heavy parsing for scanned or image-only pages.

### 1.2 Ecosystem positioning across public repositories (0% overlap)

Every companion repository linked below is public on GitHub and covers a separate stage of the data and AI engineering lifecycle.

| Companion repository | Primary responsibility | Boundary vs `ingestq` |
| --- | --- | --- |
| [vectorsync](https://github.com/alexandrmotologa/vectorsync) | Incremental CDC content-hash delta engine over existing database rows | Row-level database CDC sync; does not run an HTTP `202 Accepted` upload queue, Postgres `SKIP LOCKED` worker leases, tiered parsing, or a DLQ replay console |
| [docuvision](https://github.com/alexandrmotologa/docuvision) | Local Vision-Language Model PDF rasterizer and schema validator | Heavy VLM extraction tool; does not orchestrate multi-stage job queues, backoff retries, tombstones, or DLQ state machines |
| [tablerip](https://github.com/alexandrmotologa/tablerip) | Pure Go geometric financial table extractor to Parquet | Table geometry extractor; does not manage RAG ingestion queues or `pgvector` storage |
| [flowweaver](https://github.com/alexandrmotologa/flowweaver) | Go webhook proxy with HMAC approvals and DLQ for n8n | Generic webhook relay; does not parse documents, chunk text, deduplicate embeddings, or propagate RAG tombstones |
| [batchpilot](https://github.com/alexandrmotologa/batchpilot) | Async LLM batch API orchestrator across OpenAI, Anthropic, and Gemini | Provider batch-API request scheduler; does not manage document ingestion stages, tiered parsing, or vector tombstones |
| [chunkcraft](https://github.com/alexandrmotologa/chunkcraft) | Visual text-splitting strategy comparison studio | Compares splitting strategies; does not run durable async worker queues or fault-recovery workflows |
| [reranklab](https://github.com/alexandrmotologa/reranklab) | Four-way retrieval and reranking benchmark (`Recall@K`, `MRR`, `NDCG@K`) | Post-ingestion search evaluation; reads indexed chunks rather than managing ingestion durability |
| [uploadgate](https://github.com/alexandrmotologa/uploadgate) | Go binary upload firewall for S3, R2, GCS, and MinIO | Object storage upload proxy; does not parse documents, chunk text, deduplicate chunks, or write vectors |
| [queuelens](https://github.com/alexandrmotologa/queuelens) | Go queue observability dashboard for Redis and Valkey | Observes Redis/Valkey queues; does not run a PostgreSQL `SKIP LOCKED` RAG ingestion pipeline |
| [temporag](https://github.com/alexandrmotologa/temporag) | Bi-temporal versioned RAG engine using Postgres `daterange` (GiST) | Time-travel query semantics over versioned facts; does not handle async file ingestion queues, tiered parsing, or DLQ replay |
| [tenantrag](https://github.com/alexandrmotologa/tenantrag) | Multi-tenant RAG isolation using Postgres RLS and leak tests | Tenant security verification; does not own document parsing queues, retry policies, or DLQ recovery |
| [ragdoctor](https://github.com/alexandrmotologa/ragdoctor) | Post-index contradiction detector and dead-chunk coverage auditor | Audits indexed corpora for rot; does not run ingestion queues or worker leases |
| `ingestq` (this repository) | Async RAG ingestion queue and worker operations console using PostgreSQL `FOR UPDATE SKIP LOCKED` leases, tiered parsing (`fast_text`, `table_struct`, `ocr_vlm_route`), SHA-256 chunk dedup, exponential backoff with jitter, DLQ inspect/patch/replay, and atomic tombstone deletion | Pre-retrieval durable document ingestion pipeline |

### 1.3 GitHub metadata coupling

Repository topics span four dimensions (15 topics total):

- Primary domain: `rag-pipeline`, `document-ingestion`, `data-engineering`, `pgvector`
- Protocols and formats: `postgresql`, `skip-locked`, `dead-letter-queue`, `sha256`
- Engineering patterns: `async-workers`, `idempotency`, `tiered-parsing`, `exponential-backoff`
- Stack and category: `python`, `fastapi`, `nextjs`

### 1.4 Core 90-second workflow

Upload a mixed batch of documents (clean Markdown policy, table-heavy SLA CSV, scanned-style PDF stub, unchanged duplicate v2 revision, and a malformed or rate-limit fault document). `POST /api/ingest` returns `202 Accepted` immediately. Drain or step the worker pool through `queued -> tiered_parse -> chunk -> sha256_dedup -> embed -> active`, inspect exact tokens saved from hash reuse, review the failed file inside `/dlq` with attempt history, patch its override config and replay it, then delete a document and verify atomic tombstone revocation in `/documents`.

## 2. System architecture

```text
+-----------------------------------------------------------------------+
|     Next.js Industrial Light Dispatch Console (src/app/)              |
|   Batch Uploader + Live Queue Matrix + DLQ Inspector + Tombstones     |
+-----------------------------------------------------------------------+
                                   |
                         REST JSON (/api/*)
                                   v
+-----------------------------------------------------------------------+
|         Python 3.12 FastAPI Ingestion Engine (ingestq/)               |
|                                                                       |
|  +-----------------------------+     +-----------------------------+  |
|  | Ingestion Intake (202)      |---->| Postgres SKIP LOCKED Queue  |  |
|  | - Size, MIME, UTF-8 checks  |     | - Atomic worker lease lock  |  |
|  | - SHA-256 & idempotency key |     | - Lease expiry recovery     |  |
|  | - Per-IP rate limit gate    |     | - Priority lanes & attempts |  |
|  +-----------------------------+     +--------------+--------------+  |
|                                                     |                 |
|                                                     v                 |
|  +-----------------------------------------------------------------+  |
|  |              Multi-Stage Durable Worker Pipeline                |  |
|  |  1. tiered_parse  (fast_text | table_struct | ocr_vlm_route)    |  |
|  |  2. chunk_struct  (heading/table-safe chunks + section path)    |  |
|  |  3. sha256_dedup  (skip unchanged hashes -> saved tokens/USD)   |  |
|  |  4. embed_upsert  (vector(384) + atomic stale-chunk tombstone)  |  |
|  |  5. failure path  (full jitter backoff -> retry or dead_letter) |  |
|  +-----------------------------------------------------------------+  |
|                                                     |                 |
|                                                     v                 |
|  +-----------------------------------------------------------------+  |
|  |      Active Vector Index + Immutable Tombstone Audit Log        |  |
|  +-----------------------------------------------------------------+  |
+-----------------------------------------------------------------------+
                                   |
                                   v
+-----------------------------------------------------------------------+
|   PostgreSQL (ingestq_* with pgvector HNSW, tsvector & RPCs)          |
|   + SQLite WAL local fallback (atomic BEGIN IMMEDIATE lease lock)     |
+-----------------------------------------------------------------------+
```

## 3. Queue, parsing, deduplication, and edge-case specifications

### 3.1 Atomic job claiming (`FOR UPDATE SKIP LOCKED`)

On PostgreSQL, concurrent workers claim distinct eligible jobs without blocking one another:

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

If a worker crashes before completing its stage, the next worker reclaims the job once `lease_expires_at < now()`. In local SQLite WAL mode, `BEGIN IMMEDIATE` provides equivalent single-writer atomic claiming.

### 3.2 Exponential backoff with full jitter and DLQ routing

Transient errors (`rate_limit_429`, `upstream_timeout`, `worker_lease_expired`) schedule a retry using full jitter:

- `base_delay = 2s`, `max_delay = 60s`, `max_attempts = 3`.
- `sleep_s = random.uniform(0, min(max_delay, base_delay * (2 ** (attempt - 1))))`.
- Permanent errors (`corrupt_encoding`, `encrypted_file`, `unsupported_mime`, `oversized_payload`, `empty_document`) bypass retries and transition directly to `dead_letter` with a structured error code and remediation hint.
- DLQ replay resets `attempt_count = 0`, clears `error_code` and `lease_expires_at`, optionally merges safe `override_config` fields (`force_tier`, `encoding`, `simulate_recovery`, `max_attempts`), and re-enqueues without duplicating already-committed chunks.

### 3.3 Tiered parsing decision matrix

Every document is inspected per page or section deterministically before calling any external model:

1. `fast_text` (`$0.000 / page`): clean Markdown, plain text, JSON, or high-text-density digital PDF (`>= 120 chars/page` with low control-character ratio).
2. `table_struct` (`$0.0005 / page`): pipe-delimited Markdown tables, CSV, multi-column aligned text, or numeric character ratio `> 22%`. Table rows stay grouped inside chunks instead of splitting mid-row.
3. `ocr_vlm_route` (`$0.012 / page` estimated): low text density (`< 40 chars/page`), scanned marker hints, or image-only PDF pages. Calls optional Gemini or OpenAI API when configured with strict Pydantic output validation, or falls back deterministically to a layout diagnostic record reporting estimated savings from routing only flagged pages.

### 3.4 Paragraph-level SHA-256 deduplication and atomic tombstones

- Each chunk stores `chunk_hash = sha256(normalized_text + "::" + section_path)`.
- Intra-document duplicate chunks (identical normalized text under the same section path inside one upload) are detected and flagged without redundant embedding computation.
- On document update (re-upload with the same `doc_id`):
  - Active chunks matching an existing `chunk_hash` reuse their stored 384-dim embedding (`dedup_reused = true`) and increment `tokens_saved` and `cost_saved_usd`.
  - Stale chunk indices beyond the new chunk count are tombstoned (`is_active = false`, `tombstoned_at = now()`) inside the same persistence step so search never mixes stale and new slices.
- On document delete (`DELETE /api/documents/{doc_id}`): marks the document and all its chunks tombstoned atomically (`is_active = false`), cancels any queued/processing jobs for that `doc_id`, and inserts an immutable `ingestq_tombstones` audit record.

### 3.5 Additional edge cases handled

1. UTF-8 BOM stripping and encoding recovery: valid UTF-8 with BOM (`\xef\xbb\xbf`) is stripped silently; invalid UTF-8 bytes trigger `corrupt_encoding` into DLQ unless the job override sets `encoding = "latin-1"` or `"utf-8-replace"`, which lets operators patch and replay the exact payload.
2. Encrypted or corrupted PDFs: detected via `pypdf` reader checks and routed straight to `dead_letter` as `encrypted_file` or `corrupt_pdf` rather than crashing the worker loop.
3. Empty or whitespace-only files: rejected at intake with `422` or routed to `dead_letter` as `empty_document` if submitted through a batch fault test.
4. Concurrent duplicate upload (`idempotency_key`): unique index on `(workspace_id, idempotency_key)` guarantees duplicate requests return HTTP `200` with the existing `job_id` and `deduplicated_request = true`.
5. Lease expiry simulation without clock skew: sandbox fault mode `lease_expiry` sets `lease_expires_at` in the past directly via database timestamp (`now() - interval '5 seconds'`) so the next worker tick reclaims it deterministically.
6. Per-workspace chunk cap: enforces a hard ceiling of 150 active chunks per workspace and returns HTTP `409` with a clear message before overflowing shared storage.
7. Webhook anti-SSRF and DNS pinning: outbound completion webhooks allow HTTPS only, reject embedded credentials, resolve DNS and block loopback, private, link-local, multicast, reserved, and cloud metadata IPs, disable HTTP redirects, enforce a 5-second timeout, and attach an `X-IngestQ-Signature-256` HMAC-SHA256 header.
8. CSV formula injection neutralization: audit ledger exports prefix cells starting with `=`, `+`, `-`, `@`, `\t`, or `\r` with a single quote.
9. XSS safety: raw document content and error messages render only as plain React text nodes.
10. Serverless worker parity: supports both a standalone multi-worker CLI (`python -m ingestq.worker`) and explicit `POST /api/workers/tick` / `POST /api/workers/drain` endpoints for serverless deployments.

## 4. Storage schema (`ingestq_*`)

- `ingestq_workspaces`: isolated visitor workspace registry (`id`, `created_at`, `last_seen_at`).
- `ingestq_documents`: document metadata, version counter, parse tier, dedup counters, tombstone state, and raw text snapshot for replay/audit.
- `ingestq_jobs`: durable queue table with lease columns, retry counters, fault mode, idempotency key, override config JSON, metrics JSON, and stage timestamps.
- `ingestq_chunks`: structured chunks with `chunk_hash`, `token_count`, `is_active`, `dedup_reused`, `tombstoned_at`, `embedding vector(384)` (HNSW cosine index), and generated `tsv tsvector` (GIN index).
- `ingestq_events`: append-only per-stage timeline events (`queued`, `claimed`, `tiered_parse`, `chunk_struct`, `sha256_dedup`, `embed_upsert`, `retry_scheduled`, `dead_letter`, `replayed`, `tombstoned`, `webhook_sent`).
- `ingestq_tombstones`: immutable deletion revocation ledger recording `doc_id`, `filename`, `reason`, `chunks_revoked`, and `previous_file_hash`.
- `ingestq_rate_limits`: atomic rate-limit counters.

All PostgreSQL RPCs run with `SECURITY INVOKER`, explicit `search_path = public, extensions`, and workspace-scoped RLS policies.

## 5. UI routes and visual design system

### 5.1 Routes

1. `/` (Live Queue Board and Worker Stage Console): batch upload dropzone, sample batch loader, stage telemetry strip, live dispatch queue table with stage progress pills, `Run Worker Tick` / `Drain Queue` controls, fault-injection selector, and slide-over event timeline drawer.
2. `/dlq` (Dead-Letter Queue Inspector and Replay Gate): failed job list with error codes, retry history, remediation hints, patch override form (`force_tier`, `encoding`, `simulate_recovery`), single and bulk replay actions.
3. `/documents` (Indexed Corpus, Dedup Ledger, and Tombstone Search): active vs tombstoned chunk viewer, SHA-256 hash reuse badges, hybrid `pgvector` + `tsvector` verification search proving tombstoned documents vanish unless audit mode is enabled, atomic delete button with confirmation, tombstone audit log, and CSV/JSON export.

### 5.2 Visual identity

- Genre: Industrial Light Dispatch Operations Desk.
- Surfaces and ink: Cool Concrete `#F4F5F7`, Card White `#FFFFFF`, Structural Border `#D8DCE3`, Charcoal Ink `#111827`, Secondary Steel `#4B5563`, Dispatch Indigo `#3730A3`, Healthy Emerald `#047857`, Backoff Amber `#B45309`, DLQ Crimson `#B91C1C`, Tombstone Graphite `#6B7280`.
- Typography: `Inter` for tables and controls, `Space Grotesk` for headings and KPI values, `JetBrains Mono` (`tabular-nums`) for IDs, SHA-256 prefixes, timers, and logs.
- Layout guardrails: `white-space: nowrap; flex-shrink: 0` on all buttons, tabs, and badges; zero horizontal overflow across `320px`, `375px`, `768px`, `1024px`, `1440px`, and `1920px`; WCAG 2.1 AA contrast (`>= 4.5:1`); monochrome Lucide icons only; visible focus rings; `Escape` and backdrop dismissal on drawers and modals.

## 6. Stack and deployment

- Frontend: Next.js 15 (App Router), React 19, TypeScript, Tailwind CSS v4 (`src/`).
- Backend: Python 3.12, FastAPI, Pydantic v2, `pypdf`, `httpx` (`ingestq/`, `api/index.py`).
- Database: PostgreSQL (`pgvector` HNSW, `tsvector` GIN, `FOR UPDATE SKIP LOCKED` RPCs) via Supabase REST/RPC, with SQLite WAL fallback for offline local execution.
- Local tooling: `python -m venv .venv`, `pytest`, `ruff`, `npm run typecheck`, `npm run lint`, `npm run build`, standalone worker CLI `python -m ingestq.worker`.
- Deployment: Vercel hybrid routing (`vercel.json`) serving Next.js and Python FastAPI serverless functions.

## 7. Implementation roadmap

1. Ecosystem audit, documentation, `LICENSE`, `.env.example`, and public GitHub repository with 15 topics.
2. PostgreSQL schema (`docs/supabase_schema.sql`), live migration, and SQLite WAL parity.
3. Python ingestion engine (`config`, `models`, `parser`, `chunker`, `embeddings`, `webhook`, `seed`, `storage`, `worker`, `server`, `api/index.py`) and `pytest` + `ruff` verification.
4. Next.js Industrial Light Dispatch console (`/`, `/dlq`, `/documents`) with full accessibility and responsive layout.
5. Automated verification, Vercel live deployment, end-to-end API/DB smoke checks, and Playwright + accessibility checks at mobile and desktop viewports.
6. Final stage (deferred): project logo, live screenshots, and `docs/images/ingestq_demo.gif`.
