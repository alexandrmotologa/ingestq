# ingestq

Live console: [ingestq.vercel.app](https://ingestq.vercel.app)

Asynchronous RAG document ingestion queue with PostgreSQL `FOR UPDATE SKIP LOCKED` worker leases, tiered parsing (`fast_text`, `table_struct`, `ocr_vlm_route`), SHA-256 chunk deduplication, exponential backoff with jitter, Dead-Letter Queue (DLQ) inspect/patch/replay, and atomic tombstone deletion.

Built with Python 3.12, FastAPI, PostgreSQL (`pgvector` + `tsvector`), SQLite WAL local fallback, Next.js 15, React 19, TypeScript, and Tailwind CSS.

## Why ingestq exists

Synchronous upload handlers that parse files, chunk text, generate embeddings, and write vectors inside one HTTP request fail under real workloads:

- Batch uploads time out at API gateways (`504`) when parsing takes tens of seconds.
- Re-uploading unchanged documents or small edits re-embeds every chunk and wastes tokens.
- One corrupt file, encrypted PDF, or `429 Rate Limit` error aborts the entire batch without retries or a DLQ.
- Deleting a document without atomic tombstones leaves revoked chunks active in vector search.
- Sending simple text pages through OCR or VLM pipelines increases cost and latency unnecessarily.

`ingestq` returns `202 Accepted` on intake, persists jobs to PostgreSQL (or SQLite WAL locally), and processes them in discrete, recoverable stages with full event history.

## Ecosystem positioning (0% overlap)

Each linked repository is public on GitHub and handles a distinct responsibility:

| Repository | Responsibility | Difference from `ingestq` |
| --- | --- | --- |
| [vectorsync](https://github.com/alexandrmotologa/vectorsync) | Incremental CDC content-hash delta engine over database rows | Syncs existing DB rows; does not provide an HTTP `202` upload queue, `SKIP LOCKED` leases, tiered parsing, or DLQ replay |
| [docuvision](https://github.com/alexandrmotologa/docuvision) | Local VLM PDF rasterizer and schema validator | Runs heavy local VLM extraction; does not orchestrate async Postgres job queues, retries, tombstones, or DLQ state machines |
| [tablerip](https://github.com/alexandrmotologa/tablerip) | Pure Go financial table extractor to Parquet | Extracts table geometry; does not manage RAG ingestion queues or `pgvector` indexes |
| [flowweaver](https://github.com/alexandrmotologa/flowweaver) | Go webhook proxy with HMAC approvals and DLQ | Relays n8n webhooks; does not parse files, chunk text, deduplicate embeddings, or issue RAG tombstones |
| [batchpilot](https://github.com/alexandrmotologa/batchpilot) | Async LLM batch API orchestrator | Schedules provider batch requests; does not run document ingestion stages or vector tombstones |
| [chunkcraft](https://github.com/alexandrmotologa/chunkcraft) | Visual text-splitting benchmark studio | Evaluates chunking algorithms; does not manage durable job queues or fault recovery |
| [reranklab](https://github.com/alexandrmotologa/reranklab) | Retrieval and reranking benchmark (`Recall@K`, `MRR`, `NDCG@K`) | Evaluates post-ingestion retrieval quality; consumes indexed chunks |
| [uploadgate](https://github.com/alexandrmotologa/uploadgate) | Go binary upload firewall for S3, R2, GCS, and MinIO | Validates raw object uploads; does not parse, chunk, deduplicate, or vectorize documents |
| [queuelens](https://github.com/alexandrmotologa/queuelens) | Go queue observability dashboard for Redis and Valkey | Monitors Redis/Valkey queues; does not run a PostgreSQL `SKIP LOCKED` RAG pipeline |
| [temporag](https://github.com/alexandrmotologa/temporag) | Bi-temporal RAG engine on Postgres `daterange` (GiST) | Handles time-travel queries over versioned facts; does not handle file ingestion queues or DLQ replay |
| [tenantrag](https://github.com/alexandrmotologa/tenantrag) | Multi-tenant RAG isolation with Postgres RLS | Tests tenant access boundaries; does not run ingestion workers or tiered parsing |
| [ragdoctor](https://github.com/alexandrmotologa/ragdoctor) | Post-index contradiction and dead-chunk auditor | Audits indexed corpora for knowledge rot; does not orchestrate ingestion jobs |

## Core capabilities

- Async HTTP `202 Accepted` intake with size bounds (2 MB/file, 10 files/batch), MIME/extension allowlist (`.md`, `.txt`, `.csv`, `.json`, `.pdf`), UTF-8 validation, and idempotency keys (`workspace_id + file_hash + version`).
- Atomic worker lease claiming via PostgreSQL `FOR UPDATE SKIP LOCKED` (and `BEGIN IMMEDIATE` on SQLite WAL) with automatic crash recovery when `lease_expires_at < now()`.
- Tiered parsing router choosing `fast_text` (`$0.000/page`), `table_struct` (`$0.0005/page`), or `ocr_vlm_route` (`$0.012/page` estimated) deterministically, with optional Gemini VLM extraction when configured and a deterministic fallback when no API key is set.
- Structure-safe chunking that preserves Markdown headings and table rows without splitting mid-row, paired with `SHA-256` chunk hashing (`normalized_text::section_path`).
- Paragraph-level deduplication that reuses existing 384-dim embeddings on document updates (and flags intra-document duplicates), logging exact tokens and USD saved.
- Exponential backoff with full jitter (`base=2s`, `max=60s`, `max_attempts=3`) for transient errors (`429`, timeouts, expired leases), and direct `dead_letter` routing for permanent errors (`corrupt_encoding`, `encrypted_file`, `corrupt_pdf`, `empty_document`).
- DLQ inspector with structured error codes, attempt timeline, safe override patching (`force_tier`, `encoding`, `simulate_recovery`), and single/bulk replay.
- Atomic tombstone deletion that revokes all chunks (`is_active = false`), cancels open jobs, and writes an immutable `ingestq_tombstones` audit record so revoked content disappears immediately from search.
- Anti-SSRF outbound completion webhooks with HTTPS-only enforcement, DNS/IP validation, redirect blocking, and `X-IngestQ-Signature-256` HMAC-SHA256 signing.
- Standalone Python worker CLI (`python -m ingestq.worker`) and serverless-safe tick/drain endpoints (`POST /api/workers/tick`, `POST /api/workers/drain`).

## Local quick start

### 1. Backend (Python 3.12 + SQLite WAL fallback)

```bash
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# macOS / Linux: source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env
uvicorn ingestq.server:app --reload --port 8000
```

Run a standalone background worker loop against the same queue:

```bash
python -m ingestq.worker --poll-interval 1.0 --worker-id worker-cli-1
```

### 2. Frontend (Next.js 15)

```bash
npm install
npm run dev
```

Open `http://localhost:3000`. Next.js rewrites `/api/*` to `http://127.0.0.1:8000/api/*` during local development.

### 3. Tests, lint, and build

```bash
pytest
ruff check .
npm run typecheck
npm run lint
npm run build
```

## Storage modes

- SQLite WAL (`INGESTQ_STORAGE_MODE=sqlite`): zero external setup, stored at `.ingestq/ingestq.db` (or `INGESTQ_SQLITE_PATH`). Uses `BEGIN IMMEDIATE` for atomic job claiming and cosine + FTS5/token hybrid search.
- PostgreSQL / Supabase (`INGESTQ_STORAGE_MODE=supabase`): executes `docs/supabase_schema.sql` (`ingestq_*` tables, HNSW `pgvector` index, GIN `tsvector` index, `FOR UPDATE SKIP LOCKED` claim RPC, atomic tombstone RPC, and RLS policies). Configure `SUPABASE_URL` and `SUPABASE_ANON_KEY` (or `SUPABASE_SERVICE_ROLE_KEY`).

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): component flow, parsing matrix, security controls, and fallback behavior.
- [docs/QUEUE_AND_SKIP_LOCKED.md](docs/QUEUE_AND_SKIP_LOCKED.md): lease state machine, SQLite parity, backoff math, and DLQ replay rules.
- [docs/supabase_schema.sql](docs/supabase_schema.sql): idempotent PostgreSQL schema, indexes, RLS policies, and RPC definitions.
- [MASTER_PLAN.md](MASTER_PLAN.md): full specification, edge cases, and implementation roadmap.

## API overview

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/api/health` | Health status, active storage backend, queue counts |
| `POST` | `/api/ingest` | Enqueue one or more documents (returns `202 Accepted` or `200` on idempotent hit) |
| `POST` | `/api/seed` | Load the realistic mixed enterprise sample batch (with optional `auto_drain`) |
| `GET` | `/api/jobs` | List jobs with optional `status` filter and aggregate telemetry |
| `GET` | `/api/jobs/{job_id}` | Fetch job detail and per-stage event timeline |
| `POST` | `/api/jobs/{job_id}/fault` | Trigger sandbox fault modes (`rate_limit_429`, `lease_expiry`, `clear`) |
| `POST` | `/api/workers/tick` | Claim and execute one eligible job (supports optional `job_id` and `worker_id`) |
| `POST` | `/api/workers/drain` | Drain eligible queued and expired-lease jobs up to `max_jobs` |
| `GET` | `/api/dlq` | List jobs in `dead_letter` with error metadata and retry history |
| `POST` | `/api/dlq/{job_id}/replay` | Patch optional override config and replay a DLQ job back to `queued` |
| `POST` | `/api/dlq/replay-bulk` | Replay multiple DLQ jobs in one request |
| `GET` | `/api/documents` | List active and tombstoned documents with dedup metrics |
| `GET` | `/api/documents/{doc_id}/chunks` | Inspect chunks, SHA-256 hashes, reuse flags, and tombstone timestamps |
| `DELETE` | `/api/documents/{doc_id}` | Atomically tombstone document, chunks, open jobs, and record audit entry |
| `GET` | `/api/tombstones` | List immutable tombstone revocation audit records |
| `POST` | `/api/search` | Hybrid vector + full-text search verifying tombstoned chunks are excluded |
| `GET` | `/api/export` | Export audit ledger as CSV (formula-safe) or JSON |

## License

MIT License. See [LICENSE](LICENSE).
