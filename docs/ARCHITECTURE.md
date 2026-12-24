# Architecture

`ingestq` separates HTTP intake from multi-stage document parsing and vector indexing so batch uploads stay fast and single-file failures stay contained.

## Request and worker flow

1. Intake (`POST /api/ingest` or `POST /api/seed`):
   - Validates workspace ID pattern (`^[a-zA-Z0-9_-]{8,64}$`), file extension and MIME allowlist, per-file byte limit (2 MB), batch count limit (10 files), and per-IP rate limit.
   - Computes `file_hash = sha256(raw_bytes)` and `idempotency_key = sha256(workspace_id + ":" + doc_id + ":" + file_hash + ":" + version)`.
   - If the `idempotency_key` already exists in the workspace, returns HTTP `200` with the existing job instead of queuing duplicate work.
   - Otherwise persists the job row with `status = 'queued'` and returns HTTP `202 Accepted`.

2. Claiming (`POST /api/workers/tick`, `POST /api/workers/drain`, or `python -m ingestq.worker`):
   - Atomically locks one eligible job (`queued` with `next_run_at <= now()`, or `processing` with `lease_expires_at < now()`).
   - Increments `attempt_count`, records `worker_id`, and sets `lease_expires_at = now() + lease_seconds`.

3. Stage pipeline inside one claimed job:
   - `tiered_parse`: decodes bytes using UTF-8 (stripping BOM), or the job's patched `encoding` override (`latin-1`, `utf-8-replace`). For `.pdf`, extracts page text via `pypdf` and catches encryption/corruption errors. Scores text density, table syntax, and numeric ratios to pick `fast_text`, `table_struct`, or `ocr_vlm_route`.
   - `chunk_struct`: splits normalized text by headings and paragraph boundaries while keeping Markdown tables and CSV headers/rows intact.
   - `sha256_dedup`: computes `chunk_hash = sha256(normalized_text + "::" + section_path)` for each chunk. Reuses existing active embeddings from the same workspace when hashes match, flags intra-document duplicate hashes, and calculates exact tokens and USD saved.
   - `embed_upsert`: generates deterministic 384-dimensional normalized vectors for new chunks only, upserts `(workspace_id, doc_id, chunk_index)`, and atomically marks any removed trailing chunks from an older version as tombstoned (`is_active = false`, `tombstoned_at = now()`).
   - `webhook_notify`: if a completion webhook URL was configured on the job and passes anti-SSRF checks, sends a signed JSON payload (`X-IngestQ-Signature-256`).

4. Deletion and tombstones (`DELETE /api/documents/{doc_id}`):
   - Marks the document row `status = 'tombstoned'`.
   - Sets `is_active = false` and `tombstoned_at = now()` on all chunks for `(workspace_id, doc_id)`.
   - Transitions open `queued` or `processing` jobs for that `doc_id` to `tombstoned`.
   - Appends an immutable row in `ingestq_tombstones`.

## Tiered parsing cost model

| Tier | Trigger rule | Estimated cost / page | Behavior |
| --- | --- | --- | --- |
| `fast_text` | Plain text/Markdown/JSON or PDF with `>= 120 chars/page` and low control ratio | `$0.0000` | Heading-aware text extraction |
| `table_struct` | CSV, pipe tables (`|`), tab-aligned tables, or numeric density `> 22%` | `$0.0005` | Preserves header/row integrity during chunking |
| `ocr_vlm_route` | PDF/text with `< 40 chars/page`, scanned markers, or image-only layout | `$0.0120` | Calls optional Gemini API with Pydantic validation; deterministic diagnostic fallback when key is unset |

Savings report compares actual tiered cost against routing every page through `ocr_vlm_route`.

## Embeddings and deterministic fallback

`ingestq/embeddings.py` produces deterministic 384-dimensional unit-normalized vectors locally using signed feature hashing across word unigrams, bigrams, and character trigrams. That lets the full queue, SHA-256 reuse check, `pgvector` HNSW cosine index, and hybrid verification search run accurately with zero mandatory API keys.

## Security controls

- Strict allowlist for extensions and MIME types; binary executables and archives are rejected with HTTP `415`.
- Workspace isolation enforced on every query and mutation.
- Rate limits backed by PostgreSQL atomic counter RPC (`ingestq_consume_rate_limit`) or SQLite WAL equivalent.
- Outbound webhook validator enforces HTTPS, rejects embedded credentials, resolves DNS and blocks loopback, private, link-local, multicast, reserved, and metadata IP ranges, disables redirects, and signs payloads with HMAC-SHA256.
- CSV export neutralizes formula injection prefixes (`=`, `+`, `-`, `@`, `\t`, `\r`).
- API error responses return sanitized codes and remediation messages without leaking stack traces or secrets.
