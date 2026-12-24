"""Dual-mode persistence layer: PostgreSQL/Supabase RPCs and SQLite WAL fallback."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import httpx

from ingestq.config import Settings
from ingestq.embeddings import cosine_similarity, format_pgvector, parse_pgvector, tokenize
from ingestq.models import QueueTelemetry


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _parse_dt(raw: str | None) -> datetime | None:
    if not raw:
        return None
    text = raw.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def _sanitize_job(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    out.pop("raw_content_b64", None)
    for key in ("override_config", "metrics_json"):
        val = out.get(key)
        if isinstance(val, str):
            try:
                out[key] = json.loads(val)
            except json.JSONDecodeError:
                out[key] = {}
        elif val is None:
            out[key] = {}
    return out


class StorageBackend(Protocol):
    backend_name: str
    search_engine: str

    async def enqueue_job(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        filename: str,
        mime_type: str,
        file_hash: str,
        version: int,
        raw_content_b64: str,
        size_bytes: int,
        priority: int,
        max_attempts: int,
        idempotency_key: str,
        fault_mode: str | None = None,
        webhook_url: str | None = None,
        override_config: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], bool]: ...

    async def claim_next_job(
        self,
        workspace_id: str,
        worker_id: str,
        lease_seconds: int,
        target_job_id: str | None = None,
    ) -> tuple[dict[str, Any] | None, bool]: ...

    async def get_active_hashes(
        self,
        workspace_id: str,
        hashes: list[str],
    ) -> dict[str, dict[str, Any]]: ...

    async def count_active_chunks(
        self,
        workspace_id: str,
        exclude_doc_id: str | None = None,
    ) -> int: ...

    async def commit_job_success(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        parse_tier: str,
        page_count: int,
        total_chunks: int,
        dedup_skipped: int,
        tokens_saved: int,
        cost_saved_usd: float,
        parse_cost_usd: float,
        baseline_ocr_cost_usd: float,
        metrics_json: dict[str, Any],
        chunks: list[dict[str, Any]],
    ) -> int: ...

    async def record_job_failure(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        next_status: str,
        stage: str,
        error_code: str,
        error_message: str,
        remediation_hint: str,
        backoff_seconds: float = 0.0,
        metrics_json: dict[str, Any] | None = None,
    ) -> None: ...

    async def replay_dlq_job(
        self,
        workspace_id: str,
        job_id: str,
        override_config: dict[str, Any] | None = None,
        clear_fault: bool = False,
    ) -> dict[str, Any] | None: ...

    async def set_fault_mode(
        self,
        workspace_id: str,
        job_id: str,
        fault_mode: str,
    ) -> dict[str, Any] | None: ...

    async def append_event(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        stage: str,
        level: str,
        message: str,
        duration_ms: int = 0,
        metadata_json: dict[str, Any] | None = None,
    ) -> None: ...

    async def list_jobs(
        self,
        workspace_id: str,
        status: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]: ...

    async def get_job_detail(
        self,
        workspace_id: str,
        job_id: str,
    ) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]: ...

    async def list_documents(self, workspace_id: str) -> list[dict[str, Any]]: ...

    async def list_chunks(
        self,
        workspace_id: str,
        doc_id: str | None = None,
    ) -> list[dict[str, Any]]: ...

    async def tombstone_document(
        self,
        workspace_id: str,
        doc_id: str,
        reason: str = "user_requested",
    ) -> dict[str, Any] | None: ...

    async def list_tombstones(self, workspace_id: str) -> list[dict[str, Any]]: ...

    async def search_chunks(
        self,
        workspace_id: str,
        query_text: str,
        query_embedding: list[float],
        limit: int = 10,
        include_tombstoned: bool = False,
    ) -> list[dict[str, Any]]: ...

    async def consume_rate_limit(
        self,
        bucket_key: str,
        limit: int,
        window_seconds: int,
    ) -> tuple[bool, int]: ...


def compute_telemetry(
    jobs: list[dict[str, Any]],
    documents: list[dict[str, Any]],
) -> QueueTelemetry:
    counts = {"queued": 0, "processing": 0, "active": 0, "dead_letter": 0, "tombstoned": 0}
    for job in jobs:
        st = job.get("status", "queued")
        if st in counts:
            counts[st] += 1

    total_chunks = 0
    dedup_skipped = 0
    tokens_saved = 0
    cost_saved = 0.0
    parse_cost = 0.0
    baseline_ocr = 0.0
    tier_counts: dict[str, int] = {"fast_text": 0, "table_struct": 0, "ocr_vlm_route": 0}

    for doc in documents:
        if doc.get("status") != "tombstoned":
            total_chunks += int(doc.get("total_chunks") or 0)
            dedup_skipped += int(doc.get("dedup_skipped_chunks") or 0)
        tier = doc.get("parse_tier")
        if tier:
            tier_counts[tier] = tier_counts.get(tier, 0) + 1

    # Accumulate cumulative token and parsing cost savings across all completed jobs
    for job in jobs:
        if job.get("status") in {"active", "tombstoned"}:
            metrics = job.get("metrics_json") or {}
            if not isinstance(metrics, dict):
                continue
            tokens_saved += int(metrics.get("tokens_saved") or 0)
            cost_saved += float(metrics.get("cost_saved_usd") or 0.0)
            parse_cost += float(metrics.get("parse_cost_usd") or 0.0)
            baseline_ocr += float(metrics.get("baseline_ocr_cost_usd") or 0.0)

    # total_chunks already includes reused chunks; do not double-count dedup_skipped
    dedup_pct = (
        round(min(100.0, (dedup_skipped / total_chunks) * 100.0), 1)
        if total_chunks > 0 and dedup_skipped > 0
        else 0.0
    )

    return QueueTelemetry(
        queued=counts["queued"],
        processing=counts["processing"],
        active=counts["active"],
        dead_letter=counts["dead_letter"],
        tombstoned=counts["tombstoned"],
        total_jobs=len(jobs),
        total_chunks=total_chunks,
        dedup_skipped_chunks=dedup_skipped,
        dedup_savings_pct=dedup_pct,
        tokens_saved=tokens_saved,
        cost_saved_usd=round(cost_saved, 6),
        parse_cost_usd=round(parse_cost, 6),
        baseline_ocr_cost_usd=round(baseline_ocr, 6),
        tier_savings_usd=round(max(0.0, baseline_ocr - parse_cost), 6),
        tier_counts=tier_counts,
    )


class SqliteStorage:
    """Offline-capable SQLite WAL backend with BEGIN IMMEDIATE atomic leases."""

    backend_name = "sqlite_wal"
    search_engine = "cosine_token_hybrid"

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self._db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 5000;")
        conn.execute("PRAGMA foreign_keys = ON;")
        return conn

    def _init_schema(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS ingestq_workspaces (
                      id TEXT PRIMARY KEY,
                      created_at TEXT NOT NULL,
                      last_seen_at TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS ingestq_documents (
                      workspace_id TEXT NOT NULL,
                      doc_id TEXT NOT NULL,
                      filename TEXT NOT NULL,
                      mime_type TEXT NOT NULL,
                      file_hash TEXT NOT NULL,
                      version INTEGER NOT NULL DEFAULT 1,
                      status TEXT NOT NULL DEFAULT 'queued',
                      parse_tier TEXT,
                      page_count INTEGER NOT NULL DEFAULT 1,
                      total_chunks INTEGER NOT NULL DEFAULT 0,
                      dedup_skipped_chunks INTEGER NOT NULL DEFAULT 0,
                      tokens_saved INTEGER NOT NULL DEFAULT 0,
                      cost_saved_usd REAL NOT NULL DEFAULT 0,
                      parse_cost_usd REAL NOT NULL DEFAULT 0,
                      baseline_ocr_cost_usd REAL NOT NULL DEFAULT 0,
                      tombstoned_at TEXT,
                      tombstone_reason TEXT,
                      created_at TEXT NOT NULL,
                      updated_at TEXT NOT NULL,
                      PRIMARY KEY (workspace_id, doc_id)
                    );
                    CREATE TABLE IF NOT EXISTS ingestq_jobs (
                      id TEXT PRIMARY KEY,
                      workspace_id TEXT NOT NULL,
                      doc_id TEXT NOT NULL,
                      filename TEXT NOT NULL,
                      mime_type TEXT NOT NULL,
                      file_hash TEXT NOT NULL,
                      version INTEGER NOT NULL DEFAULT 1,
                      raw_content_b64 TEXT NOT NULL,
                      size_bytes INTEGER NOT NULL,
                      status TEXT NOT NULL DEFAULT 'queued',
                      current_stage TEXT NOT NULL DEFAULT 'queued',
                      priority INTEGER NOT NULL DEFAULT 50,
                      attempt_count INTEGER NOT NULL DEFAULT 0,
                      max_attempts INTEGER NOT NULL DEFAULT 3,
                      worker_id TEXT,
                      lease_expires_at TEXT,
                      next_run_at TEXT NOT NULL,
                      error_code TEXT,
                      error_message TEXT,
                      remediation_hint TEXT,
                      fault_mode TEXT,
                      webhook_url TEXT,
                      idempotency_key TEXT NOT NULL,
                      override_config TEXT NOT NULL DEFAULT '{}',
                      metrics_json TEXT NOT NULL DEFAULT '{}',
                      started_at TEXT,
                      completed_at TEXT,
                      created_at TEXT NOT NULL,
                      updated_at TEXT NOT NULL,
                      UNIQUE (workspace_id, idempotency_key)
                    );
                    CREATE TABLE IF NOT EXISTS ingestq_chunks (
                      id TEXT PRIMARY KEY,
                      workspace_id TEXT NOT NULL,
                      doc_id TEXT NOT NULL,
                      chunk_index INTEGER NOT NULL,
                      section_path TEXT NOT NULL,
                      content TEXT NOT NULL,
                      chunk_hash TEXT NOT NULL,
                      token_count INTEGER NOT NULL,
                      parse_tier TEXT NOT NULL,
                      is_active INTEGER NOT NULL DEFAULT 1,
                      dedup_reused INTEGER NOT NULL DEFAULT 0,
                      tombstoned_at TEXT,
                      embedding TEXT NOT NULL,
                      created_at TEXT NOT NULL,
                      updated_at TEXT NOT NULL,
                      UNIQUE (workspace_id, doc_id, chunk_index)
                    );
                    CREATE INDEX IF NOT EXISTS idx_sq_chunks_hash
                      ON ingestq_chunks (workspace_id, chunk_hash, is_active);
                    CREATE TABLE IF NOT EXISTS ingestq_events (
                      id INTEGER PRIMARY KEY AUTOINCREMENT,
                      job_id TEXT NOT NULL,
                      workspace_id TEXT NOT NULL,
                      doc_id TEXT NOT NULL,
                      stage TEXT NOT NULL,
                      level TEXT NOT NULL DEFAULT 'info',
                      message TEXT NOT NULL,
                      duration_ms INTEGER NOT NULL DEFAULT 0,
                      metadata_json TEXT NOT NULL DEFAULT '{}',
                      created_at TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS ingestq_tombstones (
                      id INTEGER PRIMARY KEY AUTOINCREMENT,
                      workspace_id TEXT NOT NULL,
                      doc_id TEXT NOT NULL,
                      filename TEXT NOT NULL,
                      reason TEXT NOT NULL,
                      chunks_revoked INTEGER NOT NULL DEFAULT 0,
                      previous_file_hash TEXT,
                      created_at TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS ingestq_rate_limits (
                      bucket_key TEXT PRIMARY KEY,
                      request_count INTEGER NOT NULL DEFAULT 0,
                      window_reset_at REAL NOT NULL,
                      updated_at REAL NOT NULL
                    );
                    """
                )
            finally:
                conn.close()

    def _ensure_ws(self, conn: sqlite3.Connection, workspace_id: str, now_iso: str) -> None:
        conn.execute(
            """
            INSERT INTO ingestq_workspaces (id, created_at, last_seen_at)
            VALUES (?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET last_seen_at = excluded.last_seen_at
            """,
            (workspace_id, now_iso, now_iso),
        )

    async def enqueue_job(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        filename: str,
        mime_type: str,
        file_hash: str,
        version: int,
        raw_content_b64: str,
        size_bytes: int,
        priority: int,
        max_attempts: int,
        idempotency_key: str,
        fault_mode: str | None = None,
        webhook_url: str | None = None,
        override_config: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], bool]:
        now_iso = _iso(_utc_now()) or ""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                self._ensure_ws(conn, workspace_id, now_iso)
                existing = conn.execute(
                    "SELECT * FROM ingestq_jobs WHERE workspace_id = ? AND idempotency_key = ?",
                    (workspace_id, idempotency_key),
                ).fetchone()
                if existing:
                    conn.execute("COMMIT")
                    return _sanitize_job(dict(existing)), True

                conn.execute(
                    """
                    INSERT INTO ingestq_documents (
                      workspace_id, doc_id, filename, mime_type, file_hash, version,
                      status, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?)
                    ON CONFLICT(workspace_id, doc_id) DO UPDATE SET
                      filename = excluded.filename,
                      mime_type = excluded.mime_type,
                      file_hash = excluded.file_hash,
                      version = MAX(ingestq_documents.version, excluded.version),
                      status = 'queued',
                      tombstoned_at = NULL,
                      tombstone_reason = NULL,
                      updated_at = excluded.updated_at
                    """,
                    (workspace_id, doc_id, filename, mime_type, file_hash, version, now_iso, now_iso),
                )
                conn.execute(
                    """
                    INSERT INTO ingestq_jobs (
                      id, workspace_id, doc_id, filename, mime_type, file_hash, version,
                      raw_content_b64, size_bytes, status, current_stage, priority,
                      attempt_count, max_attempts, next_run_at, fault_mode, webhook_url,
                      idempotency_key, override_config, metrics_json, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', 'queued', ?, 0, ?, ?, ?, ?, ?, ?, '{}', ?, ?)
                    """,
                    (
                        job_id,
                        workspace_id,
                        doc_id,
                        filename,
                        mime_type,
                        file_hash,
                        version,
                        raw_content_b64,
                        size_bytes,
                        max(1, min(100, priority)),
                        max(1, min(10, max_attempts)),
                        now_iso,
                        fault_mode,
                        webhook_url,
                        idempotency_key,
                        json.dumps(override_config or {}),
                        now_iso,
                        now_iso,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json, created_at)
                    VALUES (?, ?, ?, 'queued', 'info', ?, 0, ?, ?)
                    """,
                    (
                        job_id,
                        workspace_id,
                        doc_id,
                        f"Accepted {filename} (v{version}, {size_bytes} bytes) into queue",
                        json.dumps({"priority": priority, "idempotency_key": idempotency_key[:12]}),
                        now_iso,
                    ),
                )
                inserted = conn.execute("SELECT * FROM ingestq_jobs WHERE id = ?", (job_id,)).fetchone()
                conn.execute("COMMIT")
                return _sanitize_job(dict(inserted)), False
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    async def claim_next_job(
        self,
        workspace_id: str,
        worker_id: str,
        lease_seconds: int,
        target_job_id: str | None = None,
    ) -> tuple[dict[str, Any] | None, bool]:
        now = _utc_now()
        now_iso = _iso(now) or ""
        lease_iso = _iso(now + timedelta(seconds=max(5, lease_seconds))) or ""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                params: list[Any] = [workspace_id, now_iso, now_iso]
                target_clause = ""
                if target_job_id:
                    target_clause = "AND id = ?"
                    params.append(target_job_id)

                row = conn.execute(
                    f"""
                    SELECT * FROM ingestq_jobs
                    WHERE workspace_id = ?
                      AND (
                        (status = 'queued' AND next_run_at <= ?)
                        OR (status = 'processing' AND lease_expires_at < ?)
                      )
                      {target_clause}
                    ORDER BY priority DESC, created_at ASC
                    LIMIT 1
                    """,
                    params,
                ).fetchone()
                if not row:
                    conn.execute("COMMIT")
                    return None, False

                reclaimed = row["status"] == "processing"
                new_attempt = int(row["attempt_count"]) + 1
                started_at = row["started_at"] or now_iso
                conn.execute(
                    """
                    UPDATE ingestq_jobs
                    SET status = 'processing',
                        worker_id = ?,
                        attempt_count = ?,
                        lease_expires_at = ?,
                        started_at = ?,
                        updated_at = ?
                    WHERE id = ? AND workspace_id = ?
                    """,
                    (worker_id, new_attempt, lease_iso, started_at, now_iso, row["id"], workspace_id),
                )
                msg = (
                    f"Reclaimed expired lease on attempt {new_attempt} by {worker_id}"
                    if reclaimed
                    else f"Claimed lease on attempt {new_attempt} by {worker_id}"
                )
                conn.execute(
                    """
                    INSERT INTO ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json, created_at)
                    VALUES (?, ?, ?, 'claimed', ?, ?, 0, ?, ?)
                    """,
                    (
                        row["id"],
                        workspace_id,
                        row["doc_id"],
                        "warn" if reclaimed else "info",
                        msg,
                        json.dumps({"worker_id": worker_id, "reclaimed_lease": reclaimed}),
                        now_iso,
                    ),
                )
                updated = conn.execute("SELECT * FROM ingestq_jobs WHERE id = ?", (row["id"],)).fetchone()
                conn.execute("COMMIT")
                # Keep raw_content_b64 for worker parsing
                result = dict(updated)
                result["override_config"] = json.loads(result.get("override_config") or "{}")
                result["metrics_json"] = json.loads(result.get("metrics_json") or "{}")
                return result, reclaimed
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    async def get_active_hashes(
        self,
        workspace_id: str,
        hashes: list[str],
    ) -> dict[str, dict[str, Any]]:
        if not hashes:
            return {}
        placeholders = ",".join("?" for _ in hashes)
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    f"""
                    SELECT chunk_hash, embedding, doc_id, token_count
                    FROM ingestq_chunks
                    WHERE workspace_id = ? AND is_active = 1 AND chunk_hash IN ({placeholders})
                    ORDER BY updated_at DESC
                    """,
                    [workspace_id, *hashes],
                ).fetchall()
                found: dict[str, dict[str, Any]] = {}
                for row in rows:
                    h = row["chunk_hash"]
                    if h not in found:
                        found[h] = {
                            "embedding": parse_pgvector(row["embedding"]),
                            "doc_id": row["doc_id"],
                            "token_count": int(row["token_count"]),
                        }
                return found
            finally:
                conn.close()

    async def count_active_chunks(
        self,
        workspace_id: str,
        exclude_doc_id: str | None = None,
    ) -> int:
        with self._lock:
            conn = self._connect()
            try:
                if exclude_doc_id:
                    row = conn.execute(
                        "SELECT COUNT(*) AS cnt FROM ingestq_chunks WHERE workspace_id = ? AND is_active = 1 AND doc_id <> ?",
                        (workspace_id, exclude_doc_id),
                    ).fetchone()
                else:
                    row = conn.execute(
                        "SELECT COUNT(*) AS cnt FROM ingestq_chunks WHERE workspace_id = ? AND is_active = 1",
                        (workspace_id,),
                    ).fetchone()
                return int(row["cnt"]) if row else 0
            finally:
                conn.close()

    async def commit_job_success(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        parse_tier: str,
        page_count: int,
        total_chunks: int,
        dedup_skipped: int,
        tokens_saved: int,
        cost_saved_usd: float,
        parse_cost_usd: float,
        baseline_ocr_cost_usd: float,
        metrics_json: dict[str, Any],
        chunks: list[dict[str, Any]],
    ) -> int:
        now_iso = _iso(_utc_now()) or ""
        max_idx = -1
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                job_row = conn.execute(
                    "SELECT version FROM ingestq_jobs WHERE workspace_id = ? AND id = ?",
                    (workspace_id, job_id),
                ).fetchone()
                doc_row = conn.execute(
                    "SELECT status, version FROM ingestq_documents WHERE workspace_id = ? AND doc_id = ?",
                    (workspace_id, doc_id),
                ).fetchone()
                if doc_row and doc_row["status"] == "tombstoned":
                    conn.execute(
                        """
                        UPDATE ingestq_jobs
                        SET status = 'tombstoned',
                            current_stage = 'tombstoned',
                            worker_id = NULL,
                            lease_expires_at = NULL,
                            metrics_json = ?,
                            updated_at = ?
                        WHERE workspace_id = ? AND id = ?
                        """,
                        (
                            json.dumps({**metrics_json, "skipped_reason": "tombstoned_mid_flight"}),
                            now_iso,
                            workspace_id,
                            job_id,
                        ),
                    )
                    conn.execute("COMMIT")
                    return -1
                if (
                    doc_row
                    and job_row
                    and doc_row["status"] == "active"
                    and int(job_row["version"]) < int(doc_row["version"])
                ):
                    conn.execute(
                        """
                        UPDATE ingestq_jobs
                        SET status = 'active',
                            current_stage = 'active',
                            worker_id = NULL,
                            lease_expires_at = NULL,
                            metrics_json = ?,
                            completed_at = ?,
                            updated_at = ?
                        WHERE workspace_id = ? AND id = ?
                        """,
                        (
                            json.dumps(
                                {
                                    **metrics_json,
                                    "skipped_reason": "superseded_by_newer_version",
                                    "superseded_by_version": int(doc_row["version"]),
                                }
                            ),
                            now_iso,
                            now_iso,
                            workspace_id,
                            job_id,
                        ),
                    )
                    conn.execute("COMMIT")
                    return -1

                for c in chunks:
                    emb = c["embedding"]
                    emb_text = emb if isinstance(emb, str) else format_pgvector(emb)
                    conn.execute(
                        """
                        INSERT INTO ingestq_chunks (
                          id, workspace_id, doc_id, chunk_index, section_path, content,
                          chunk_hash, token_count, parse_tier, is_active, dedup_reused,
                          tombstoned_at, embedding, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, NULL, ?, ?, ?)
                        ON CONFLICT(workspace_id, doc_id, chunk_index) DO UPDATE SET
                          id = excluded.id,
                          section_path = excluded.section_path,
                          content = excluded.content,
                          chunk_hash = excluded.chunk_hash,
                          token_count = excluded.token_count,
                          parse_tier = excluded.parse_tier,
                          is_active = 1,
                          dedup_reused = excluded.dedup_reused,
                          tombstoned_at = NULL,
                          embedding = excluded.embedding,
                          updated_at = excluded.updated_at
                        """,
                        (
                            c["id"],
                            workspace_id,
                            doc_id,
                            int(c["chunk_index"]),
                            c["section_path"],
                            c["content"],
                            c["chunk_hash"],
                            int(c["token_count"]),
                            c["parse_tier"],
                            1 if c.get("dedup_reused") else 0,
                            emb_text,
                            now_iso,
                            now_iso,
                        ),
                    )
                    max_idx = max(max_idx, int(c["chunk_index"]))

                cur = conn.execute(
                    """
                    UPDATE ingestq_chunks
                    SET is_active = 0, tombstoned_at = ?, updated_at = ?
                    WHERE workspace_id = ? AND doc_id = ? AND chunk_index > ? AND is_active = 1
                    """,
                    (now_iso, now_iso, workspace_id, doc_id, max_idx),
                )
                stale_count = cur.rowcount

                conn.execute(
                    """
                    UPDATE ingestq_documents
                    SET status = 'active',
                        parse_tier = ?,
                        page_count = ?,
                        total_chunks = ?,
                        dedup_skipped_chunks = ?,
                        tokens_saved = ?,
                        cost_saved_usd = ?,
                        parse_cost_usd = ?,
                        baseline_ocr_cost_usd = ?,
                        tombstoned_at = NULL,
                        tombstone_reason = NULL,
                        updated_at = ?
                    WHERE workspace_id = ? AND doc_id = ?
                    """,
                    (
                        parse_tier,
                        max(1, page_count),
                        total_chunks,
                        dedup_skipped,
                        tokens_saved,
                        cost_saved_usd,
                        parse_cost_usd,
                        baseline_ocr_cost_usd,
                        now_iso,
                        workspace_id,
                        doc_id,
                    ),
                )
                conn.execute(
                    """
                    UPDATE ingestq_jobs
                    SET status = 'active',
                        current_stage = 'active',
                        worker_id = NULL,
                        lease_expires_at = NULL,
                        error_code = NULL,
                        error_message = NULL,
                        remediation_hint = NULL,
                        metrics_json = ?,
                        completed_at = ?,
                        updated_at = ?
                    WHERE workspace_id = ? AND id = ?
                    """,
                    (json.dumps(metrics_json), now_iso, now_iso, workspace_id, job_id),
                )
                conn.execute("COMMIT")
                return stale_count
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    async def record_job_failure(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        next_status: str,
        stage: str,
        error_code: str,
        error_message: str,
        remediation_hint: str,
        backoff_seconds: float = 0.0,
        metrics_json: dict[str, Any] | None = None,
    ) -> None:
        now = _utc_now()
        now_iso = _iso(now) or ""
        next_run_iso = _iso(now + timedelta(seconds=max(0.0, backoff_seconds))) or now_iso
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                if next_status == "queued":
                    conn.execute(
                        """
                        UPDATE ingestq_jobs
                        SET status = ?, current_stage = ?, worker_id = NULL, lease_expires_at = NULL,
                            next_run_at = ?, error_code = ?, error_message = ?, remediation_hint = ?,
                            metrics_json = COALESCE(?, metrics_json), updated_at = ?
                        WHERE workspace_id = ? AND id = ?
                        """,
                        (
                            next_status,
                            stage,
                            next_run_iso,
                            error_code,
                            error_message,
                            remediation_hint,
                            json.dumps(metrics_json) if metrics_json is not None else None,
                            now_iso,
                            workspace_id,
                            job_id,
                        ),
                    )
                else:
                    conn.execute(
                        """
                        UPDATE ingestq_jobs
                        SET status = ?, current_stage = ?, worker_id = NULL, lease_expires_at = NULL,
                            error_code = ?, error_message = ?, remediation_hint = ?,
                            metrics_json = COALESCE(?, metrics_json), updated_at = ?
                        WHERE workspace_id = ? AND id = ?
                        """,
                        (
                            next_status,
                            stage,
                            error_code,
                            error_message,
                            remediation_hint,
                            json.dumps(metrics_json) if metrics_json is not None else None,
                            now_iso,
                            workspace_id,
                            job_id,
                        ),
                    )
                conn.execute(
                    """
                    UPDATE ingestq_documents
                    SET status = ?, updated_at = ?
                    WHERE workspace_id = ? AND doc_id = ? AND status <> 'tombstoned'
                    """,
                    (next_status, now_iso, workspace_id, doc_id),
                )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    async def replay_dlq_job(
        self,
        workspace_id: str,
        job_id: str,
        override_config: dict[str, Any] | None = None,
        clear_fault: bool = False,
    ) -> dict[str, Any] | None:
        now_iso = _iso(_utc_now()) or ""
        patch = {k: v for k, v in (override_config or {}).items() if v is not None}
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT * FROM ingestq_jobs WHERE workspace_id = ? AND id = ? AND status = 'dead_letter'",
                    (workspace_id, job_id),
                ).fetchone()
                if not row:
                    conn.execute("COMMIT")
                    return None

                existing_override = json.loads(row["override_config"] or "{}")
                merged_override = {**existing_override, **patch}
                new_max_attempts = int(patch.get("max_attempts") or row["max_attempts"])
                new_fault = None if clear_fault else row["fault_mode"]

                conn.execute(
                    """
                    UPDATE ingestq_jobs
                    SET status = 'queued', current_stage = 'queued', attempt_count = 0,
                        max_attempts = ?, worker_id = NULL, lease_expires_at = NULL,
                        next_run_at = ?, error_code = NULL, error_message = NULL,
                        remediation_hint = NULL, fault_mode = ?, override_config = ?, updated_at = ?
                    WHERE workspace_id = ? AND id = ?
                    """,
                    (
                        new_max_attempts,
                        now_iso,
                        new_fault,
                        json.dumps(merged_override),
                        now_iso,
                        workspace_id,
                        job_id,
                    ),
                )
                conn.execute(
                    """
                    UPDATE ingestq_documents
                    SET status = 'queued', updated_at = ?
                    WHERE workspace_id = ? AND doc_id = ? AND status <> 'tombstoned'
                    """,
                    (now_iso, workspace_id, row["doc_id"]),
                )
                conn.execute(
                    """
                    INSERT INTO ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json, created_at)
                    VALUES (?, ?, ?, 'replayed', 'info', 'Replayed job from dead-letter queue with patched overrides', 0, ?, ?)
                    """,
                    (job_id, workspace_id, row["doc_id"], json.dumps(patch), now_iso),
                )
                updated = conn.execute("SELECT * FROM ingestq_jobs WHERE id = ?", (job_id,)).fetchone()
                conn.execute("COMMIT")
                return _sanitize_job(dict(updated))
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    async def set_fault_mode(
        self,
        workspace_id: str,
        job_id: str,
        fault_mode: str,
    ) -> dict[str, Any] | None:
        now = _utc_now()
        now_iso = _iso(now) or ""
        expired_iso = _iso(now - timedelta(seconds=10)) or ""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT * FROM ingestq_jobs WHERE workspace_id = ? AND id = ?",
                    (workspace_id, job_id),
                ).fetchone()
                if not row:
                    conn.execute("COMMIT")
                    return None

                if fault_mode == "lease_expiry":
                    conn.execute(
                        """
                        UPDATE ingestq_jobs
                        SET status = 'processing', current_stage = 'tiered_parse',
                            worker_id = 'stalled-worker-sim', lease_expires_at = ?,
                            fault_mode = NULL, updated_at = ?
                        WHERE workspace_id = ? AND id = ?
                        """,
                        (expired_iso, now_iso, workspace_id, job_id),
                    )
                elif fault_mode == "clear":
                    conn.execute(
                        "UPDATE ingestq_jobs SET fault_mode = NULL, updated_at = ? WHERE workspace_id = ? AND id = ?",
                        (now_iso, workspace_id, job_id),
                    )
                else:
                    conn.execute(
                        "UPDATE ingestq_jobs SET fault_mode = ?, next_run_at = ?, updated_at = ? WHERE workspace_id = ? AND id = ?",
                        (fault_mode, now_iso, now_iso, workspace_id, job_id),
                    )

                conn.execute(
                    """
                    INSERT INTO ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json, created_at)
                    VALUES (?, ?, ?, 'fault_control', ?, ?, 0, ?, ?)
                    """,
                    (
                        job_id,
                        workspace_id,
                        row["doc_id"],
                        "info" if fault_mode == "clear" else "warn",
                        f"Sandbox fault mode set to {fault_mode}",
                        json.dumps({"fault_mode": fault_mode}),
                        now_iso,
                    ),
                )
                updated = conn.execute("SELECT * FROM ingestq_jobs WHERE id = ?", (job_id,)).fetchone()
                conn.execute("COMMIT")
                return _sanitize_job(dict(updated))
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    async def append_event(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        stage: str,
        level: str,
        message: str,
        duration_ms: int = 0,
        metadata_json: dict[str, Any] | None = None,
    ) -> None:
        now_iso = _iso(_utc_now()) or ""
        safe_level = level if level in {"info", "warn", "error"} else "info"
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(
                    """
                    INSERT INTO ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        job_id,
                        workspace_id,
                        doc_id,
                        stage,
                        safe_level,
                        message,
                        max(0, int(duration_ms)),
                        json.dumps(metadata_json or {}),
                        now_iso,
                    ),
                )
            finally:
                conn.close()

    async def list_jobs(
        self,
        workspace_id: str,
        status: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        safe_limit = max(1, min(200, limit))
        with self._lock:
            conn = self._connect()
            try:
                if status:
                    rows = conn.execute(
                        "SELECT * FROM ingestq_jobs WHERE workspace_id = ? AND status = ? ORDER BY created_at DESC LIMIT ?",
                        (workspace_id, status, safe_limit),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        "SELECT * FROM ingestq_jobs WHERE workspace_id = ? ORDER BY created_at DESC LIMIT ?",
                        (workspace_id, safe_limit),
                    ).fetchall()
                return [_sanitize_job(dict(r)) for r in rows]
            finally:
                conn.close()

    async def get_job_detail(
        self,
        workspace_id: str,
        job_id: str,
    ) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT * FROM ingestq_jobs WHERE workspace_id = ? AND id = ?",
                    (workspace_id, job_id),
                ).fetchone()
                if not row:
                    return None, []
                ev_rows = conn.execute(
                    "SELECT * FROM ingestq_events WHERE workspace_id = ? AND job_id = ? ORDER BY id ASC",
                    (workspace_id, job_id),
                ).fetchall()
                events = []
                for ev in ev_rows:
                    d = dict(ev)
                    d["metadata_json"] = json.loads(d.get("metadata_json") or "{}")
                    events.append(d)
                return _sanitize_job(dict(row)), events
            finally:
                conn.close()

    async def list_documents(self, workspace_id: str) -> list[dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT * FROM ingestq_documents WHERE workspace_id = ? ORDER BY updated_at DESC",
                    (workspace_id,),
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    async def list_chunks(
        self,
        workspace_id: str,
        doc_id: str | None = None,
    ) -> list[dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                if doc_id:
                    rows = conn.execute(
                        """
                        SELECT id, doc_id, chunk_index, section_path, content, chunk_hash,
                               token_count, parse_tier, is_active, dedup_reused, tombstoned_at, created_at
                        FROM ingestq_chunks
                        WHERE workspace_id = ? AND doc_id = ?
                        ORDER BY doc_id ASC, chunk_index ASC
                        """,
                        (workspace_id, doc_id),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT id, doc_id, chunk_index, section_path, content, chunk_hash,
                               token_count, parse_tier, is_active, dedup_reused, tombstoned_at, created_at
                        FROM ingestq_chunks
                        WHERE workspace_id = ?
                        ORDER BY doc_id ASC, chunk_index ASC
                        """,
                        (workspace_id,),
                    ).fetchall()
                out = []
                for r in rows:
                    d = dict(r)
                    d["is_active"] = bool(d["is_active"])
                    d["dedup_reused"] = bool(d["dedup_reused"])
                    out.append(d)
                return out
            finally:
                conn.close()

    async def tombstone_document(
        self,
        workspace_id: str,
        doc_id: str,
        reason: str = "user_requested",
    ) -> dict[str, Any] | None:
        now_iso = _iso(_utc_now()) or ""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                doc = conn.execute(
                    "SELECT * FROM ingestq_documents WHERE workspace_id = ? AND doc_id = ?",
                    (workspace_id, doc_id),
                ).fetchone()
                if not doc:
                    conn.execute("COMMIT")
                    return None

                cur = conn.execute(
                    """
                    UPDATE ingestq_chunks
                    SET is_active = 0, tombstoned_at = ?, updated_at = ?
                    WHERE workspace_id = ? AND doc_id = ? AND is_active = 1
                    """,
                    (now_iso, now_iso, workspace_id, doc_id),
                )
                revoked = cur.rowcount

                conn.execute(
                    """
                    UPDATE ingestq_documents
                    SET status = 'tombstoned', tombstoned_at = ?, tombstone_reason = ?, updated_at = ?
                    WHERE workspace_id = ? AND doc_id = ?
                    """,
                    (now_iso, reason, now_iso, workspace_id, doc_id),
                )
                conn.execute(
                    """
                    UPDATE ingestq_jobs
                    SET status = 'tombstoned', current_stage = 'tombstoned', worker_id = NULL,
                        lease_expires_at = NULL, updated_at = ?
                    WHERE workspace_id = ? AND doc_id = ?
                      AND status IN ('queued', 'processing', 'dead_letter', 'active')
                    """,
                    (now_iso, workspace_id, doc_id),
                )
                t_cur = conn.execute(
                    """
                    INSERT INTO ingestq_tombstones (workspace_id, doc_id, filename, reason, chunks_revoked, previous_file_hash, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (workspace_id, doc_id, doc["filename"], reason, revoked, doc["file_hash"], now_iso),
                )
                tombstone_id = t_cur.lastrowid
                latest_job = conn.execute(
                    "SELECT id FROM ingestq_jobs WHERE workspace_id = ? AND doc_id = ? ORDER BY created_at DESC LIMIT 1",
                    (workspace_id, doc_id),
                ).fetchone()
                if latest_job:
                    conn.execute(
                        """
                        INSERT INTO ingestq_events (job_id, workspace_id, doc_id, stage, level, message, duration_ms, metadata_json, created_at)
                        VALUES (?, ?, ?, 'tombstoned', 'warn', ?, 0, ?, ?)
                        """,
                        (
                            latest_job["id"],
                            workspace_id,
                            doc_id,
                            f"Atomically tombstoned {revoked} chunks (reason: {reason})",
                            json.dumps({"chunks_revoked": revoked, "tombstone_id": tombstone_id}),
                            now_iso,
                        ),
                    )
                conn.execute("COMMIT")
                return {
                    "tombstone_id": tombstone_id,
                    "doc_id": doc_id,
                    "filename": doc["filename"],
                    "chunks_revoked": revoked,
                    "reason": reason,
                }
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    async def list_tombstones(self, workspace_id: str) -> list[dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT * FROM ingestq_tombstones WHERE workspace_id = ? ORDER BY created_at DESC LIMIT 200",
                    (workspace_id,),
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    async def search_chunks(
        self,
        workspace_id: str,
        query_text: str,
        query_embedding: list[float],
        limit: int = 10,
        include_tombstoned: bool = False,
    ) -> list[dict[str, Any]]:
        q_tokens = set(tokenize(query_text))
        with self._lock:
            conn = self._connect()
            try:
                where_active = "" if include_tombstoned else "AND c.is_active = 1"
                rows = conn.execute(
                    f"""
                    SELECT c.id, c.doc_id, COALESCE(d.filename, c.doc_id) AS filename,
                           c.chunk_index, c.section_path, c.content, c.chunk_hash,
                           c.token_count, c.parse_tier, c.is_active, c.dedup_reused,
                           c.tombstoned_at, c.embedding
                    FROM ingestq_chunks c
                    LEFT JOIN ingestq_documents d
                      ON d.workspace_id = c.workspace_id AND d.doc_id = c.doc_id
                    WHERE c.workspace_id = ? {where_active}
                    """,
                    (workspace_id,),
                ).fetchall()
            finally:
                conn.close()

        scored: list[dict[str, Any]] = []
        for r in rows:
            emb = parse_pgvector(r["embedding"])
            vec_score = cosine_similarity(query_embedding, emb)
            doc_tokens = set(tokenize(f"{r['section_path']} {r['content']}"))
            lex_score = (
                len(q_tokens & doc_tokens) / max(1, len(q_tokens)) if q_tokens else 0.0
            )
            combined = 0.68 * vec_score + 0.32 * lex_score
            scored.append(
                {
                    "id": r["id"],
                    "doc_id": r["doc_id"],
                    "filename": r["filename"],
                    "chunk_index": int(r["chunk_index"]),
                    "section_path": r["section_path"],
                    "content": r["content"],
                    "chunk_hash": r["chunk_hash"],
                    "token_count": int(r["token_count"]),
                    "parse_tier": r["parse_tier"],
                    "is_active": bool(r["is_active"]),
                    "dedup_reused": bool(r["dedup_reused"]),
                    "tombstoned_at": r["tombstoned_at"],
                    "vector_score": round(vec_score, 4),
                    "lexical_score": round(lex_score, 4),
                    "combined_score": round(combined, 4),
                }
            )
        scored.sort(key=lambda x: (-x["combined_score"], x["doc_id"], x["chunk_index"]))
        return scored[: max(1, min(50, limit))]

    async def consume_rate_limit(
        self,
        bucket_key: str,
        limit: int,
        window_seconds: int,
    ) -> tuple[bool, int]:
        now = time.time()
        next_reset = now + max(1, window_seconds)
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT request_count, window_reset_at FROM ingestq_rate_limits WHERE bucket_key = ?",
                    (bucket_key,),
                ).fetchone()
                if not row or float(row["window_reset_at"]) <= now:
                    count = 1
                    reset_at = next_reset
                else:
                    count = int(row["request_count"]) + 1
                    reset_at = float(row["window_reset_at"])
                conn.execute(
                    """
                    INSERT INTO ingestq_rate_limits (bucket_key, request_count, window_reset_at, updated_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(bucket_key) DO UPDATE SET
                      request_count = excluded.request_count,
                      window_reset_at = excluded.window_reset_at,
                      updated_at = excluded.updated_at
                    """,
                    (bucket_key, count, reset_at, now),
                )
                conn.execute("COMMIT")
                return count <= limit, count
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()


class SupabaseStorage:
    """PostgreSQL/Supabase PostgREST RPC backend with pgvector HNSW and SKIP LOCKED leases."""

    backend_name = "supabase_pgvector"
    search_engine = "pgvector_hnsw_tsvector"

    def __init__(self, url: str, api_key: str) -> None:
        self._base_url = url.rstrip("/")
        self._headers = {
            "apikey": api_key,
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        }
        self._clients: dict[int, httpx.AsyncClient] = {}

    def _get_client(self) -> httpx.AsyncClient:
        loop_id = id(asyncio.get_running_loop())
        client = self._clients.get(loop_id)
        if client is None or client.is_closed:
            client = httpx.AsyncClient(
                timeout=20.0,
                limits=httpx.Limits(max_keepalive_connections=10, max_connections=20),
                trust_env=False,
            )
            self._clients[loop_id] = client
        return client

    async def _rpc(self, name: str, payload: dict[str, Any]) -> Any:
        endpoint = f"{self._base_url}/rest/v1/rpc/{name}"
        client = self._get_client()
        resp = await client.post(endpoint, headers=self._headers, json=payload)
        if resp.status_code >= 400:
            detail = resp.text[:400]
            raise RuntimeError(f"Supabase RPC {name} failed ({resp.status_code}): {detail}")
        if not resp.text.strip():
            return None
        return resp.json()

    async def enqueue_job(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        filename: str,
        mime_type: str,
        file_hash: str,
        version: int,
        raw_content_b64: str,
        size_bytes: int,
        priority: int,
        max_attempts: int,
        idempotency_key: str,
        fault_mode: str | None = None,
        webhook_url: str | None = None,
        override_config: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], bool]:
        data = await self._rpc(
            "ingestq_enqueue_job",
            {
                "p_workspace_id": workspace_id,
                "p_job_id": job_id,
                "p_doc_id": doc_id,
                "p_filename": filename,
                "p_mime_type": mime_type,
                "p_file_hash": file_hash,
                "p_version": version,
                "p_raw_content_b64": raw_content_b64,
                "p_size_bytes": size_bytes,
                "p_priority": priority,
                "p_max_attempts": max_attempts,
                "p_idempotency_key": idempotency_key,
                "p_fault_mode": fault_mode,
                "p_webhook_url": webhook_url,
                "p_override_config": override_config or {},
            },
        )
        row = data[0] if isinstance(data, list) and data else data
        return _sanitize_job(row["job"]), bool(row["deduplicated_request"])

    async def claim_next_job(
        self,
        workspace_id: str,
        worker_id: str,
        lease_seconds: int,
        target_job_id: str | None = None,
    ) -> tuple[dict[str, Any] | None, bool]:
        data = await self._rpc(
            "ingestq_claim_next_job",
            {
                "p_workspace_id": workspace_id,
                "p_worker_id": worker_id,
                "p_lease_seconds": lease_seconds,
                "p_target_job_id": target_job_id,
            },
        )
        if not data:
            return None, False
        row = data[0] if isinstance(data, list) else data
        job = dict(row["job"])
        return job, bool(row.get("reclaimed_lease", False))

    async def get_active_hashes(
        self,
        workspace_id: str,
        hashes: list[str],
    ) -> dict[str, dict[str, Any]]:
        if not hashes:
            return {}
        data = await self._rpc(
            "ingestq_get_active_hashes",
            {"p_workspace_id": workspace_id, "p_hashes": hashes},
        )
        out: dict[str, dict[str, Any]] = {}
        for row in data or []:
            out[row["chunk_hash"]] = {
                "embedding": parse_pgvector(row["embedding_text"]),
                "doc_id": row["doc_id"],
                "token_count": int(row["token_count"]),
            }
        return out

    async def count_active_chunks(
        self,
        workspace_id: str,
        exclude_doc_id: str | None = None,
    ) -> int:
        data = await self._rpc(
            "ingestq_count_active_chunks",
            {"p_workspace_id": workspace_id, "p_exclude_doc_id": exclude_doc_id},
        )
        return int(data or 0)

    async def commit_job_success(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        parse_tier: str,
        page_count: int,
        total_chunks: int,
        dedup_skipped: int,
        tokens_saved: int,
        cost_saved_usd: float,
        parse_cost_usd: float,
        baseline_ocr_cost_usd: float,
        metrics_json: dict[str, Any],
        chunks: list[dict[str, Any]],
    ) -> int:
        formatted_chunks = []
        for c in chunks:
            emb = c["embedding"]
            formatted_chunks.append(
                {
                    **c,
                    "embedding": emb if isinstance(emb, str) else format_pgvector(emb),
                }
            )
        data = await self._rpc(
            "ingestq_commit_job_success",
            {
                "p_workspace_id": workspace_id,
                "p_job_id": job_id,
                "p_doc_id": doc_id,
                "p_parse_tier": parse_tier,
                "p_page_count": page_count,
                "p_total_chunks": total_chunks,
                "p_dedup_skipped": dedup_skipped,
                "p_tokens_saved": tokens_saved,
                "p_cost_saved_usd": cost_saved_usd,
                "p_parse_cost_usd": parse_cost_usd,
                "p_baseline_ocr_cost_usd": baseline_ocr_cost_usd,
                "p_metrics_json": metrics_json,
                "p_chunks": formatted_chunks,
            },
        )
        return int(data or 0)

    async def record_job_failure(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        next_status: str,
        stage: str,
        error_code: str,
        error_message: str,
        remediation_hint: str,
        backoff_seconds: float = 0.0,
        metrics_json: dict[str, Any] | None = None,
    ) -> None:
        await self._rpc(
            "ingestq_record_job_failure",
            {
                "p_workspace_id": workspace_id,
                "p_job_id": job_id,
                "p_doc_id": doc_id,
                "p_next_status": next_status,
                "p_stage": stage,
                "p_error_code": error_code,
                "p_error_message": error_message,
                "p_remediation_hint": remediation_hint,
                "p_backoff_seconds": round(float(backoff_seconds), 3),
                "p_metrics_json": metrics_json or {},
            },
        )

    async def replay_dlq_job(
        self,
        workspace_id: str,
        job_id: str,
        override_config: dict[str, Any] | None = None,
        clear_fault: bool = False,
    ) -> dict[str, Any] | None:
        patch = {k: v for k, v in (override_config or {}).items() if v is not None}
        data = await self._rpc(
            "ingestq_replay_dlq_job",
            {
                "p_workspace_id": workspace_id,
                "p_job_id": job_id,
                "p_override_config": patch,
                "p_clear_fault": clear_fault,
            },
        )
        if not data:
            return None
        return _sanitize_job(data)

    async def set_fault_mode(
        self,
        workspace_id: str,
        job_id: str,
        fault_mode: str,
    ) -> dict[str, Any] | None:
        data = await self._rpc(
            "ingestq_set_fault_mode",
            {
                "p_workspace_id": workspace_id,
                "p_job_id": job_id,
                "p_fault_mode": fault_mode,
            },
        )
        if not data:
            return None
        return _sanitize_job(data)

    async def append_event(
        self,
        workspace_id: str,
        job_id: str,
        doc_id: str,
        stage: str,
        level: str,
        message: str,
        duration_ms: int = 0,
        metadata_json: dict[str, Any] | None = None,
    ) -> None:
        await self._rpc(
            "ingestq_append_event",
            {
                "p_workspace_id": workspace_id,
                "p_job_id": job_id,
                "p_doc_id": doc_id,
                "p_stage": stage,
                "p_level": level,
                "p_message": message,
                "p_duration_ms": max(0, int(duration_ms)),
                "p_metadata_json": metadata_json or {},
            },
        )

    async def list_jobs(
        self,
        workspace_id: str,
        status: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        data = await self._rpc(
            "ingestq_list_jobs",
            {"p_workspace_id": workspace_id, "p_status": status, "p_limit": limit},
        )
        return [_sanitize_job(r) for r in (data or [])]

    async def get_job_detail(
        self,
        workspace_id: str,
        job_id: str,
    ) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
        data = await self._rpc(
            "ingestq_get_job_detail",
            {"p_workspace_id": workspace_id, "p_job_id": job_id},
        )
        if not data:
            return None, []
        row = data[0] if isinstance(data, list) else data
        return _sanitize_job(row["job"]), list(row.get("events") or [])

    async def list_documents(self, workspace_id: str) -> list[dict[str, Any]]:
        data = await self._rpc("ingestq_list_documents", {"p_workspace_id": workspace_id})
        return list(data or [])

    async def list_chunks(
        self,
        workspace_id: str,
        doc_id: str | None = None,
    ) -> list[dict[str, Any]]:
        data = await self._rpc(
            "ingestq_list_chunks",
            {"p_workspace_id": workspace_id, "p_doc_id": doc_id},
        )
        return list(data or [])

    async def tombstone_document(
        self,
        workspace_id: str,
        doc_id: str,
        reason: str = "user_requested",
    ) -> dict[str, Any] | None:
        data = await self._rpc(
            "ingestq_tombstone_document",
            {"p_workspace_id": workspace_id, "p_doc_id": doc_id, "p_reason": reason},
        )
        return data if data else None

    async def list_tombstones(self, workspace_id: str) -> list[dict[str, Any]]:
        data = await self._rpc("ingestq_list_tombstones", {"p_workspace_id": workspace_id})
        return list(data or [])

    async def search_chunks(
        self,
        workspace_id: str,
        query_text: str,
        query_embedding: list[float],
        limit: int = 10,
        include_tombstoned: bool = False,
    ) -> list[dict[str, Any]]:
        data = await self._rpc(
            "ingestq_search_chunks",
            {
                "p_workspace_id": workspace_id,
                "p_query_text": query_text,
                "p_query_embedding": format_pgvector(query_embedding),
                "p_limit": limit,
                "p_include_tombstoned": include_tombstoned,
            },
        )
        rows = []
        for r in data or []:
            row = dict(r)
            row["vector_score"] = round(float(row.get("vector_score") or 0.0), 4)
            row["lexical_score"] = round(float(row.get("lexical_score") or 0.0), 4)
            row["combined_score"] = round(float(row.get("combined_score") or 0.0), 4)
            rows.append(row)
        return rows

    async def consume_rate_limit(
        self,
        bucket_key: str,
        limit: int,
        window_seconds: int,
    ) -> tuple[bool, int]:
        data = await self._rpc(
            "ingestq_consume_rate_limit",
            {
                "p_bucket_key": bucket_key,
                "p_limit": limit,
                "p_window_seconds": window_seconds,
            },
        )
        row = data[0] if isinstance(data, list) and data else data
        return bool(row["allowed"]), int(row["current_count"])


def create_storage(settings: Settings) -> StorageBackend:
    if settings.storage_mode == "supabase" and settings.supabase_url and settings.supabase_key:
        return SupabaseStorage(settings.supabase_url, settings.supabase_key)
    return SqliteStorage(settings.sqlite_path)
