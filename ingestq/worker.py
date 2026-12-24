"""Durable multi-stage ingestion worker executor and standalone CLI runner."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import random
import time
from typing import Any

from ingestq.chunker import chunk_document
from ingestq.config import (
    EMBED_COST_PER_1K_TOKENS,
    MAX_WORKSPACE_CHUNKS,
    PERMANENT_ERROR_CODES,
    Settings,
    load_settings,
)
from ingestq.embeddings import embed_text
from ingestq.parser import ParseFailure, parse_document
from ingestq.storage import StorageBackend, create_storage
from ingestq.webhook import dispatch_completion_webhook


def compute_backoff_seconds(attempt: int, base_delay: float, max_delay: float) -> float:
    """Exponential backoff with full jitter."""
    cap = min(max_delay, base_delay * (2 ** max(0, attempt - 1)))
    return round(random.uniform(0.0, cap), 2)


async def _fail_job(
    storage: StorageBackend,
    settings: Settings,
    workspace_id: str,
    job: dict[str, Any],
    stage: str,
    error_code: str,
    error_message: str,
    remediation_hint: str,
) -> dict[str, Any]:
    attempt = int(job.get("attempt_count") or 1)
    max_attempts = int(job.get("max_attempts") or settings.max_attempts)
    is_permanent = error_code in PERMANENT_ERROR_CODES

    if is_permanent or attempt >= max_attempts:
        await storage.record_job_failure(
            workspace_id=workspace_id,
            job_id=job["id"],
            doc_id=job["doc_id"],
            next_status="dead_letter",
            stage="dead_letter",
            error_code=error_code,
            error_message=error_message,
            remediation_hint=remediation_hint,
            backoff_seconds=0.0,
            metrics_json={
                "failed_stage": stage,
                "permanent": is_permanent,
                "attempts_used": attempt,
            },
        )
        await storage.append_event(
            workspace_id=workspace_id,
            job_id=job["id"],
            doc_id=job["doc_id"],
            stage="dead_letter",
            level="error",
            message=(
                f"Moved to DLQ ({error_code}): {error_message}"
                if is_permanent
                else f"Exhausted {attempt}/{max_attempts} attempts ({error_code}); moved to DLQ"
            ),
            metadata_json={"error_code": error_code, "remediation_hint": remediation_hint},
        )
        return {
            "job_id": job["id"],
            "doc_id": job["doc_id"],
            "outcome": "dead_letter",
            "error_code": error_code,
            "attempt_count": attempt,
        }

    backoff = compute_backoff_seconds(
        attempt, settings.base_backoff_seconds, settings.max_backoff_seconds
    )
    await storage.record_job_failure(
        workspace_id=workspace_id,
        job_id=job["id"],
        doc_id=job["doc_id"],
        next_status="queued",
        stage="retry_backoff",
        error_code=error_code,
        error_message=error_message,
        remediation_hint=remediation_hint,
        backoff_seconds=backoff,
        metrics_json={
            "last_failed_stage": stage,
            "last_backoff_seconds": backoff,
            "attempts_used": attempt,
        },
    )
    await storage.append_event(
        workspace_id=workspace_id,
        job_id=job["id"],
        doc_id=job["doc_id"],
        stage="retry_scheduled",
        level="warn",
        message=f"Transient {error_code} on attempt {attempt}/{max_attempts}; retrying in {backoff:.2f}s (full jitter)",
        metadata_json={"backoff_seconds": backoff, "error_code": error_code},
    )
    return {
        "job_id": job["id"],
        "doc_id": job["doc_id"],
        "outcome": "retry_scheduled",
        "error_code": error_code,
        "backoff_seconds": backoff,
        "attempt_count": attempt,
    }


async def process_one_job(
    storage: StorageBackend,
    settings: Settings,
    workspace_id: str,
    worker_id: str = "worker-api-1",
    target_job_id: str | None = None,
    lease_seconds: int | None = None,
) -> dict[str, Any] | None:
    """Atomically claim and execute one eligible ingestion job."""
    job, reclaimed = await storage.claim_next_job(
        workspace_id=workspace_id,
        worker_id=worker_id,
        lease_seconds=lease_seconds or settings.lease_seconds,
        target_job_id=target_job_id,
    )
    if not job:
        return None

    t0 = time.perf_counter()
    overrides = job.get("override_config") or {}
    fault_mode = job.get("fault_mode")

    # Sandbox transient fault simulation (rate_limit_429 / upstream_timeout)
    if fault_mode in {"rate_limit_429", "upstream_timeout"} and not overrides.get("simulate_recovery"):
        code = str(fault_mode)
        msg = (
            "Upstream embedding API returned HTTP 429 Too Many Requests."
            if code == "rate_limit_429"
            else "Upstream parsing endpoint timed out after 8000 ms."
        )
        hint = "Replay from DLQ with simulate_recovery=true after provider rate limits clear."
        return await _fail_job(storage, settings, workspace_id, job, "embed_upsert", code, msg, hint)

    # Stage 1: Tiered parsing
    t_parse = time.perf_counter()
    try:
        parsed = await parse_document(
            filename=job["filename"],
            mime_type=job["mime_type"],
            raw_content_b64=job["raw_content_b64"],
            override_config=overrides,
            gemini_api_key=settings.gemini_api_key,
            gemini_model=settings.gemini_model,
        )
    except ParseFailure as exc:
        return await _fail_job(
            storage,
            settings,
            workspace_id,
            job,
            "tiered_parse",
            exc.code,
            exc.message,
            exc.remediation_hint,
        )
    parse_ms = int((time.perf_counter() - t_parse) * 1000)
    await storage.append_event(
        workspace_id=workspace_id,
        job_id=job["id"],
        doc_id=job["doc_id"],
        stage="tiered_parse",
        level="info",
        message=f"Routed to {parsed.parse_tier} ({parsed.page_count}p, ${parsed.parse_cost_usd:.4f} vs ${parsed.baseline_ocr_cost_usd:.4f} OCR baseline)",
        duration_ms=parse_ms,
        metadata_json={
            "parse_tier": parsed.parse_tier,
            "tier_reason": parsed.tier_reason,
            "chars_per_page": parsed.chars_per_page,
            "table_lines": parsed.table_lines,
            "numeric_ratio": parsed.numeric_ratio,
            "vlm_mode": parsed.vlm_mode,
            "warnings": parsed.warnings,
        },
    )

    # Stage 2: Structure-safe chunking
    t_chunk = time.perf_counter()
    drafts = chunk_document(parsed.text, parse_tier=parsed.parse_tier)
    if not drafts:
        return await _fail_job(
            storage,
            settings,
            workspace_id,
            job,
            "chunk_struct",
            "empty_document",
            "Chunker produced zero non-empty chunks.",
            "Upload a document with readable text content.",
        )

    existing_count = await storage.count_active_chunks(workspace_id, exclude_doc_id=job["doc_id"])
    if existing_count + len(drafts) > MAX_WORKSPACE_CHUNKS:
        return await _fail_job(
            storage,
            settings,
            workspace_id,
            job,
            "chunk_struct",
            "workspace_quota_exceeded",
            f"Workspace active chunk cap ({MAX_WORKSPACE_CHUNKS}) would be exceeded ({existing_count + len(drafts)}).",
            "Delete or tombstone older documents before ingesting more content.",
        )

    chunk_ms = int((time.perf_counter() - t_chunk) * 1000)
    await storage.append_event(
        workspace_id=workspace_id,
        job_id=job["id"],
        doc_id=job["doc_id"],
        stage="chunk_struct",
        level="info",
        message=f"Produced {len(drafts)} heading/table-safe chunks",
        duration_ms=chunk_ms,
        metadata_json={"chunk_count": len(drafts)},
    )

    # Stage 3: SHA-256 chunk deduplication (cross-version + intra-document)
    t_dedup = time.perf_counter()
    all_hashes = [d.chunk_hash for d in drafts]
    existing_map = await storage.get_active_hashes(workspace_id, list(set(all_hashes)))
    seen_local: dict[str, list[float]] = {}
    prepared_chunks: list[dict[str, Any]] = []
    dedup_skipped = 0
    tokens_saved = 0
    embedded_count = 0

    for d in drafts:
        reused = False
        if d.chunk_hash in existing_map:
            vec = existing_map[d.chunk_hash]["embedding"]
            reused = True
            dedup_skipped += 1
            tokens_saved += d.token_count
        elif d.chunk_hash in seen_local:
            vec = seen_local[d.chunk_hash]
            reused = True
            dedup_skipped += 1
            tokens_saved += d.token_count
        else:
            vec = embed_text(f"{d.section_path}\n{d.content}")
            seen_local[d.chunk_hash] = vec
            embedded_count += 1

        chunk_id = hashlib.sha256(
            f"{workspace_id}:{job['doc_id']}:{d.chunk_index}:{d.chunk_hash[:12]}".encode()
        ).hexdigest()[:20]
        prepared_chunks.append(
            {
                "id": f"chk_{chunk_id}",
                "chunk_index": d.chunk_index,
                "section_path": d.section_path,
                "content": d.content,
                "chunk_hash": d.chunk_hash,
                "token_count": d.token_count,
                "parse_tier": d.parse_tier,
                "dedup_reused": reused,
                "embedding": vec,
            }
        )

    cost_saved = round((tokens_saved / 1000.0) * EMBED_COST_PER_1K_TOKENS, 6)
    dedup_ms = int((time.perf_counter() - t_dedup) * 1000)
    await storage.append_event(
        workspace_id=workspace_id,
        job_id=job["id"],
        doc_id=job["doc_id"],
        stage="sha256_dedup",
        level="info",
        message=f"Reused {dedup_skipped}/{len(drafts)} chunks via SHA-256 ({tokens_saved} tokens saved, ${cost_saved:.5f})",
        duration_ms=dedup_ms,
        metadata_json={
            "dedup_skipped": dedup_skipped,
            "new_embeddings": embedded_count,
            "tokens_saved": tokens_saved,
            "cost_saved_usd": cost_saved,
        },
    )

    # Stage 4: Atomic upsert + stale trailing chunk tombstone
    total_ms = int((time.perf_counter() - t0) * 1000)
    metrics = {
        "parse_tier": parsed.parse_tier,
        "page_count": parsed.page_count,
        "chunk_count": len(prepared_chunks),
        "dedup_skipped": dedup_skipped,
        "embedded_new": embedded_count,
        "tokens_saved": tokens_saved,
        "cost_saved_usd": cost_saved,
        "parse_cost_usd": parsed.parse_cost_usd,
        "baseline_ocr_cost_usd": parsed.baseline_ocr_cost_usd,
        "vlm_mode": parsed.vlm_mode,
        "reclaimed_lease": reclaimed,
        "total_duration_ms": total_ms,
    }
    stale_tombstoned = await storage.commit_job_success(
        workspace_id=workspace_id,
        job_id=job["id"],
        doc_id=job["doc_id"],
        parse_tier=parsed.parse_tier,
        page_count=parsed.page_count,
        total_chunks=len(prepared_chunks),
        dedup_skipped=dedup_skipped,
        tokens_saved=tokens_saved,
        cost_saved_usd=cost_saved,
        parse_cost_usd=parsed.parse_cost_usd,
        baseline_ocr_cost_usd=parsed.baseline_ocr_cost_usd,
        metrics_json=metrics,
        chunks=prepared_chunks,
    )
    if stale_tombstoned == -1:
        await storage.append_event(
            workspace_id=workspace_id,
            job_id=job["id"],
            doc_id=job["doc_id"],
            stage="commit_skipped",
            level="warn",
            message="Commit skipped: document was tombstoned or superseded by a newer version while processing",
            duration_ms=max(0, total_ms - parse_ms - chunk_ms - dedup_ms),
            metadata_json={"version": job.get("version")},
        )
        return {
            "job_id": job["id"],
            "doc_id": job["doc_id"],
            "outcome": "commit_skipped",
            "parse_tier": parsed.parse_tier,
            "chunk_count": 0,
            "dedup_skipped": 0,
            "tokens_saved": 0,
            "reclaimed_lease": reclaimed,
            "stale_tombstoned": 0,
        }

    await storage.append_event(
        workspace_id=workspace_id,
        job_id=job["id"],
        doc_id=job["doc_id"],
        stage="embed_upsert",
        level="info",
        message=(
            f"Upserted {len(prepared_chunks)} chunks ({embedded_count} embedded, "
            f"{stale_tombstoned} stale tombstoned)"
        ),
        duration_ms=max(0, total_ms - parse_ms - chunk_ms - dedup_ms),
        metadata_json={"stale_tombstoned": stale_tombstoned, "reclaimed_lease": reclaimed},
    )

    # Stage 5: Optional anti-SSRF HMAC completion webhook
    if job.get("webhook_url"):
        ok, wh_msg = await dispatch_completion_webhook(
            url=str(job["webhook_url"]),
            payload={
                "event": "ingestq.job.active",
                "job_id": job["id"],
                "doc_id": job["doc_id"],
                "parse_tier": parsed.parse_tier,
                "chunks": len(prepared_chunks),
                "dedup_skipped": dedup_skipped,
            },
            secret=settings.webhook_secret,
        )
        await storage.append_event(
            workspace_id=workspace_id,
            job_id=job["id"],
            doc_id=job["doc_id"],
            stage="webhook_notify",
            level="info" if ok else "warn",
            message=wh_msg,
            metadata_json={"delivered": ok},
        )

    return {
        "job_id": job["id"],
        "doc_id": job["doc_id"],
        "outcome": "active",
        "parse_tier": parsed.parse_tier,
        "chunk_count": len(prepared_chunks),
        "dedup_skipped": dedup_skipped,
        "tokens_saved": tokens_saved,
        "reclaimed_lease": reclaimed,
        "stale_tombstoned": stale_tombstoned,
    }


async def drain_queue(
    storage: StorageBackend,
    settings: Settings,
    workspace_id: str,
    worker_id: str = "worker-pool-1",
    max_jobs: int = 12,
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for _ in range(max_jobs):
        res = await process_one_job(
            storage=storage,
            settings=settings,
            workspace_id=workspace_id,
            worker_id=worker_id,
        )
        if res is None:
            break
        results.append(res)
    return results


async def _run_cli(workspace_id: str, worker_id: str, poll_interval: float, once: bool) -> None:
    settings = load_settings()
    storage = create_storage(settings)
    print(f"[ingestq-worker] started id={worker_id} backend={storage.backend_name} workspace={workspace_id}")
    while True:
        res = await process_one_job(storage, settings, workspace_id, worker_id=worker_id)
        if res:
            print(f"[ingestq-worker] processed {res}")
            if once:
                break
            continue
        if once:
            print("[ingestq-worker] queue idle, exiting (--once)")
            break
        await asyncio.sleep(poll_interval)


def main() -> None:
    parser = argparse.ArgumentParser(description="ingestq standalone durable worker")
    parser.add_argument("--workspace", default="default-workspace", help="Workspace ID to drain")
    parser.add_argument("--worker-id", default="worker-cli-1", help="Worker identifier for leases")
    parser.add_argument("--poll-interval", type=float, default=1.0, help="Idle poll interval seconds")
    parser.add_argument("--once", action="store_true", help="Process at most one job and exit")
    args = parser.parse_args()
    asyncio.run(_run_cli(args.workspace, args.worker_id, max(0.2, args.poll_interval), args.once))


if __name__ == "__main__":
    main()
