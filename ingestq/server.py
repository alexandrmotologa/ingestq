"""FastAPI REST server for ingestq."""

from __future__ import annotations

import base64
import csv
import hashlib
import io
import json
import re
import uuid
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from ingestq import __version__
from ingestq.config import (
    ALLOWED_EXTENSIONS,
    ALLOWED_MIME_TYPES,
    MAX_BATCH_FILES,
    MAX_FILE_BYTES,
    load_settings,
)
from ingestq.embeddings import embed_text
from ingestq.models import (
    WORKSPACE_ID_RE,
    BulkReplayRequest,
    DeleteDocumentRequest,
    DlqReplayRequest,
    FaultControlRequest,
    IngestRequest,
    SearchRequest,
    SeedRequest,
    WorkerDrainRequest,
    WorkerTickRequest,
)
from ingestq.seed import build_seed_batch
from ingestq.storage import StorageBackend, compute_telemetry, create_storage
from ingestq.webhook import validate_webhook_url
from ingestq.worker import drain_queue, process_one_job

_settings = load_settings()
_storage: StorageBackend = create_storage(_settings)


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    yield


app = FastAPI(
    title="ingestq API",
    version=__version__,
    lifespan=_lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=list(_settings.allowed_origins),
    allow_credentials=False,
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "X-Workspace-Id"],
)


def _get_workspace_id(request: Request) -> str:
    raw = request.headers.get("X-Workspace-Id", "").strip()
    if not raw:
        return "default-workspace"
    if not WORKSPACE_ID_RE.match(raw):
        raise HTTPException(
            status_code=400,
            detail="X-Workspace-Id must be 8 to 64 alphanumeric, dash, or underscore characters.",
        )
    return raw


def _client_ip_hash(request: Request) -> str:
    if _settings.trust_proxy:
        forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        ip = forwarded or (request.client.host if request.client else "unknown")
    else:
        ip = request.client.host if request.client else "unknown"
    return hashlib.sha256(f"{_settings.ip_salt}:{ip}".encode()).hexdigest()[:16]


async def _enforce_rate_limit(request: Request, scope: str, limit: int) -> None:
    bucket = f"ingestq:{scope}:{_client_ip_hash(request)}"
    allowed, _count = await _storage.consume_rate_limit(
        bucket_key=bucket,
        limit=limit,
        window_seconds=_settings.rate_limit_window_seconds,
    )
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail=f"Rate limit exceeded for {scope}. Please retry in a few seconds.",
        )


def _derive_doc_id(filename: str) -> str:
    stem = filename.rsplit(".", 1)[0]
    cleaned = re.sub(r"[^a-zA-Z0-9._-]+", "-", stem).strip("-._").lower()
    return (cleaned or "document")[:96]


def _csv_safe(value: Any) -> str:
    text = "" if value is None else str(value)
    if text and text[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + text
    return text


def _validate_extension_and_mime(filename: str, mime_type: str) -> str:
    ext = "." + filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
    if ext not in ALLOWED_EXTENSIONS:
        raise HTTPException(
            status_code=415,
            detail=f"Unsupported file extension '{ext or 'none'}'. Allowed: {', '.join(sorted(ALLOWED_EXTENSIONS))}.",
        )
    clean_mime = mime_type.split(";")[0].strip().lower()
    if clean_mime and clean_mime not in ALLOWED_MIME_TYPES:
        raise HTTPException(
            status_code=415,
            detail=f"Unsupported MIME type '{clean_mime}'.",
        )
    return clean_mime or "text/plain"


@app.get("/api/health")
async def health(request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    jobs = await _storage.list_jobs(workspace_id, limit=200)
    docs = await _storage.list_documents(workspace_id)
    telemetry = compute_telemetry(jobs, docs)
    return {
        "status": "ok",
        "version": __version__,
        "storage_backend": _storage.backend_name,
        "search_engine": _storage.search_engine,
        "vlm_live_enabled": bool(_settings.gemini_api_key),
        "workspace_id": workspace_id,
        "telemetry": telemetry.model_dump(),
    }


@app.post("/api/ingest")
async def ingest_documents(payload: IngestRequest, request: Request) -> JSONResponse:
    workspace_id = _get_workspace_id(request)
    await _enforce_rate_limit(request, "ingest", _settings.rate_limit_ingest)

    if len(payload.files) > MAX_BATCH_FILES:
        raise HTTPException(
            status_code=400,
            detail=f"Batch exceeds maximum of {MAX_BATCH_FILES} files.",
        )

    accepted_jobs: list[dict[str, Any]] = []
    any_new = False

    for file_item in payload.files:
        clean_mime = _validate_extension_and_mime(file_item.filename, file_item.mime_type)

        if file_item.webhook_url:
            ok, reason = validate_webhook_url(file_item.webhook_url)
            if not ok:
                raise HTTPException(status_code=400, detail=f"Invalid webhook_url: {reason}")

        if file_item.content_b64 is not None:
            try:
                raw_bytes = base64.b64decode(file_item.content_b64, validate=True)
            except Exception as exc:
                raise HTTPException(status_code=400, detail="Invalid base64 file content.") from exc
        elif file_item.content is not None:
            raw_bytes = file_item.content.encode("utf-8")
        else:
            raise HTTPException(
                status_code=400,
                detail=f"File '{file_item.filename}' must include either content or content_b64.",
            )

        if len(raw_bytes) == 0:
            raise HTTPException(
                status_code=422,
                detail=f"File '{file_item.filename}' is empty.",
            )
        if len(raw_bytes) > MAX_FILE_BYTES:
            raise HTTPException(
                status_code=413,
                detail=f"File '{file_item.filename}' exceeds maximum allowed size of 2 MB.",
            )
        if (file_item.filename.lower().endswith(".pdf") or clean_mime == "application/pdf") and not raw_bytes.startswith(b"%PDF-"):
            raise HTTPException(
                status_code=415,
                detail=f"File '{file_item.filename}' does not have a valid %PDF- header.",
            )

        doc_id = file_item.doc_id or _derive_doc_id(file_item.filename)
        file_hash = hashlib.sha256(raw_bytes).hexdigest()
        idempotency_key = hashlib.sha256(
            f"{workspace_id}:{doc_id}:{file_hash}:{file_item.version}".encode()
        ).hexdigest()
        job_id = f"job_{uuid.uuid4().hex[:12]}"

        override_dict = (
            file_item.override_config.model_dump(exclude_none=True)
            if file_item.override_config
            else {}
        )
        max_attempts = int(override_dict.get("max_attempts") or _settings.max_attempts)

        job, deduplicated = await _storage.enqueue_job(
            workspace_id=workspace_id,
            job_id=job_id,
            doc_id=doc_id,
            filename=file_item.filename,
            mime_type=clean_mime,
            file_hash=file_hash,
            version=file_item.version,
            raw_content_b64=base64.b64encode(raw_bytes).decode("ascii"),
            size_bytes=len(raw_bytes),
            priority=file_item.priority,
            max_attempts=max_attempts,
            idempotency_key=idempotency_key,
            fault_mode=file_item.fault_mode,
            webhook_url=file_item.webhook_url,
            override_config=override_dict,
        )
        if not deduplicated:
            any_new = True
        accepted_jobs.append({"job": job, "deduplicated_request": deduplicated})

    drain_results: list[dict[str, Any]] = []
    if payload.auto_drain and any_new:
        drain_results = await drain_queue(
            storage=_storage,
            settings=_settings,
            workspace_id=workspace_id,
            worker_id="worker-auto-1",
            max_jobs=len(payload.files) + 2,
        )

    status_code = 202 if any_new else 200
    return JSONResponse(
        status_code=status_code,
        content={
            "accepted": len(accepted_jobs),
            "created": sum(1 for x in accepted_jobs if not x["deduplicated_request"]),
            "deduplicated": sum(1 for x in accepted_jobs if x["deduplicated_request"]),
            "items": accepted_jobs,
            "drain_results": drain_results,
        },
    )


@app.post("/api/seed")
async def seed_sample_batch(payload: SeedRequest, request: Request) -> JSONResponse:
    workspace_id = _get_workspace_id(request)
    await _enforce_rate_limit(request, "ingest", _settings.rate_limit_ingest)

    batch = build_seed_batch(include_v2_update=payload.include_v2_update)
    items: list[dict[str, Any]] = []
    any_new = False

    for doc in batch:
        file_hash = hashlib.sha256(doc.raw_bytes).hexdigest()
        idempotency_key = hashlib.sha256(
            f"{workspace_id}:{doc.doc_id}:{file_hash}:{doc.version}".encode()
        ).hexdigest()
        job_id = f"job_{uuid.uuid4().hex[:12]}"
        job, dedup = await _storage.enqueue_job(
            workspace_id=workspace_id,
            job_id=job_id,
            doc_id=doc.doc_id,
            filename=doc.filename,
            mime_type=doc.mime_type,
            file_hash=file_hash,
            version=doc.version,
            raw_content_b64=doc.content_b64,
            size_bytes=len(doc.raw_bytes),
            priority=doc.priority,
            max_attempts=_settings.max_attempts,
            idempotency_key=idempotency_key,
            fault_mode=doc.fault_mode,
        )
        if not dedup:
            any_new = True
        items.append({"job": job, "deduplicated_request": dedup})

    drain_results: list[dict[str, Any]] = []
    if payload.auto_drain:
        drain_results = await drain_queue(
            storage=_storage,
            settings=_settings,
            workspace_id=workspace_id,
            worker_id="worker-seed-1",
            max_jobs=15,
        )

    return JSONResponse(
        status_code=202 if any_new else 200,
        content={
            "accepted": len(items),
            "created": sum(1 for x in items if not x["deduplicated_request"]),
            "deduplicated": sum(1 for x in items if x["deduplicated_request"]),
            "items": items,
            "drain_results": drain_results,
        },
    )


@app.get("/api/jobs")
async def list_jobs(
    request: Request,
    status: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=200),
) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    all_jobs = await _storage.list_jobs(workspace_id, limit=200)
    docs = await _storage.list_documents(workspace_id)
    telemetry = compute_telemetry(all_jobs, docs)
    filtered = [j for j in all_jobs if j.get("status") == status] if status else all_jobs
    return {
        "jobs": filtered[:limit],
        "telemetry": telemetry.model_dump(),
        "storage_backend": _storage.backend_name,
        "search_engine": _storage.search_engine,
    }


@app.get("/api/jobs/{job_id}")
async def get_job_detail(job_id: str, request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    job, events = await _storage.get_job_detail(workspace_id, job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found in this workspace.")
    return {"job": job, "events": events}


@app.post("/api/jobs/{job_id}/fault")
async def set_job_fault(job_id: str, payload: FaultControlRequest, request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    job = await _storage.set_fault_mode(workspace_id, job_id, payload.fault_mode)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found in this workspace.")
    return {"job": job}


@app.post("/api/workers/tick")
async def worker_tick(payload: WorkerTickRequest, request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    res = await process_one_job(
        storage=_storage,
        settings=_settings,
        workspace_id=workspace_id,
        worker_id=payload.worker_id,
        target_job_id=payload.job_id,
        lease_seconds=payload.lease_seconds,
    )
    if res is None:
        return {"claimed": False, "result": None}
    return {"claimed": True, "result": res}


@app.post("/api/workers/drain")
async def worker_drain(payload: WorkerDrainRequest, request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    results = await drain_queue(
        storage=_storage,
        settings=_settings,
        workspace_id=workspace_id,
        worker_id=payload.worker_id,
        max_jobs=payload.max_jobs,
    )
    remaining_jobs = await _storage.list_jobs(workspace_id, status="queued", limit=200)
    return {
        "processed": len(results),
        "results": results,
        "pending_backoff_count": len(remaining_jobs),
    }


@app.get("/api/dlq")
async def list_dlq(request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    jobs = await _storage.list_jobs(workspace_id, status="dead_letter", limit=200)
    return {"jobs": jobs, "count": len(jobs)}


@app.post("/api/dlq/{job_id}/replay")
async def replay_dlq(job_id: str, payload: DlqReplayRequest, request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    patch = (
        payload.override_config.model_dump(exclude_none=True)
        if payload.override_config
        else {}
    )
    if payload.simulate_recovery:
        patch["simulate_recovery"] = True
    job = await _storage.replay_dlq_job(
        workspace_id=workspace_id,
        job_id=job_id,
        override_config=patch,
        clear_fault=payload.simulate_recovery,
    )
    if not job:
        raise HTTPException(
            status_code=409,
            detail="Job is not in dead_letter status or does not exist in this workspace.",
        )
    return {"job": job}


@app.post("/api/dlq/replay-bulk")
async def replay_dlq_bulk(payload: BulkReplayRequest, request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    base_patch = (
        payload.override_config.model_dump(exclude_none=True)
        if payload.override_config
        else {}
    )

    replayed: list[str] = []
    skipped: list[str] = []
    for jid in payload.job_ids:
        per_job = payload.overrides_by_job.get(jid)
        job_patch = {
            **base_patch,
            **(per_job.model_dump(exclude_none=True) if per_job else {}),
        }
        if payload.simulate_recovery:
            job_patch["simulate_recovery"] = True
        job = await _storage.replay_dlq_job(
            workspace_id=workspace_id,
            job_id=jid,
            override_config=job_patch,
            clear_fault=payload.simulate_recovery,
        )
        if job:
            replayed.append(jid)
        else:
            skipped.append(jid)
    return {"replayed": replayed, "skipped": skipped}


@app.get("/api/documents")
async def list_documents(request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    docs = await _storage.list_documents(workspace_id)
    return {"documents": docs}


@app.get("/api/documents/{doc_id}/chunks")
async def list_document_chunks(doc_id: str, request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    chunks = await _storage.list_chunks(workspace_id, doc_id=doc_id)
    return {"doc_id": doc_id, "chunks": chunks}


@app.delete("/api/documents/{doc_id}")
async def delete_document_atomic(
    doc_id: str,
    request: Request,
    reason: str = Query(default="user_requested", max_length=200),
    payload: DeleteDocumentRequest | None = None,
) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    final_reason = payload.reason if payload else reason
    result = await _storage.tombstone_document(workspace_id, doc_id, reason=final_reason)
    if not result:
        raise HTTPException(status_code=404, detail="Document not found in this workspace.")
    return result


@app.get("/api/tombstones")
async def list_tombstones(request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    rows = await _storage.list_tombstones(workspace_id)
    return {"tombstones": rows}


@app.post("/api/search")
async def hybrid_search(payload: SearchRequest, request: Request) -> dict[str, Any]:
    workspace_id = _get_workspace_id(request)
    await _enforce_rate_limit(request, "search", _settings.rate_limit_search)
    query_vec = embed_text(payload.query)
    hits = await _storage.search_chunks(
        workspace_id=workspace_id,
        query_text=payload.query,
        query_embedding=query_vec,
        limit=payload.limit,
        include_tombstoned=payload.include_tombstoned,
    )
    return {
        "query": payload.query,
        "include_tombstoned": payload.include_tombstoned,
        "search_engine": _storage.search_engine,
        "results": hits,
    }


@app.get("/api/export")
async def export_audit_ledger(
    request: Request,
    format: str = Query(default="csv", pattern="^(csv|json)$"),
) -> Response:
    workspace_id = _get_workspace_id(request)
    docs = await _storage.list_documents(workspace_id)
    tombstones = await _storage.list_tombstones(workspace_id)
    if format == "json":
        body = json.dumps(
            {"workspace_id": workspace_id, "documents": docs, "tombstones": tombstones},
            indent=2,
        )
        return Response(
            content=body,
            media_type="application/json",
            headers={"Content-Disposition": 'attachment; filename="ingestq-audit-ledger.json"'},
        )

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "doc_id",
            "filename",
            "version",
            "status",
            "parse_tier",
            "active_chunks",
            "last_total_chunks",
            "dedup_skipped_chunks",
            "dedup_savings_pct",
            "tokens_saved",
            "cost_saved_usd",
            "parse_cost_usd",
            "baseline_ocr_cost_usd",
            "tombstoned_at",
            "tombstone_reason",
        ]
    )
    for d in docs:
        total_c = int(d.get("total_chunks") or 0)
        skipped_c = int(d.get("dedup_skipped_chunks") or 0)
        active_c = 0 if d.get("status") == "tombstoned" else total_c
        dedup_pct = round(min(100.0, (skipped_c / total_c) * 100.0), 1) if total_c > 0 else 0.0
        writer.writerow(
            [
                _csv_safe(d.get("doc_id")),
                _csv_safe(d.get("filename")),
                _csv_safe(d.get("version")),
                _csv_safe(d.get("status")),
                _csv_safe(d.get("parse_tier")),
                _csv_safe(active_c),
                _csv_safe(total_c),
                _csv_safe(skipped_c),
                _csv_safe(dedup_pct),
                _csv_safe(d.get("tokens_saved")),
                _csv_safe(d.get("cost_saved_usd")),
                _csv_safe(d.get("parse_cost_usd")),
                _csv_safe(d.get("baseline_ocr_cost_usd")),
                _csv_safe(d.get("tombstoned_at")),
                _csv_safe(d.get("tombstone_reason")),
            ]
        )
    return Response(
        content=buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="ingestq-audit-ledger.csv"'},
    )
