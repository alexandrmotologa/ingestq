"""End-to-end tests for ingestq queue leases, tiered parsing, dedup, DLQ, tombstones, and API."""

from __future__ import annotations

import base64
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from ingestq.chunker import chunk_document, compute_chunk_hash
from ingestq.config import load_settings
from ingestq.embeddings import cosine_similarity, embed_text
from ingestq.parser import ParseFailure, parse_document
from ingestq.seed import build_seed_batch
from ingestq.storage import SqliteStorage
from ingestq.webhook import validate_webhook_url
from ingestq.worker import drain_queue, process_one_job


def _make_storage(tmp_path: Path) -> SqliteStorage:
    return SqliteStorage(tmp_path / "test_ingestq.db")


async def test_idempotent_enqueue_and_skip_locked_lease_recovery(tmp_path: Path) -> None:
    storage = _make_storage(tmp_path)
    settings = load_settings()
    ws = "ws_test_lease_01"
    raw = b"# Runbook\n\n## Restart\nRestart workers safely after checking queue depth.\n"
    b64 = base64.b64encode(raw).decode("ascii")

    job1, dedup1 = await storage.enqueue_job(
        workspace_id=ws,
        job_id="job_1",
        doc_id="runbook",
        filename="runbook.md",
        mime_type="text/markdown",
        file_hash="abc123",
        version=1,
        raw_content_b64=b64,
        size_bytes=len(raw),
        priority=50,
        max_attempts=3,
        idempotency_key="idem-runbook-v1",
    )
    job2, dedup2 = await storage.enqueue_job(
        workspace_id=ws,
        job_id="job_2",
        doc_id="runbook",
        filename="runbook.md",
        mime_type="text/markdown",
        file_hash="abc123",
        version=1,
        raw_content_b64=b64,
        size_bytes=len(raw),
        priority=50,
        max_attempts=3,
        idempotency_key="idem-runbook-v1",
    )
    assert dedup1 is False
    assert dedup2 is True
    assert job1["id"] == job2["id"]

    # Claim with worker A, then simulate expired lease and confirm worker B reclaims it
    claimed_a, reclaimed_a = await storage.claim_next_job(ws, "worker-a", lease_seconds=30)
    assert claimed_a is not None
    assert reclaimed_a is False
    assert claimed_a["attempt_count"] == 1

    # While lease is active, worker B cannot claim it
    claimed_none, _ = await storage.claim_next_job(ws, "worker-b", lease_seconds=30)
    assert claimed_none is None

    # Expire lease and reclaim with worker B
    await storage.set_fault_mode(ws, "job_1", "lease_expiry")
    result = await process_one_job(storage, settings, ws, worker_id="worker-b")
    assert result is not None
    assert result["outcome"] == "active"
    assert result["reclaimed_lease"] is True

    detail, events = await storage.get_job_detail(ws, "job_1")
    assert detail is not None
    assert detail["status"] == "active"
    assert any("Reclaimed expired lease" in e["message"] for e in events)


async def test_tiered_parsing_matrix_and_encoding_failure() -> None:
    md_b64 = base64.b64encode(
        b"# Overview\n\nThis digital policy document contains plenty of clean English prose describing security procedures and operational incident escalation workflows for production teams.\n"
    ).decode("ascii")
    r_fast = await parse_document("policy.md", "text/markdown", md_b64)
    assert r_fast.parse_tier == "fast_text"
    assert r_fast.parse_cost_usd == 0.0

    csv_b64 = base64.b64encode(
        b"region,uptime,latency,credit\neu-central,99.99,110,25\nus-east,99.95,180,10\nap-south,99.90,260,5\n"
    ).decode("ascii")
    r_table = await parse_document("sla.csv", "text/csv", csv_b64)
    assert r_table.parse_tier == "table_struct"
    assert "|" in r_table.text

    scan_b64 = base64.b64encode(b"[SCANNED IMAGE - OCR REQUIRED - dpi=300]").decode("ascii")
    r_ocr = await parse_document("scan.txt", "text/plain", scan_b64)
    assert r_ocr.parse_tier == "ocr_vlm_route"
    assert r_ocr.vlm_mode == "deterministic_fallback"

    bad_utf8_b64 = base64.b64encode(b"Caf\xe9 report \xa3100").decode("ascii")
    with pytest.raises(ParseFailure) as exc_info:
        await parse_document("legacy.txt", "text/plain", bad_utf8_b64)
    assert exc_info.value.code == "corrupt_encoding"

    r_patched = await parse_document(
        "legacy.txt", "text/plain", bad_utf8_b64, override_config={"encoding": "latin-1"}
    )
    assert "Café" in r_patched.text
    assert "£100" in r_patched.text


async def test_sha256_dedup_dlq_replay_and_atomic_tombstone(tmp_path: Path) -> None:
    storage = _make_storage(tmp_path)
    settings = load_settings()
    ws = "ws_test_full_02"
    batch = build_seed_batch(include_v2_update=True)

    for idx, doc in enumerate(batch):
        await storage.enqueue_job(
            workspace_id=ws,
            job_id=f"job_seed_{idx}",
            doc_id=doc.doc_id,
            filename=doc.filename,
            mime_type=doc.mime_type,
            file_hash=f"hash_{idx}_{doc.version}",
            version=doc.version,
            raw_content_b64=doc.content_b64,
            size_bytes=len(doc.raw_bytes),
            priority=doc.priority,
            max_attempts=3,
            idempotency_key=f"idem_{idx}_{doc.version}",
            fault_mode=doc.fault_mode,
        )

    results = await drain_queue(storage, settings, ws, max_jobs=15)
    assert len(results) >= 5

    # v2 policy update must have reused unchanged chunks via SHA-256
    docs = await storage.list_documents(ws)
    policy_doc = next(d for d in docs if d["doc_id"] == "sec-incident-policy")
    assert policy_doc["dedup_skipped_chunks"] == 2
    assert policy_doc["tokens_saved"] > 0

    # legacy-payroll-export must land directly in DLQ with corrupt_encoding
    dlq = await storage.list_jobs(ws, status="dead_letter")
    legacy_job = next(j for j in dlq if j["doc_id"] == "legacy-payroll-export")
    assert legacy_job["error_code"] == "corrupt_encoding"

    # Patch encoding override to latin-1 and replay
    replayed = await storage.replay_dlq_job(
        ws, legacy_job["id"], override_config={"encoding": "latin-1"}, clear_fault=True
    )
    assert replayed is not None
    replay_res = await process_one_job(storage, settings, ws, target_job_id=legacy_job["id"])
    assert replay_res is not None
    assert replay_res["outcome"] == "active"

    # Search finds active policy chunks before deletion
    q_vec = embed_text("credential rotation 90 days")
    hits_before = await storage.search_chunks(ws, "credential rotation 90 days", q_vec, limit=5)
    assert any(h["doc_id"] == "sec-incident-policy" for h in hits_before)

    # Atomic tombstone removes policy from active search immediately
    tomb = await storage.tombstone_document(ws, "sec-incident-policy", reason="policy_revoked")
    assert tomb is not None
    assert tomb["chunks_revoked"] == 3

    hits_after = await storage.search_chunks(ws, "credential rotation 90 days", q_vec, limit=5)
    assert all(h["doc_id"] != "sec-incident-policy" for h in hits_after)

    hits_audit = await storage.search_chunks(
        ws, "credential rotation 90 days", q_vec, limit=5, include_tombstoned=True
    )
    assert any(h["doc_id"] == "sec-incident-policy" and h["is_active"] is False for h in hits_audit)


def test_chunker_preserves_table_rows_and_hash() -> None:
    md = (
        "# Pricing\n\n"
        "| Plan | Seats | Price |\n"
        "| --- | --- | --- |\n"
        "| Team | 10 | 49 |\n"
        "| Enterprise | 100 | 399 |\n"
    )
    chunks = chunk_document(md, parse_tier="table_struct")
    assert len(chunks) == 1
    assert "| Team | 10 | 49 |" in chunks[0].content
    assert chunks[0].chunk_hash == compute_chunk_hash(chunks[0].content, "Pricing")
    assert cosine_similarity(embed_text("Team seats"), embed_text("Team seats")) > 0.99


def test_webhook_ssrf_guard() -> None:
    assert validate_webhook_url("http://example.com/hook")[0] is False
    assert validate_webhook_url("https://user:pass@example.com/hook")[0] is False
    assert validate_webhook_url("https://127.0.0.1/hook")[0] is False
    assert validate_webhook_url("https://169.254.169.254/latest/meta-data")[0] is False
    assert validate_webhook_url("https://localhost/hook")[0] is False


def test_fastapi_endpoints_roundtrip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import ingestq.server as server_mod

    monkeypatch.setattr(server_mod, "_storage", _make_storage(tmp_path))
    client = TestClient(server_mod.app)
    headers = {"X-Workspace-Id": "ws_api_test_01"}

    r_health = client.get("/api/health", headers=headers)
    assert r_health.status_code == 200
    assert r_health.json()["storage_backend"] == "sqlite_wal"

    # Reject disallowed extension with 415
    r_bad = client.post(
        "/api/ingest",
        headers=headers,
        json={"files": [{"filename": "malware.exe", "mime_type": "application/octet-stream", "content": "MZ"}]},
    )
    assert r_bad.status_code == 415

    # Accept valid doc with 202, duplicate returns 200
    payload = {
        "files": [
            {
                "doc_id": "ops-guide",
                "filename": "ops-guide.md",
                "mime_type": "text/markdown",
                "content": "# Ops Guide\n\n## Backup\nRun nightly pg_dump verification.\n",
            }
        ]
    }
    r_first = client.post("/api/ingest", headers=headers, json=payload)
    assert r_first.status_code == 202
    r_dup = client.post("/api/ingest", headers=headers, json=payload)
    assert r_dup.status_code == 200
    assert r_dup.json()["deduplicated"] == 1

    r_drain = client.post("/api/workers/drain", headers=headers, json={"max_jobs": 5})
    assert r_drain.status_code == 200
    assert r_drain.json()["processed"] == 1

    r_export = client.get("/api/export?format=csv", headers=headers)
    assert r_export.status_code == 200
    assert "ops-guide" in r_export.text
