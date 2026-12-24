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
    assert "active_chunks" in r_export.text
    assert "dedup_savings_pct" in r_export.text

    # Fake executable renamed .pdf must be rejected by magic bytes check
    r_fake_pdf = client.post(
        "/api/ingest",
        headers=headers,
        json={
            "files": [
                {
                    "filename": "spoofed.pdf",
                    "mime_type": "application/pdf",
                    "content_b64": base64.b64encode(b"MZ\x90\x00not-a-pdf").decode("ascii"),
                }
            ]
        },
    )
    assert r_fake_pdf.status_code == 415


def test_telemetry_dedup_math_no_double_counting() -> None:
    from ingestq.storage import compute_telemetry

    # 2 reused out of 6 total active chunks => 33.3% (not 2/8 = 25.0%)
    docs = [
        {
            "doc_id": "d1",
            "status": "active",
            "total_chunks": 3,
            "dedup_skipped_chunks": 2,
            "parse_tier": "fast_text",
        },
        {
            "doc_id": "d2",
            "status": "active",
            "total_chunks": 3,
            "dedup_skipped_chunks": 0,
            "parse_tier": "table_struct",
        },
    ]
    jobs = [
        {
            "status": "active",
            "metrics_json": {
                "tokens_saved": 84,
                "cost_saved_usd": 0.000011,
                "parse_cost_usd": 0.0005,
                "baseline_ocr_cost_usd": 0.024,
            },
        }
    ]
    tel = compute_telemetry(jobs, docs)
    assert tel.total_chunks == 6
    assert tel.dedup_skipped_chunks == 2
    assert tel.dedup_savings_pct == 33.3
    assert tel.tokens_saved == 84

    # 100% reused unchanged document must report 100.0%
    tel_full = compute_telemetry(
        [],
        [{"doc_id": "d1", "status": "active", "total_chunks": 3, "dedup_skipped_chunks": 3}],
    )
    assert tel_full.dedup_savings_pct == 100.0

    # Tombstoned document must be excluded from active dedup ratio
    docs_tomb = [
        {"doc_id": "d1", "status": "tombstoned", "total_chunks": 3, "dedup_skipped_chunks": 2},
        {"doc_id": "d2", "status": "active", "total_chunks": 3, "dedup_skipped_chunks": 0},
    ]
    tel_tomb = compute_telemetry(jobs, docs_tomb)
    assert tel_tomb.total_chunks == 3
    assert tel_tomb.dedup_skipped_chunks == 0
    assert tel_tomb.dedup_savings_pct == 0.0


async def test_commit_guard_prevents_tombstone_resurrection_and_stale_overwrite(tmp_path: Path) -> None:
    storage = _make_storage(tmp_path)
    settings = load_settings()
    ws = "ws_test_guard_01"

    v1_bytes = b"# Policy\n\n## Rule\nOriginal v1 retention window is 72 hours.\n"
    v2_bytes = b"# Policy\n\n## Rule\nUpdated v2 retention window is 48 hours.\n"

    await storage.enqueue_job(
        ws, "job_v1", "policy", "policy.md", "text/markdown", "h1", 1,
        base64.b64encode(v1_bytes).decode("ascii"), len(v1_bytes), 50, 3, "idem_v1",
    )
    await storage.enqueue_job(
        ws, "job_v2", "policy", "policy.md", "text/markdown", "h2", 2,
        base64.b64encode(v2_bytes).decode("ascii"), len(v2_bytes), 90, 3, "idem_v2",
    )

    # Process v2 first (higher priority)
    r2 = await process_one_job(storage, settings, ws, target_job_id="job_v2")
    assert r2 is not None and r2["outcome"] == "active"

    # Delayed v1 must be skipped and must NOT overwrite v2 chunks
    r1 = await process_one_job(storage, settings, ws, target_job_id="job_v1")
    assert r1 is not None and r1["outcome"] == "commit_skipped"
    chunks = await storage.list_chunks(ws, "policy")
    assert len(chunks) == 1
    assert "48 hours" in chunks[0]["content"]

    # Enqueue v3, claim it, tombstone mid-flight, then commit must be skipped
    v3_bytes = b"# Policy\n\n## Rule\nDeleted mid-flight v3 content.\n"
    await storage.enqueue_job(
        ws, "job_v3", "policy", "policy.md", "text/markdown", "h3", 3,
        base64.b64encode(v3_bytes).decode("ascii"), len(v3_bytes), 50, 3, "idem_v3",
    )
    await storage.tombstone_document(ws, "policy", reason="revoked_mid_flight")
    rc = await storage.commit_job_success(
        ws, "job_v3", "policy", "fast_text", 1, 1, 0, 0, 0.0, 0.0, 0.012,
        {}, [{
            "id": "chk_v3", "chunk_index": 0, "section_path": "Policy", "content": "ghost",
            "chunk_hash": "abc", "token_count": 1, "parse_tier": "fast_text",
            "dedup_reused": False, "embedding": embed_text("ghost"),
        }],
    )
    assert rc == -1
    docs = await storage.list_documents(ws)
    assert docs[0]["status"] == "tombstoned"


def test_bulk_replay_applies_per_job_overrides(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import ingestq.server as server_mod

    monkeypatch.setattr(server_mod, "_storage", _make_storage(tmp_path))
    client = TestClient(server_mod.app)
    headers = {"X-Workspace-Id": "ws_bulk_ov_01"}

    # Seed corrupt latin-1 file that lands straight in DLQ
    raw_latin1 = b"Caf\xe9 payroll \xa3100 settlement note."
    r_in = client.post(
        "/api/ingest",
        headers=headers,
        json={
            "files": [
                {
                    "doc_id": "legacy-note",
                    "filename": "legacy-note.txt",
                    "mime_type": "text/plain",
                    "content_b64": base64.b64encode(raw_latin1).decode("ascii"),
                }
            ],
            "auto_drain": True,
        },
    )
    assert r_in.status_code == 202
    dlq = client.get("/api/dlq", headers=headers).json()["jobs"]
    assert len(dlq) == 1
    jid = dlq[0]["id"]

    # Bulk replay with per-job override encoding=latin-1 succeeds on drain
    r_bulk = client.post(
        "/api/dlq/replay-bulk",
        headers=headers,
        json={
            "job_ids": [jid],
            "overrides_by_job": {jid: {"encoding": "latin-1"}},
            "simulate_recovery": True,
        },
    )
    assert r_bulk.status_code == 200
    assert r_bulk.json()["replayed"] == [jid]

    r_drain = client.post("/api/workers/drain", headers=headers, json={"max_jobs": 5})
    assert r_drain.status_code == 200
    assert r_drain.json()["results"][0]["outcome"] == "active"


async def test_corrupt_pdf_routes_to_dlq() -> None:
    fake_pdf_b64 = base64.b64encode(b"%PDF-1.7\ncorrupted garbage body").decode("ascii")
    with pytest.raises(ParseFailure) as exc_info:
        await parse_document("broken.pdf", "application/pdf", fake_pdf_b64)
    assert exc_info.value.code == "corrupt_pdf"


def test_raw_csv_numeric_ratio_ignores_markdown_borders() -> None:
    import asyncio
    import re

    raw_csv = b"region,tier,uptime,latency\neu-central,enterprise,99.99,120\nus-east,standard,99.90,240\nap-south,business,99.95,180\n"
    res = asyncio.run(parse_document("metrics.csv", "text/csv", base64.b64encode(raw_csv).decode("ascii")))
    assert res.parse_tier == "table_struct"
    raw_non_ws = re.sub(r"\s+", "", raw_csv.decode("utf-8"))
    expected_raw_ratio = sum(1 for c in raw_non_ws if c.isdigit()) / len(raw_non_ws)
    md_non_ws = re.sub(r"\s+", "", res.text)
    md_ratio = sum(1 for c in md_non_ws if c.isdigit()) / len(md_non_ws)
    assert res.numeric_ratio == pytest.approx(expected_raw_ratio, abs=0.001)
    assert res.numeric_ratio > md_ratio
    assert res.warnings == []
