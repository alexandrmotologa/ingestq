"""Pydantic v2 contracts for ingestq API requests and responses."""

from __future__ import annotations

import re
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

WORKSPACE_ID_RE = re.compile(r"^[a-zA-Z0-9_-]{8,64}$")
DOC_ID_RE = re.compile(r"^[a-zA-Z0-9._-]{1,128}$")

JobStatus = Literal["queued", "processing", "active", "dead_letter", "tombstoned"]
ParseTier = Literal["fast_text", "table_struct", "ocr_vlm_route"]
FaultMode = Literal["rate_limit_429", "upstream_timeout", "lease_expiry", "clear"]
EncodingOverride = Literal["utf-8", "latin-1", "utf-8-replace"]


class OverrideConfig(BaseModel):
    force_tier: ParseTier | None = None
    encoding: EncodingOverride | None = None
    simulate_recovery: bool = False
    max_attempts: int | None = Field(default=None, ge=1, le=10)


class IngestFileInput(BaseModel):
    doc_id: str | None = Field(default=None, max_length=128)
    filename: str = Field(min_length=1, max_length=180)
    mime_type: str = Field(default="text/plain", max_length=100)
    content: str | None = Field(default=None, max_length=2_200_000)
    content_b64: str | None = Field(default=None, max_length=3_000_000)
    version: int = Field(default=1, ge=1, le=999)
    priority: int = Field(default=50, ge=1, le=100)
    fault_mode: Literal["rate_limit_429", "upstream_timeout"] | None = None
    webhook_url: str | None = Field(default=None, max_length=500)
    override_config: OverrideConfig | None = None

    @field_validator("doc_id")
    @classmethod
    def validate_doc_id(cls, value: str | None) -> str | None:
        if value is None or value == "":
            return None
        if not DOC_ID_RE.match(value):
            raise ValueError("doc_id must match ^[a-zA-Z0-9._-]{1,128}$")
        return value


class IngestRequest(BaseModel):
    files: list[IngestFileInput] = Field(min_length=1, max_length=10)
    auto_drain: bool = False


class SeedRequest(BaseModel):
    auto_drain: bool = False
    include_v2_update: bool = True


class WorkerTickRequest(BaseModel):
    worker_id: str = Field(default="worker-api-1", min_length=2, max_length=64)
    job_id: str | None = Field(default=None, max_length=80)
    lease_seconds: int | None = Field(default=None, ge=5, le=300)


class WorkerDrainRequest(BaseModel):
    worker_id: str = Field(default="worker-pool-1", min_length=2, max_length=64)
    max_jobs: int = Field(default=12, ge=1, le=25)


class FaultControlRequest(BaseModel):
    fault_mode: FaultMode


class DlqReplayRequest(BaseModel):
    override_config: OverrideConfig | None = None
    simulate_recovery: bool = True


class BulkReplayRequest(BaseModel):
    job_ids: list[str] = Field(min_length=1, max_length=25)
    override_config: OverrideConfig | None = None
    overrides_by_job: dict[str, OverrideConfig] = Field(default_factory=dict)
    simulate_recovery: bool = True


class SearchRequest(BaseModel):
    query: str = Field(min_length=1, max_length=400)
    limit: int = Field(default=10, ge=1, le=50)
    include_tombstoned: bool = False


class DeleteDocumentRequest(BaseModel):
    reason: str = Field(default="user_requested", min_length=2, max_length=200)


class JobEvent(BaseModel):
    id: int | None = None
    job_id: str
    doc_id: str
    stage: str
    level: Literal["info", "warn", "error"] = "info"
    message: str
    duration_ms: int = 0
    metadata_json: dict[str, Any] = Field(default_factory=dict)
    created_at: str | None = None


class JobRecord(BaseModel):
    id: str
    workspace_id: str
    doc_id: str
    filename: str
    mime_type: str
    file_hash: str
    version: int
    size_bytes: int
    status: JobStatus
    current_stage: str
    priority: int
    attempt_count: int
    max_attempts: int
    worker_id: str | None = None
    lease_expires_at: str | None = None
    next_run_at: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    remediation_hint: str | None = None
    fault_mode: str | None = None
    webhook_url: str | None = None
    idempotency_key: str
    override_config: dict[str, Any] = Field(default_factory=dict)
    metrics_json: dict[str, Any] = Field(default_factory=dict)
    started_at: str | None = None
    completed_at: str | None = None
    created_at: str | None = None
    updated_at: str | None = None


class ParsedVlmResult(BaseModel):
    """Strict output schema when optional Gemini VLM extraction runs."""

    extracted_text: str = Field(min_length=1)
    detected_tables: int = Field(default=0, ge=0)
    ocr_confidence: float = Field(default=0.9, ge=0.0, le=1.0)
    notes: str = Field(default="")


class QueueTelemetry(BaseModel):
    queued: int = 0
    processing: int = 0
    active: int = 0
    dead_letter: int = 0
    tombstoned: int = 0
    total_jobs: int = 0
    total_chunks: int = 0
    dedup_skipped_chunks: int = 0
    dedup_savings_pct: float = 0.0
    tokens_saved: int = 0
    cost_saved_usd: float = 0.0
    parse_cost_usd: float = 0.0
    baseline_ocr_cost_usd: float = 0.0
    tier_savings_usd: float = 0.0
    tier_counts: dict[str, int] = Field(default_factory=dict)
