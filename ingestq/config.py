"""Runtime configuration and safety bounds for ingestq."""

from __future__ import annotations

import os
import secrets
from dataclasses import dataclass
from pathlib import Path

MAX_FILE_BYTES = 2 * 1024 * 1024  # 2 MB
MAX_BATCH_FILES = 10
MAX_WORKSPACE_CHUNKS = 150
EMBEDDING_DIM = 384

ALLOWED_EXTENSIONS = frozenset({".md", ".txt", ".csv", ".json", ".pdf"})
ALLOWED_MIME_TYPES = frozenset(
    {
        "text/markdown",
        "text/plain",
        "text/csv",
        "application/json",
        "application/pdf",
        "application/octet-stream",
    }
)

# Estimated parsing cost per page (USD)
TIER_COST_PER_PAGE = {
    "fast_text": 0.0,
    "table_struct": 0.0005,
    "ocr_vlm_route": 0.012,
}

# Estimated embedding API cost saved per 1,000 tokens (USD)
EMBED_COST_PER_1K_TOKENS = 0.00013

# Permanent errors skip retries and move straight to DLQ
PERMANENT_ERROR_CODES = frozenset(
    {
        "corrupt_encoding",
        "encrypted_file",
        "corrupt_pdf",
        "empty_document",
        "unsupported_mime",
        "oversized_payload",
        "workspace_quota_exceeded",
    }
)

TRANSIENT_ERROR_CODES = frozenset(
    {
        "rate_limit_429",
        "upstream_timeout",
        "worker_lease_expired",
        "transient_provider_error",
    }
)


@dataclass(frozen=True)
class Settings:
    env: str
    storage_mode: str
    sqlite_path: Path
    supabase_url: str
    supabase_key: str
    gemini_api_key: str
    gemini_model: str
    lease_seconds: int
    base_backoff_seconds: float
    max_backoff_seconds: float
    max_attempts: int
    webhook_secret: str
    ip_salt: str
    trust_proxy: bool
    allowed_origins: tuple[str, ...]
    rate_limit_ingest: int
    rate_limit_search: int
    rate_limit_window_seconds: int


def load_settings() -> Settings:
    storage_mode = os.getenv("INGESTQ_STORAGE_MODE", "").strip().lower()
    supabase_url = os.getenv("SUPABASE_URL", "").strip().rstrip("/")
    supabase_key = (
        os.getenv("SUPABASE_SERVICE_ROLE_KEY", "").strip()
        or os.getenv("SUPABASE_ANON_KEY", "").strip()
    )
    if not storage_mode:
        storage_mode = "supabase" if (supabase_url and supabase_key) else "sqlite"

    raw_origins = os.getenv(
        "INGESTQ_ALLOWED_ORIGINS",
        "http://localhost:3000,http://127.0.0.1:3000",
    )
    origins = tuple(o.strip() for o in raw_origins.split(",") if o.strip())

    default_sqlite = "/tmp/ingestq.db" if os.getenv("VERCEL") == "1" else ".ingestq/ingestq.db"
    sqlite_path = Path(os.getenv("INGESTQ_SQLITE_PATH", default_sqlite))

    ip_salt = os.getenv("INGESTQ_IP_SALT", "").strip() or secrets.token_hex(16)
    webhook_secret = os.getenv("INGESTQ_WEBHOOK_SECRET", "").strip()

    return Settings(
        env=os.getenv("INGESTQ_ENV", "development").strip().lower(),
        storage_mode=storage_mode,
        sqlite_path=sqlite_path,
        supabase_url=supabase_url,
        supabase_key=supabase_key,
        gemini_api_key=os.getenv("GEMINI_API_KEY", "").strip(),
        gemini_model=os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip(),
        lease_seconds=max(5, int(os.getenv("INGESTQ_LEASE_SECONDS", "30"))),
        base_backoff_seconds=max(0.5, float(os.getenv("INGESTQ_BASE_BACKOFF_SECONDS", "2"))),
        max_backoff_seconds=max(2.0, float(os.getenv("INGESTQ_MAX_BACKOFF_SECONDS", "60"))),
        max_attempts=min(10, max(1, int(os.getenv("INGESTQ_MAX_ATTEMPTS", "3")))),
        webhook_secret=webhook_secret,
        ip_salt=ip_salt,
        trust_proxy=os.getenv("INGESTQ_TRUST_PROXY", "false").strip().lower() == "true",
        allowed_origins=origins,
        rate_limit_ingest=max(5, int(os.getenv("INGESTQ_RATE_LIMIT_INGEST", "45"))),
        rate_limit_search=max(10, int(os.getenv("INGESTQ_RATE_LIMIT_SEARCH", "90"))),
        rate_limit_window_seconds=max(10, int(os.getenv("INGESTQ_RATE_LIMIT_WINDOW", "60"))),
    )
