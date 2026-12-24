"""Tiered document parsing router: fast_text -> table_struct -> ocr_vlm_route."""

from __future__ import annotations

import base64
import csv
import io
import json
import re
from dataclasses import dataclass
from typing import Any

import httpx
from pypdf import PdfReader
from pypdf.errors import PdfReadError

from ingestq.config import TIER_COST_PER_PAGE
from ingestq.models import ParsedVlmResult

_CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_SCANNED_HINT_RE = re.compile(
    r"(\[scanned image|ocr required|image-only page|scan_id:|dpi=\d{2,4})",
    re.IGNORECASE,
)


class ParseFailure(Exception):
    """Structured parsing failure carrying a machine-readable code and remediation hint."""

    def __init__(self, code: str, message: str, remediation_hint: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.remediation_hint = remediation_hint


@dataclass(frozen=True)
class ParseResult:
    text: str
    parse_tier: str
    page_count: int
    chars_per_page: float
    table_lines: int
    numeric_ratio: float
    parse_cost_usd: float
    baseline_ocr_cost_usd: float
    tier_reason: str
    vlm_mode: str  # "none" | "gemini_live" | "deterministic_fallback"
    warnings: list[str]


def _decode_text_bytes(raw_bytes: bytes, encoding_override: str | None) -> str:
    if raw_bytes.startswith(b"\xef\xbb\xbf"):
        raw_bytes = raw_bytes[3:]

    encoding = encoding_override or "utf-8"
    if encoding == "utf-8":
        try:
            return raw_bytes.decode("utf-8", errors="strict")
        except UnicodeDecodeError as exc:
            raise ParseFailure(
                code="corrupt_encoding",
                message=f"Invalid UTF-8 byte sequence at offset {exc.start}: {exc.reason}",
                remediation_hint="Patch job encoding override to 'latin-1' or 'utf-8-replace' and replay from DLQ.",
            ) from exc
    if encoding == "latin-1":
        return raw_bytes.decode("latin-1", errors="strict")
    if encoding == "utf-8-replace":
        return raw_bytes.decode("utf-8", errors="replace")

    raise ParseFailure(
        code="corrupt_encoding",
        message=f"Unsupported encoding override: {encoding}",
        remediation_hint="Use 'utf-8', 'latin-1', or 'utf-8-replace'.",
    )


def _extract_pdf(raw_bytes: bytes) -> tuple[str, int, list[str]]:
    warnings: list[str] = []
    try:
        reader = PdfReader(io.BytesIO(raw_bytes))
    except PdfReadError as exc:
        raise ParseFailure(
            code="corrupt_pdf",
            message=f"PDF structure could not be parsed: {exc}",
            remediation_hint="Re-export the PDF with embedded fonts or inspect the source file.",
        ) from exc
    except Exception as exc:
        raise ParseFailure(
            code="corrupt_pdf",
            message=f"PDF reader failed: {exc}",
            remediation_hint="Verify the uploaded bytes form a valid PDF document.",
        ) from exc

    if reader.is_encrypted:
        raise ParseFailure(
            code="encrypted_file",
            message="PDF document is password-protected or encrypted.",
            remediation_hint="Upload an unlocked copy of the PDF before re-ingesting.",
        )

    pages = reader.pages
    page_count = max(1, len(pages))
    extracted_pages: list[str] = []
    for idx, page in enumerate(pages, start=1):
        try:
            page_text = (page.extract_text() or "").strip()
        except Exception as exc:
            warnings.append(f"Page {idx} text extraction warning: {exc}")
            page_text = ""
        if page_text:
            extracted_pages.append(f"## Page {idx}\n\n{page_text}")
    return "\n\n".join(extracted_pages), page_count, warnings


def _format_csv_to_markdown(text: str) -> tuple[str, int]:
    rows = list(csv.reader(io.StringIO(text)))
    non_empty = [r for r in rows if any(cell.strip() for cell in r)]
    if not non_empty:
        return text, 0
    header = [c.strip() for c in non_empty[0]]
    col_count = max(len(r) for r in non_empty)
    header += [f"col_{i}" for i in range(len(header) + 1, col_count + 1)]
    md_lines = [
        "| " + " | ".join(header) + " |",
        "| " + " | ".join("---" for _ in header) + " |",
    ]
    for row in non_empty[1:]:
        padded = [c.strip().replace("|", "\\|") for c in row] + [""] * (col_count - len(row))
        md_lines.append("| " + " | ".join(padded[:col_count]) + " |")
    return "\n".join(md_lines), len(non_empty)


def _format_json_to_text(text: str) -> str:
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ParseFailure(
            code="corrupt_encoding",
            message=f"Malformed JSON payload at line {exc.lineno}, column {exc.colno}.",
            remediation_hint="Fix JSON syntax and re-submit the document.",
        ) from exc

    if isinstance(parsed, dict):
        sections = [f"## {k}\n\n{json.dumps(v, indent=2, ensure_ascii=False)}" for k, v in parsed.items()]
        return "\n\n".join(sections)
    return json.dumps(parsed, indent=2, ensure_ascii=False)


def _analyze_layout(
    raw_text: str,
    formatted_text: str,
    ext: str,
    page_count: int,
) -> tuple[float, int, float, float, bool]:
    chars = len(formatted_text.strip())
    chars_per_page = chars / max(1, page_count)
    lines = [ln.strip() for ln in formatted_text.splitlines() if ln.strip()]
    table_lines = sum(
        1
        for ln in lines
        if (ln.count("|") >= 2) or (ln.count("\t") >= 2) or (ext == ".csv")
    )
    # Compute numeric density on raw text so Markdown table borders do not skew ratios
    non_ws = re.sub(r"\s+", "", raw_text)
    digits = sum(1 for ch in non_ws if ch.isdigit())
    numeric_ratio = digits / max(1, len(non_ws))
    control_ratio = len(_CONTROL_RE.findall(raw_text)) / max(1, len(raw_text))
    has_scanned_hint = bool(_SCANNED_HINT_RE.search(formatted_text))
    return chars_per_page, table_lines, numeric_ratio, control_ratio, has_scanned_hint


async def _call_gemini_vlm(
    text: str,
    filename: str,
    api_key: str,
    model: str,
) -> tuple[ParsedVlmResult | None, str]:
    if not api_key:
        return None, "missing_api_key"
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
    prompt = (
        "Normalize this scanned/low-density document diagnostic into strict JSON with keys "
        "extracted_text (string), detected_tables (int), ocr_confidence (0..1), notes (string). "
        f"Filename: {filename}\n\n{text[:4000]}"
    )
    payload: dict[str, Any] = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"responseMimeType": "application/json", "temperature": 0.0},
    }
    try:
        async with httpx.AsyncClient(timeout=8.0, trust_env=False) as client:
            resp = await client.post(url, params={"key": api_key}, json=payload)
            if resp.status_code >= 400:
                return None, f"http_{resp.status_code}"
            data = resp.json()
            raw = data["candidates"][0]["content"]["parts"][0]["text"]
            return ParsedVlmResult.model_validate_json(raw), "ok"
    except httpx.TimeoutException:
        return None, "timeout"
    except ValueError:
        return None, "invalid_schema"
    except Exception as exc:
        return None, f"error_{exc.__class__.__name__}"


async def parse_document(
    filename: str,
    mime_type: str,
    raw_content_b64: str,
    override_config: dict[str, Any] | None = None,
    gemini_api_key: str = "",
    gemini_model: str = "gemini-2.5-flash",
) -> ParseResult:
    """Decode and route a document across fast_text, table_struct, or ocr_vlm_route."""
    overrides = override_config or {}
    ext = "." + filename.rsplit(".", 1)[-1].lower() if "." in filename else ".txt"
    raw_bytes = base64.b64decode(raw_content_b64)
    warnings: list[str] = []

    raw_metric_text = ""
    if ext == ".pdf" or mime_type == "application/pdf":
        text, page_count, pdf_warnings = _extract_pdf(raw_bytes)
        raw_metric_text = text
        warnings.extend(pdf_warnings)
    else:
        decoded = _decode_text_bytes(raw_bytes, overrides.get("encoding"))
        raw_metric_text = decoded
        if ext == ".csv" or mime_type == "text/csv":
            text, csv_rows = _format_csv_to_markdown(decoded)
            page_count = max(1, (csv_rows + 24) // 25)
        elif ext == ".json" or mime_type == "application/json":
            text = _format_json_to_text(decoded)
            page_count = max(1, (len(text) + 2499) // 2500)
        else:
            text = decoded
            page_count = max(1, (len(text) + 2499) // 2500)

    if not text.strip():
        if ext == ".pdf":
            text = (
                f"## Scanned PDF Diagnostic ({filename})\n\n"
                f"Zero extractable digital text across {page_count} page(s). Routed to ocr_vlm_route."
            )
            raw_metric_text = text
            warnings.append("PDF contained no extractable text layer; routed to OCR/VLM.")
        else:
            raise ParseFailure(
                code="empty_document",
                message="Document contains no extractable text after decoding.",
                remediation_hint="Replace with a non-empty UTF-8 document or remove from the batch.",
            )

    chars_per_page, table_lines, numeric_ratio, control_ratio, has_scanned_hint = _analyze_layout(
        raw_metric_text, text, ext, page_count
    )

    force_tier = overrides.get("force_tier")
    if force_tier in TIER_COST_PER_PAGE:
        tier = str(force_tier)
        reason = f"Explicit DLQ override force_tier={tier}"
    elif has_scanned_hint or (ext == ".pdf" and chars_per_page < 40) or control_ratio > 0.08:
        tier = "ocr_vlm_route"
        reason = "Low text density, scanned marker, or elevated control-character ratio"
    elif ext == ".csv" or table_lines >= 3 or numeric_ratio > 0.22:
        tier = "table_struct"
        reason = f"Structured table signals ({table_lines} tabular lines, {numeric_ratio:.0%} numeric density)"
    else:
        tier = "fast_text"
        reason = f"Clean digital text ({chars_per_page:.0f} chars/page)"

    vlm_mode = "none"
    if tier == "ocr_vlm_route":
        vlm_result, vlm_status = await _call_gemini_vlm(text, filename, gemini_api_key, gemini_model)
        if vlm_result is not None:
            text = vlm_result.extracted_text
            vlm_mode = "gemini_live"
            warnings.append(
                f"Gemini VLM normalized output (confidence={vlm_result.ocr_confidence:.2f}, tables={vlm_result.detected_tables})."
            )
        else:
            vlm_mode = "deterministic_fallback"
            reason_note = (
                "No live VLM API key configured"
                if vlm_status == "missing_api_key"
                else f"Live VLM call fell back ({vlm_status})"
            )
            warnings.append(f"{reason_note}; deterministic layout diagnostic emitted.")

    parse_cost = round(TIER_COST_PER_PAGE[tier] * page_count, 6)
    baseline_ocr_cost = round(TIER_COST_PER_PAGE["ocr_vlm_route"] * page_count, 6)

    return ParseResult(
        text=text,
        parse_tier=tier,
        page_count=page_count,
        chars_per_page=round(chars_per_page, 1),
        table_lines=table_lines,
        numeric_ratio=round(numeric_ratio, 4),
        parse_cost_usd=parse_cost,
        baseline_ocr_cost_usd=baseline_ocr_cost,
        tier_reason=reason,
        vlm_mode=vlm_mode,
        warnings=warnings,
    )
