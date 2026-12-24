"""Heading and table-preserving chunker with SHA-256 content hashing."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass

_HEADING_RE = re.compile(r"^(#{1,4})\s+(.+?)\s*$")
_WHITESPACE_RE = re.compile(r"[ \t]+")


@dataclass(frozen=True)
class ChunkDraft:
    chunk_index: int
    section_path: str
    content: str
    chunk_hash: str
    token_count: int
    parse_tier: str


def normalize_text(text: str) -> str:
    cleaned = text.replace("\r\n", "\n").replace("\r", "\n").strip()
    lines = [_WHITESPACE_RE.sub(" ", line).rstrip() for line in cleaned.split("\n")]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()


def estimate_tokens(text: str) -> int:
    words = len(text.split())
    return max(1, round(words * 1.32))


def compute_chunk_hash(content: str, section_path: str) -> str:
    canonical = f"{normalize_text(content)}::{section_path.strip().lower()}"
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _is_table_line(line: str) -> bool:
    stripped = line.strip()
    return stripped.startswith("|") and stripped.endswith("|") and stripped.count("|") >= 2


def chunk_document(
    text: str,
    parse_tier: str,
    max_chunk_chars: int = 900,
) -> list[ChunkDraft]:
    """Split normalized document text by headings and blocks while keeping tables intact."""
    normalized = normalize_text(text)
    if not normalized:
        return []

    sections: list[tuple[str, list[str]]] = []
    heading_stack: list[str] = []
    current_path = "Document Root"
    current_lines: list[str] = []

    for line in normalized.split("\n"):
        match = _HEADING_RE.match(line.strip())
        if match:
            if any(ln.strip() for ln in current_lines):
                sections.append((current_path, current_lines))
                current_lines = []
            level = len(match.group(1))
            title = match.group(2).strip()
            heading_stack = heading_stack[: level - 1]
            heading_stack.append(title)
            current_path = " > ".join(heading_stack)
        else:
            current_lines.append(line)

    if any(ln.strip() for ln in current_lines):
        sections.append((current_path, current_lines))

    if not sections:
        sections = [("Document Root", [normalized])]

    drafts: list[ChunkDraft] = []
    chunk_index = 0

    for section_path, lines in sections:
        # Group lines into paragraphs while preserving full Markdown table blocks
        blocks: list[str] = []
        buf: list[str] = []
        in_table = False

        for line in lines:
            is_tbl = _is_table_line(line)
            if is_tbl:
                if not in_table and buf:
                    block_text = "\n".join(buf).strip()
                    if block_text:
                        blocks.append(block_text)
                    buf = []
                in_table = True
                buf.append(line)
            elif in_table:
                if buf:
                    blocks.append("\n".join(buf).strip())
                    buf = []
                in_table = False
                if line.strip():
                    buf.append(line)
            elif not line.strip():
                if buf:
                    blocks.append("\n".join(buf).strip())
                    buf = []
            else:
                buf.append(line)

        if buf:
            blocks.append("\n".join(buf).strip())

        # Pack consecutive small blocks up to max_chunk_chars without splitting tables
        packed: list[str] = []
        active_parts: list[str] = []
        active_len = 0

        for block in blocks:
            block_is_table = all(_is_table_line(ln) for ln in block.splitlines() if ln.strip())
            if block_is_table:
                if active_parts:
                    packed.append("\n\n".join(active_parts))
                    active_parts = []
                    active_len = 0
                # Split very large tables only on row boundaries, preserving header
                tbl_lines = block.splitlines()
                if len(block) > max_chunk_chars and len(tbl_lines) > 3:
                    header = tbl_lines[:2]
                    chunk_rows: list[str] = list(header)
                    cur_len = sum(len(x) for x in header)
                    for row in tbl_lines[2:]:
                        if len(chunk_rows) > 2 and cur_len + len(row) > max_chunk_chars:
                            packed.append("\n".join(chunk_rows))
                            chunk_rows = list(header) + [row]
                            cur_len = sum(len(x) for x in chunk_rows)
                        else:
                            chunk_rows.append(row)
                            cur_len += len(row)
                    if len(chunk_rows) > 2:
                        packed.append("\n".join(chunk_rows))
                else:
                    packed.append(block)
                continue

            if active_parts and active_len + len(block) + 2 > max_chunk_chars:
                packed.append("\n\n".join(active_parts))
                active_parts = [block]
                active_len = len(block)
            else:
                active_parts.append(block)
                active_len += len(block) + 2

        if active_parts:
            packed.append("\n\n".join(active_parts))

        for content in packed:
            norm_content = normalize_text(content)
            if not norm_content:
                continue
            drafts.append(
                ChunkDraft(
                    chunk_index=chunk_index,
                    section_path=section_path,
                    content=norm_content,
                    chunk_hash=compute_chunk_hash(norm_content, section_path),
                    token_count=estimate_tokens(norm_content),
                    parse_tier=parse_tier,
                )
            )
            chunk_index += 1

    return drafts
