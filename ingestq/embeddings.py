"""Deterministic local 384-dim embeddings with zero mandatory external API cost."""

from __future__ import annotations

import hashlib
import math
import re

from ingestq.config import EMBEDDING_DIM

_TOKEN_RE = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]{1,}")
_STOPWORDS = frozenset(
    {
        "the",
        "and",
        "for",
        "that",
        "with",
        "this",
        "from",
        "are",
        "was",
        "were",
        "will",
        "shall",
        "must",
        "into",
        "over",
        "under",
        "have",
        "has",
        "had",
        "not",
        "but",
        "all",
        "any",
        "can",
        "may",
        "our",
        "your",
        "their",
    }
)


def tokenize(text: str) -> list[str]:
    return [t.lower() for t in _TOKEN_RE.findall(text) if t.lower() not in _STOPWORDS]


def _hash_feature(feature: str) -> tuple[int, float]:
    digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
    bucket = int.from_bytes(digest[:4], "little") % EMBEDDING_DIM
    sign = 1.0 if (digest[4] & 1) == 0 else -1.0
    return bucket, sign


def embed_text(text: str) -> list[float]:
    """Compute a unit-normalized 384-dimensional vector using signed feature hashing."""
    vec = [0.0] * EMBEDDING_DIM
    tokens = tokenize(text)
    if not tokens:
        vec[0] = 1.0
        return vec

    for idx, tok in enumerate(tokens):
        b, s = _hash_feature(f"w:{tok}")
        vec[b] += s * 1.4
        if len(tok) >= 4:
            for i in range(0, min(len(tok) - 2, 10)):
                cb, cs = _hash_feature(f"c:{tok[i:i+3]}")
                vec[cb] += cs * 0.35
        if idx + 1 < len(tokens):
            bb, bs = _hash_feature(f"b:{tok}_{tokens[idx + 1]}")
            vec[bb] += bs * 0.9

    norm = math.sqrt(sum(v * v for v in vec))
    if norm == 0.0:
        vec[0] = 1.0
        return vec
    return [round(v / norm, 6) for v in vec]


def cosine_similarity(a: list[float], b: list[float]) -> float:
    if not a or not b or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b, strict=False))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        return 0.0
    return max(0.0, min(1.0, dot / (na * nb)))


def format_pgvector(vec: list[float]) -> str:
    return "[" + ",".join(f"{v:.6f}" for v in vec) + "]"


def parse_pgvector(raw: str | list[float]) -> list[float]:
    if isinstance(raw, list):
        return [float(x) for x in raw]
    cleaned = raw.strip().lstrip("[").rstrip("]")
    if not cleaned:
        return [0.0] * EMBEDDING_DIM
    return [float(x) for x in cleaned.split(",")]
