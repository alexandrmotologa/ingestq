"""Anti-SSRF outbound webhook validator and HMAC-SHA256 dispatcher."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import socket
from typing import Any
from urllib.parse import urlparse

import httpx


def _is_blocked_ip(ip_str: str) -> bool:
    try:
        ip = ipaddress.ip_address(ip_str)
    except ValueError:
        return True
    if (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    ):
        return True
    # Explicit cloud metadata address guard
    if str(ip) in {"169.254.169.254", "100.100.100.200"}:
        return True
    return False


def validate_webhook_url(url: str) -> tuple[bool, str]:
    """Enforce HTTPS-only, no credentials, and non-private DNS-resolved targets."""
    parsed = urlparse(url.strip())
    if parsed.scheme != "https":
        return False, "Webhook URL must use https://"
    if not parsed.hostname:
        return False, "Webhook URL is missing a valid hostname"
    if parsed.username or parsed.password:
        return False, "Webhook URL must not embed credentials"
    hostname = parsed.hostname.lower()
    if hostname in {"localhost", "metadata.google.internal"}:
        return False, "Webhook hostname is blocked by SSRF policy"

    try:
        ipaddress.ip_address(hostname)
        if _is_blocked_ip(hostname):
            return False, "Webhook target IP is blocked by SSRF policy"
        return True, ""
    except ValueError:
        pass

    try:
        infos = socket.getaddrinfo(hostname, parsed.port or 443, type=socket.SOCK_STREAM)
    except socket.gaierror:
        return False, "Webhook hostname could not be resolved"

    if not infos:
        return False, "Webhook hostname returned no DNS records"

    for info in infos:
        addr = info[4][0]
        if _is_blocked_ip(addr):
            return False, f"Webhook resolved to blocked IP range ({addr})"

    return True, ""


def compute_signature(secret: str, body: bytes) -> str:
    mac = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
    return f"sha256={mac}"


async def dispatch_completion_webhook(
    url: str,
    payload: dict[str, Any],
    secret: str,
) -> tuple[bool, str]:
    """Send an HMAC-signed completion webhook without following redirects."""
    allowed, reason = validate_webhook_url(url)
    if not allowed:
        return False, reason

    body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    headers = {"Content-Type": "application/json", "User-Agent": "ingestq-worker/0.1"}
    if secret:
        headers["X-IngestQ-Signature-256"] = compute_signature(secret, body)

    try:
        async with httpx.AsyncClient(
            timeout=5.0,
            follow_redirects=False,
            trust_env=False,
        ) as client:
            resp = await client.post(url, content=body, headers=headers)
            if 200 <= resp.status_code < 300:
                return True, f"Delivered webhook ({resp.status_code})"
            return False, f"Webhook returned HTTP {resp.status_code}"
    except httpx.HTTPError as exc:
        return False, f"Webhook request failed: {exc.__class__.__name__}"
