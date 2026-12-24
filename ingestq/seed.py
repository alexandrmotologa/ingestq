"""Realistic mixed enterprise upload batch fixtures for ingestq."""

from __future__ import annotations

import base64
from dataclasses import dataclass


@dataclass(frozen=True)
class SeedDocument:
    doc_id: str
    filename: str
    mime_type: str
    raw_bytes: bytes
    version: int
    priority: int
    fault_mode: str | None = None

    @property
    def content_b64(self) -> str:
        return base64.b64encode(self.raw_bytes).decode("ascii")


_POLICY_V1 = """# Security Incident Response Policy

## Severity Classification
Severity 1 incidents involve active customer data exposure, production database compromise, or complete regional outage affecting SLA commitments. On-call engineering must acknowledge PagerDuty alerts within 15 minutes and open a dedicated incident bridge.

## Credential Rotation
All API tokens, signing secrets, and database service credentials must rotate every 90 days. Emergency revocation removes compromised tokens across API gateways within 5 minutes and invalidates active session caches.

## Post-Incident Review
Teams publish a blameless post-incident review within 72 hours of resolution. Each review tracks root cause, detection latency, customer impact window, and concrete remediation tickets with assigned owners.
"""

_POLICY_V2 = """# Security Incident Response Policy

## Severity Classification
Severity 1 incidents involve active customer data exposure, production database compromise, or complete regional outage affecting SLA commitments. On-call engineering must acknowledge PagerDuty alerts within 15 minutes and open a dedicated incident bridge.

## Credential Rotation
All API tokens, signing secrets, and database service credentials must rotate every 90 days. Emergency revocation removes compromised tokens across API gateways within 5 minutes and invalidates active session caches.

## Post-Incident Review
Teams publish a blameless post-incident review within 48 hours of resolution (updated from 72 hours). Every remediation ticket must link to a regression test or automated monitoring alert before closure.
"""

_SLA_CSV = """region,tier,uptime_pct,p99_latency_ms,credit_pct,support_response_min
eu-central-1,enterprise,99.99,120,25.0,15
us-east-1,enterprise,99.99,110,25.0,15
ap-south-1,business,99.95,210,10.0,60
eu-west-1,business,99.95,185,10.0,60
us-west-2,standard,99.90,320,5.0,240
eu-central-1,enterprise_dr,99.99,145,25.0,15
us-east-1,enterprise_dr,99.99,130,25.0,15
"""

_SCANNED_STUB = """[SCANNED IMAGE - OCR REQUIRED - dpi=300 - scan_id: VND-2026-0412]
## Vendor Addendum Exhibit B
Signature block detected on page 1. Low digital text layer density.
Counterparty: Northstar Logistics GmbH
Effective Term: 2026-07-01 through 2028-06-30
"""

_LEGACY_LATIN1_BYTES = (
    "# Legacy Payroll Export\n\n"
    "## Regional Cost Center\n"
    "Cost center Z\xfcrich \xa314,250.00 settled for Q4 maintenance.\n"
    "Reconciliation reference: Caf\xe9-Ops-8841 approved by Finance.\n"
).encode("latin-1")

_COMPLIANCE_BRIEF = """# SOC 2 Evidence Collection Brief

## Access Review Cadence
Production database role grants and IAM group memberships are reviewed quarterly by engineering leads. Orphaned accounts without SSO login activity for 60 days are disabled automatically.

## Audit Log Retention
Immutable application and queue event logs are retained for 365 days in append-only storage with SHA-256 integrity checks. Deletion requests propagate tombstones to downstream search indices immediately.
"""


def build_seed_batch(include_v2_update: bool = True) -> list[SeedDocument]:
    docs = [
        SeedDocument(
            doc_id="sec-incident-policy",
            filename="security-incident-policy.md",
            mime_type="text/markdown",
            raw_bytes=_POLICY_V1.encode("utf-8"),
            version=1,
            priority=80,
        ),
        SeedDocument(
            doc_id="cloud-sla-matrix",
            filename="cloud-sla-matrix.csv",
            mime_type="text/csv",
            raw_bytes=_SLA_CSV.encode("utf-8"),
            version=1,
            priority=75,
        ),
        SeedDocument(
            doc_id="vendor-addendum-scan",
            filename="scanned-vendor-addendum.txt",
            mime_type="text/plain",
            raw_bytes=_SCANNED_STUB.encode("utf-8"),
            version=1,
            priority=70,
        ),
        SeedDocument(
            doc_id="legacy-payroll-export",
            filename="legacy-payroll-export.txt",
            mime_type="text/plain",
            raw_bytes=_LEGACY_LATIN1_BYTES,
            version=1,
            priority=60,
        ),
        SeedDocument(
            doc_id="soc2-evidence-brief",
            filename="rate-limited-compliance-brief.md",
            mime_type="text/markdown",
            raw_bytes=_COMPLIANCE_BRIEF.encode("utf-8"),
            version=1,
            priority=55,
            fault_mode="rate_limit_429",
        ),
    ]
    if include_v2_update:
        docs.append(
            SeedDocument(
                doc_id="sec-incident-policy",
                filename="security-incident-policy.md",
                mime_type="text/markdown",
                raw_bytes=_POLICY_V2.encode("utf-8"),
                version=2,
                priority=50,
            )
        )
    return docs
