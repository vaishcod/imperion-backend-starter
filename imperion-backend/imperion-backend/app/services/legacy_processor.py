"""Legacy webhook processing, refactored in place (audit: ARCHITECTURE.md section 7).

Kept responsibilities: payload parsing, tenant-scoped lead persistence and CRM forwarding.
- Persistence is an atomic INSERT ... ON CONFLICT DO NOTHING inside the caller's
  tenant_session (RLS context), instead of a cross-tenant check-then-insert/overwrite.
- CRM forwarding is no longer done inline in the request: the webhook only persists,
  and forward_to_crm() is called by the outbox dispatcher (app.tasks) with a
  deterministic X-Delivery-ID, a non-blocking httpx client and honest failure reporting.
"""
import ssl
from typing import Any
from uuid import UUID

import certifi
import httpx
from sqlalchemy import or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.models import Lead

TRANSIENT_STATUS = {408, 429, 500, 502, 503, 504}
# Built once: httpx otherwise loads the CA bundle for every client (~300 ms on Windows, per call).
SSL_CONTEXT = ssl.create_default_context(cafile=certifi.where())


def _text(raw: dict[str, Any], key: str, limit: int) -> str:
    return str(raw.get(key) or "").strip()[:limit]


def parse_lead_payload(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ValueError("Payload must be a JSON object")
    fields = {
        "external_lead_id": _text(raw, "external_lead_id", 255),
        "email": _text(raw, "email", 255),
        "name": _text(raw, "name", 255),
        "company": _text(raw, "company", 255),
        "message": _text(raw, "message", 10_000),
        "source": raw.get("source") if isinstance(raw.get("source"), dict) else {},
    }
    if not fields["external_lead_id"] or not fields["email"]:
        raise ValueError("Payload must include external_lead_id and email")
    return fields


async def process_legacy_lead_forward(
    session: AsyncSession,
    tenant_id: UUID,
    raw_payload: dict[str, Any],
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Persist a lead exactly once per (tenant, external_lead_id) or (tenant, idempotency key).

    `session` must come from app.db.tenant_session(tenant_id). Returns created=False for
    duplicates; concurrent duplicates block on the unique index and then see the winner.
    """
    fields = parse_lead_payload(raw_payload)
    stmt = (
        insert(Lead)
        .values(tenant_id=tenant_id, idempotency_key=idempotency_key, raw_payload=raw_payload,
                correlation_id=correlation_id, status="INGESTED", **fields)
        .on_conflict_do_nothing()
        .returning(Lead.id)
    )
    lead_id = (await session.execute(stmt)).scalar()
    created = lead_id is not None
    if not created:
        match = [Lead.external_lead_id == fields["external_lead_id"]]
        if idempotency_key:
            match.append(Lead.idempotency_key == idempotency_key)
        lead_id = (await session.execute(
            select(Lead.id).where(Lead.tenant_id == tenant_id, or_(*match)).limit(1)
        )).scalar_one()
    return {
        "lead_id": str(lead_id),
        "external_lead_id": fields["external_lead_id"],
        "created": created,
        "forwarded": False,  # forwarding is asynchronous via the outbox
    }


async def forward_to_crm(
    url: str, payload: dict[str, Any], delivery_id: UUID, correlation_id: str | None
) -> tuple[bool, bool, str | None]:
    """POST one delivery. Returns (delivered, retryable, error)."""
    headers = {"X-Delivery-ID": str(delivery_id)}
    if correlation_id:
        headers["X-Correlation-ID"] = correlation_id
    try:
        async with httpx.AsyncClient(timeout=settings.CRM_TIMEOUT_SECONDS, verify=SSL_CONTEXT) as client:
            resp = await client.post(url, json=payload, headers=headers)
    except httpx.HTTPError as exc:
        return False, True, f"{type(exc).__name__}: transport error"
    if resp.is_success or resp.status_code == 409:  # 409: CRM already holds this delivery id
        return True, False, None
    return False, resp.status_code in TRANSIENT_STATUS, f"HTTP {resp.status_code}: {resp.text[:200]}"
