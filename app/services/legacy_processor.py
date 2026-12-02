
import logging
from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import set_tenant_context
from app.models import Lead, Tenant

logger = logging.getLogger(__name__)


async def process_legacy_lead_forward(
    session: AsyncSession,
    tenant_id: UUID,
    raw_payload: dict[str, Any],
    correlation_id: str | None = None,
) -> dict[str, Any]:
    """
    Safely persist a legacy lead using tenant isolation.

    CRM delivery is deliberately delegated to the standard
    qualification and transactional outbox workflow.

    The caller owns the transaction and must commit it before
    scheduling the qualification task.
    """
    external_lead_id = str(
        raw_payload.get("external_lead_id", "")
    ).strip()

    email = str(raw_payload.get("email", "")).strip()

    name = str(raw_payload.get("name", "")).strip()
    company = str(raw_payload.get("company", "")).strip()
    message = str(raw_payload.get("message", "")).strip()

    if not external_lead_id or not email:
        raise ValueError(
            "Payload must include external_lead_id and email"
        )

    if len(external_lead_id) > 255:
        raise ValueError("external_lead_id exceeds 255 characters")

    if len(email) > 255:
        raise ValueError("email exceeds 255 characters")

    if len(name) > 255:
        raise ValueError("name exceeds 255 characters")

    # Tenant lookup is allowed before applying tenant RLS context.
    tenant = await session.scalar(
        select(Tenant).where(Tenant.id == tenant_id)
    )

    if tenant is None:
        raise ValueError(f"Unknown tenant: {tenant_id}")

    if not tenant.is_active:
        raise ValueError("Tenant is inactive")

    # Apply transaction-scoped tenant isolation.
    await set_tenant_context(session, tenant_id)

    # Always scope the lead lookup to the current tenant.
    lead = await session.scalar(
        select(Lead).where(
            Lead.tenant_id == tenant_id,
            Lead.external_lead_id == external_lead_id,
        )
    )

    created = lead is None

    if created:
        lead = Lead(
            tenant_id=tenant_id,
            external_lead_id=external_lead_id,
            name=name or "Unknown",
            company=company,
            email=email,
            message=message,
            raw_payload=dict(raw_payload),
            status="INGESTED",
        )
        session.add(lead)

    else:
        lead.name = name or lead.name
        lead.company = company
        lead.email = email
        lead.message = message
        lead.raw_payload = dict(raw_payload)

    # Flush assigns generated IDs without committing the caller's
    # transaction.
    await session.flush()

    logger.info(
        "Legacy lead persisted",
        extra={
            "tenant_id": str(tenant_id),
            "lead_id": str(lead.id),
            "external_lead_id": external_lead_id,
            "correlation_id": correlation_id,
            "created": created,
        },
    )

    return {
        "lead_id": str(lead.id),
        "external_lead_id": external_lead_id,
        "tenant_id": str(tenant_id),
        "created": created,
        "forwarded": False,
        "delivery_status": "NOT_DISPATCHED",
        "delivery_note": (
            "CRM delivery must use the standard qualification "
            "and transactional outbox workflow after commit."
        ),
    }
