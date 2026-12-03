
import logging
from typing import Any

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("mock_services")

app = FastAPI(title="Imperion Mock External Services", version="1.0.0")

# In-memory store for deterministic mock CRM idempotency.
processed_deliveries: dict[str, dict[str, Any]] = {}


class QualificationRequest(BaseModel):
    lead_id: str
    name: str
    email: str
    company: str = ""
    message: str = ""
    correction_attempt: int = 0


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.post("/mock-llm/qualify")
async def mock_qualify(payload: QualificationRequest):
    message = payload.message.lower()

    hot_words = ("urgent", "pricing", "purchase", "buy", "demo", "enterprise")
    warm_words = ("interested", "information", "details", "contact")

    if any(word in message for word in hot_words):
        score, tier = 90, "HOT"
        intent = "PURCHASE"
        reasoning = "Strong buying intent detected in the lead message."
    elif any(word in message for word in warm_words):
        score, tier = 65, "WARM"
        intent = "RESEARCH"
        reasoning = "The lead has expressed interest and is seeking information."
    else:
        score, tier = 30, "COLD"
        intent = "GENERAL_INQUIRY"
        reasoning = "No strong purchase intent was identified."

    return {
        "score": score,
        "tier": tier,
        "intent_category": intent,
        "reasoning": reasoning,
    }


@app.post("/mock-crm/leads")
async def mock_crm(
    payload: dict[str, Any],
    x_delivery_id: str = Header(..., alias="X-Delivery-ID"),
):
    if not x_delivery_id.strip():
        raise HTTPException(status_code=400, detail="Missing delivery ID")

    if x_delivery_id in processed_deliveries:
        return {
            "status": "duplicate",
            "delivery_id": x_delivery_id,
        }

    processed_deliveries[x_delivery_id] = payload

    logger.info(
        "mock_crm_delivery_accepted",
        extra={"delivery_id": x_delivery_id},
    )

    return {
        "status": "accepted",
        "delivery_id": x_delivery_id,
    }


@app.get("/metrics")
async def metrics():
    return {
        "crm_deliveries_received": len(processed_deliveries),
    }
