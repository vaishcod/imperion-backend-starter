import os
from collections import defaultdict
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel

app = FastAPI(title="Imperion Mock External Services", version="0.1.0")

_llm_request_counter = 0
_crm_delivery_attempts: dict[str, int] = {}
_crm_total_attempts = 0
_crm_duplicate_conflicts = 0
# Test observability + deterministic chaos (additions to the supplied mock).
_llm_calls_by_lead: dict[str, int] = defaultdict(int)
_crm_by_delivery: dict[str, dict[str, Any]] = {}
_crm_outage = False
# The supplied "every 7th call is malformed" chaos is opt-in so the default path is deterministic.
MALFORMED_EVERY = int(os.getenv("MOCK_LLM_MALFORMED_EVERY", "0"))


class QualifyRequest(BaseModel):
    lead_id: str | int
    name: str
    company: str
    email: str
    message: str


def _tier(message: str) -> dict[str, Any]:
    text = message.lower()
    if any(w in text for w in ("pricing", "demo", "buy", "urgent", "contract")):
        return {"score": 85, "tier": "HOT", "intent_category": "high_intent_demo",
                "reasoning": "Decision maker requesting immediate pricing and onboarding."}
    if any(w in text for w in ("interested", "evaluating", "next quarter", "learn more")):
        return {"score": 55, "tier": "WARM", "intent_category": "evaluating",
                "reasoning": "Interested but evaluating options on a longer timeline."}
    return {"score": 15, "tier": "COLD", "intent_category": "low_intent",
            "reasoning": "No buying signal in the message."}


@app.post("/mock-llm/qualify")
async def mock_llm_qualify(payload: QualifyRequest) -> Response:
    global _llm_request_counter
    _llm_request_counter += 1
    lead_key = str(payload.lead_id)
    _llm_calls_by_lead[lead_key] += 1
    call = _llm_calls_by_lead[lead_key]
    msg = payload.message

    if "TRIGGER_LLM_503_ONCE" in msg and call == 1:
        return JSONResponse(status_code=503, content={"error": "overloaded"})
    if (
        "TRIGGER_MALFORMED_JSON" in msg
        or ("TRIGGER_MALFORMED_ONCE" in msg and call == 1)
        or (MALFORMED_EVERY and _llm_request_counter % MALFORMED_EVERY == 0)
    ):
        return Response(
            content='{"score": 82, "tier": "HOT", "intent_category": "enterprise',
            media_type="application/json",
            status_code=200,
        )
    if "TRIGGER_SCHEMA_INVALID" in msg:
        return JSONResponse(status_code=200, content={
            "score": 150, "tier": "SCORCHING", "intent_category": "x", "reasoning": "r" * 300})

    return JSONResponse(status_code=200, content=_tier(msg))


@app.get("/mock-llm/stats/{lead_id}")
async def mock_llm_stats(lead_id: str) -> dict[str, int]:
    return {"calls": _llm_calls_by_lead.get(lead_id, 0)}


@app.post("/mock-crm/leads")
async def mock_crm_leads(
    payload: dict[str, Any],
    x_delivery_id: str | None = Header(default=None, alias="X-Delivery-ID"),
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
) -> JSONResponse:
    global _crm_total_attempts, _crm_duplicate_conflicts

    if not x_delivery_id:
        raise HTTPException(status_code=400, detail="X-Delivery-ID header is required")

    record = _crm_by_delivery.setdefault(
        x_delivery_id, {"requests": 0, "synced": 0, "lead_id": payload.get("lead_id"), "correlation_ids": []})
    record["requests"] += 1
    record["correlation_ids"].append(x_correlation_id)
    if _crm_outage:  # forced outage does not advance the per-delivery 503,503,200 sequence
        return JSONResponse(status_code=503, content={"error": "service_unavailable", "outage": True})

    _crm_total_attempts += 1
    attempt = _crm_delivery_attempts.get(x_delivery_id, 0) + 1
    _crm_delivery_attempts[x_delivery_id] = attempt

    if attempt <= 2:
        return JSONResponse(
            status_code=503,
            content={
                "error": "service_unavailable",
                "attempt": attempt,
                "delivery_id": x_delivery_id,
            },
        )

    if attempt == 3:
        record["synced"] += 1
        return JSONResponse(
            status_code=200,
            content={
                "status": "synced",
                "crm_record_id": f"crm_{uuid4().hex[:12]}",
            },
        )

    _crm_duplicate_conflicts += 1
    return JSONResponse(
        status_code=409,
        content={"error": "duplicate_delivery_detected"},
    )


@app.get("/mock-crm/stats")
async def mock_crm_stats() -> dict[str, int]:
    return {
        "total_attempts": _crm_total_attempts,
        "duplicate_conflicts": _crm_duplicate_conflicts,
    }


@app.get("/mock-crm/deliveries/{delivery_id}")
async def mock_crm_delivery(delivery_id: str) -> dict[str, Any]:
    return _crm_by_delivery.get(delivery_id, {"requests": 0, "synced": 0, "correlation_ids": []})


@app.post("/mock-crm/outage")
async def mock_crm_outage(payload: dict[str, bool]) -> dict[str, bool]:
    global _crm_outage
    _crm_outage = bool(payload.get("enabled"))
    return {"enabled": _crm_outage}
