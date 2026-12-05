"""Configurable LLM adapter with strict structured-output validation."""
import random
from typing import Any, Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field, StrictInt, ValidationError

from app.config import settings
from app.services.legacy_processor import SSL_CONTEXT, TRANSIENT_STATUS

PROMPT = (
    "Qualify this sales lead. Reply with ONLY a JSON object: "
    '{"score": int 0-100, "tier": "HOT"|"WARM"|"COLD", '
    '"intent_category": short string, "reasoning": string <= 250 chars}.'
)


class Qualification(BaseModel):
    model_config = ConfigDict(extra="ignore")

    score: StrictInt = Field(ge=0, le=100)
    tier: Literal["HOT", "WARM", "COLD"]
    intent_category: str = Field(min_length=1, max_length=100)
    reasoning: str = Field(min_length=1, max_length=250)


class TransientLLMError(Exception):
    """429/5xx/timeouts: retried by the Celery task with exponential backoff + jitter."""


class PermanentLLMError(Exception):
    """Non-retryable provider response (e.g. 400/401)."""


def backoff(retries: int) -> float:
    """Exponential backoff with full jitter."""
    return random.uniform(0, min(settings.RETRY_MAX_SECONDS, settings.RETRY_BASE_SECONDS * 2**retries))


def _request(lead: dict[str, Any], correction: str | None) -> tuple[str, dict, dict]:
    content = PROMPT + "\nLead: " + str({k: lead[k] for k in ("name", "company", "email", "message", "source")})
    if correction:
        content += f"\nYour previous reply was invalid ({correction}). Return corrected JSON only."
    if settings.LLM_PROVIDER == "openai":
        body = {"model": settings.LLM_MODEL, "response_format": {"type": "json_object"},
                "messages": [{"role": "user", "content": content}]}
        return settings.LLM_API_URL, body, {"Authorization": f"Bearer {settings.OPENAI_API_KEY}"}
    body = {k: str(lead[k]) for k in ("lead_id", "name", "company", "email", "message")}
    return settings.MOCK_LLM_URL, body | {"correction": correction}, {}


async def _call(lead: dict[str, Any], correction: str | None) -> str:
    url, body, headers = _request(lead, correction)
    try:
        async with httpx.AsyncClient(timeout=settings.LLM_TIMEOUT_SECONDS, verify=SSL_CONTEXT) as client:
            resp = await client.post(url, json=body, headers=headers)
    except httpx.HTTPError as exc:
        raise TransientLLMError(type(exc).__name__) from exc
    if resp.status_code in TRANSIENT_STATUS:
        raise TransientLLMError(f"HTTP {resp.status_code}")
    if not resp.is_success:
        raise PermanentLLMError(f"HTTP {resp.status_code}")
    if settings.LLM_PROVIDER == "openai":
        try:
            return resp.json()["choices"][0]["message"]["content"]
        except (ValueError, KeyError, IndexError, TypeError):
            return resp.text  # validated (and corrected) below like any malformed output
    return resp.text


async def qualify(lead: dict[str, Any]) -> tuple[Qualification | None, str | None, int]:
    """Returns (result, last_error, calls). At most 1 + LLM_MAX_CORRECTIONS calls.

    HTTP 200 is never trusted: every reply is parsed and schema-validated.
    """
    error: str | None = None
    for call in range(1, settings.LLM_MAX_CORRECTIONS + 2):
        raw = await _call(lead, error)
        try:
            return Qualification.model_validate_json(raw), None, call
        except ValidationError as exc:
            error = "; ".join(f"{'.'.join(map(str, e['loc'])) or 'json'}: {e['msg']}" for e in exc.errors())[:500]
    return None, error, call
