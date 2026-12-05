"""Unit tests: pure functions, no services required."""
import hashlib
import hmac
import uuid

import pytest
from pydantic import ValidationError

from app.config import settings
from app.main import valid_signature
from app.services import llm
from app.services.legacy_processor import parse_lead_payload
from app.tasks import delivery_id_for

BODY = b'{"external_lead_id":"x","email":"a@b.test"}'


def test_signature_accepts_hex_and_prefixed_form():
    digest = hmac.new(b"s3cret", BODY, hashlib.sha256).hexdigest()
    assert valid_signature("s3cret", BODY, digest)
    assert valid_signature("s3cret", BODY, f"sha256={digest}")


@pytest.mark.parametrize("header", [None, "", "sha256=00", "not-hex-é"])
def test_signature_rejects_missing_or_wrong(header):
    assert not valid_signature("s3cret", BODY, header)


def test_signature_is_over_raw_bytes():
    digest = hmac.new(b"s3cret", BODY, hashlib.sha256).hexdigest()
    reformatted = b'{"external_lead_id": "x", "email": "a@b.test"}'  # same JSON, different bytes
    assert not valid_signature("s3cret", reformatted, digest)


def test_qualification_schema_accepts_valid():
    q = llm.Qualification.model_validate_json(
        '{"score": 70, "tier": "WARM", "intent_category": "eval", "reasoning": "ok"}')
    assert (q.score, q.tier) == (70, "WARM")


@pytest.mark.parametrize("raw", [
    '{"score": 101, "tier": "HOT", "intent_category": "x", "reasoning": "r"}',
    '{"score": -1, "tier": "HOT", "intent_category": "x", "reasoning": "r"}',
    '{"score": "85", "tier": "HOT", "intent_category": "x", "reasoning": "r"}',
    '{"score": 50, "tier": "LUKEWARM", "intent_category": "x", "reasoning": "r"}',
    '{"score": 50, "tier": "HOT", "intent_category": "x", "reasoning": "' + "r" * 251 + '"}',
    '{"score": 50, "tier": "HOT", "intent_category": "x"}',
    '{"score": 82, "tier": "HOT", "intent_category": "enterprise',
])
def test_qualification_schema_rejects_invalid(raw):
    with pytest.raises(ValidationError):
        llm.Qualification.model_validate_json(raw)


VALID = '{"score": 20, "tier": "COLD", "intent_category": "x", "reasoning": "r"}'


async def test_llm_correction_is_bounded(monkeypatch):
    replies = iter(["{bad", "{bad", "{bad", VALID])
    calls = []

    async def fake_call(lead, correction):
        calls.append(correction)
        return next(replies)

    monkeypatch.setattr(llm, "_call", fake_call)
    result, error, n = await llm.qualify({})
    assert result is None and error and n == 1 + settings.LLM_MAX_CORRECTIONS == len(calls) == 3
    assert calls[0] is None and all(calls[1:])  # corrections carry the validation error


async def test_llm_correction_recovers(monkeypatch):
    replies = iter(["{bad", VALID])

    async def fake_call(lead, correction):
        return next(replies)

    monkeypatch.setattr(llm, "_call", fake_call)
    result, error, n = await llm.qualify({})
    assert result.tier == "COLD" and error is None and n == 2


def test_backoff_is_exponential_with_jitter():
    for n in range(8):
        cap = min(settings.RETRY_MAX_SECONDS, settings.RETRY_BASE_SECONDS * 2**n)
        samples = {llm.backoff(n) for _ in range(50)}
        assert all(0 <= s <= cap for s in samples) and len(samples) > 1


def test_delivery_id_is_deterministic_and_tenant_specific():
    t1, t2, lead = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    assert delivery_id_for(t1, lead) == delivery_id_for(str(t1), str(lead))
    assert delivery_id_for(t1, lead) != delivery_id_for(t2, lead)


def test_parse_lead_payload():
    assert parse_lead_payload({"external_lead_id": " 7 ", "email": "a@b.test"})["external_lead_id"] == "7"
    for bad in ([], {"email": "a@b.test"}, {"external_lead_id": "1"}):
        with pytest.raises(ValueError):
            parse_lead_payload(bad)
