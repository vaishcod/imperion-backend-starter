
import pytest
from pydantic import ValidationError

from app.schemas import QualificationOutput, LeadWebhook


def test_valid_lead_payload():
    payload = LeadWebhook(
        external_lead_id="TEST-001",
        name="Rahul Sharma",
        email="rahul@example.com",
        company="Demo Company",
        message="Interested in pricing",
    )

    assert payload.external_lead_id == "TEST-001"
    assert payload.name == "Rahul Sharma"


def test_invalid_email_rejected():
    with pytest.raises(ValidationError):
        LeadWebhook(
            external_lead_id="TEST-002",
            name="Rahul",
            email="not-an-email",
        )


def test_valid_qualification():
    result = QualificationOutput(
        score=85,
        tier="HOT",
        intent_category="high_intent",
        reasoning="Interested in immediate pricing",
    )

    assert result.score == 85
    assert result.tier == "HOT"


def test_score_above_100_rejected():
    with pytest.raises(ValidationError):
        QualificationOutput(
            score=120,
            tier="HOT",
            intent_category="high_intent",
            reasoning="Invalid score",
        )


def test_invalid_tier_rejected():
    with pytest.raises(ValidationError):
        QualificationOutput(
            score=50,
            tier="INVALID",
            intent_category="general",
            reasoning="Invalid tier",
        )


def test_reasoning_over_250_characters_rejected():
    with pytest.raises(ValidationError):
        QualificationOutput(
            score=50,
            tier="WARM",
            intent_category="general",
            reasoning="x" * 251,
        )
