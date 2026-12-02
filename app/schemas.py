
from pydantic import BaseModel, ConfigDict, Field, EmailStr, model_validator


class LeadWebhook(BaseModel):
    model_config = ConfigDict(extra="allow")

    external_lead_id: str = Field(min_length=1, max_length=255)
    name: str = Field(min_length=1, max_length=255)
    email: EmailStr
    company: str = ""
    message: str = ""


class QualificationOutput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    score: int = Field(ge=0, le=100)
    tier: str
    intent_category: str
    reasoning: str = Field(max_length=250)

    @model_validator(mode="after")
    def validate_tier(self):
        if self.tier not in {"HOT", "WARM", "COLD"}:
            raise ValueError("Invalid qualification tier")
        return self
