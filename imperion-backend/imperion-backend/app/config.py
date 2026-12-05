from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Application identity: non-superuser role without BYPASSRLS.
    DATABASE_URL: str = (
        "postgresql+asyncpg://imperion_app:imperion_app_secret@postgres:5432/imperion_leads"
    )
    # Schema owner, used only by Alembic, seeding and test fixtures.
    MIGRATION_DATABASE_URL: str = (
        "postgresql+asyncpg://imperion:imperion_secret@postgres:5432/imperion_leads"
    )
    APP_DB_PASSWORD: str = "imperion_app_secret"
    DB_NULLPOOL: bool = False  # True in Celery processes (one event loop per task)

    REDIS_URL: str = "redis://redis:6379/0"
    MOCK_LLM_URL: str = "http://mock_services:8001/mock-llm/qualify"
    MOCK_CRM_URL: str = "http://mock_services:8001/mock-crm/leads"

    # LLM adapter: "mock" (offline, deterministic) or "openai" (any OpenAI-compatible API).
    LLM_PROVIDER: str = "mock"
    OPENAI_API_KEY: str | None = None
    LLM_API_URL: str = "https://api.openai.com/v1/chat/completions"
    LLM_MODEL: str = "gpt-4o-mini"
    LLM_TIMEOUT_SECONDS: float = 10.0
    LLM_MAX_CORRECTIONS: int = 2
    LLM_MAX_RETRIES: int = 5

    CRM_TIMEOUT_SECONDS: float = 5.0
    CRM_MAX_ATTEMPTS: int = 5
    CRM_LEASE_SECONDS: int = 30

    RETRY_BASE_SECONDS: float = 0.5
    RETRY_MAX_SECONDS: float = 60.0
    RECONCILE_INTERVAL_SECONDS: float = 30.0
    DISPATCH_SLA_SECONDS: int = 60

    DEMO_TENANT_SLUG: str = "acme"
    DEMO_WEBHOOK_SECRET: str = "local-dev-webhook-secret"
    DEMO_API_KEY: str = "local-dev-api-key"


settings = Settings()
