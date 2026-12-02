
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Restricted connection used by the application.
    DATABASE_URL: str = (
        "postgresql+asyncpg://imperion_app:CHANGE_ME@postgres:5432/imperion_leads"
    )

    # Privileged connection used only by Alembic migrations.
    MIGRATION_DATABASE_URL: str = (
        "postgresql+asyncpg://imperion:CHANGE_ME@postgres:5432/imperion_leads"
    )

    REDIS_URL: str = "redis://redis:6379/0"
    MOCK_LLM_URL: str = "http://mock_services:8001/mock-llm/qualify"
    MOCK_CRM_URL: str = "http://mock_services:8001/mock-crm/leads"
    OPENAI_API_KEY: str | None = None


settings = Settings()
