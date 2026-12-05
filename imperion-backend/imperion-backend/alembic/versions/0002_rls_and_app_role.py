"""row-level security, tenant lookup functions and non-bypass application role

Revision ID: 0002
Revises: 0001
"""
from alembic import op

from app.config import settings

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

TENANT_TABLES = ("leads", "lead_notes", "qualification_results", "outbox_events")
DEFINER_FNS = "app_tenant_by_slug(text), app_tenant_by_api_key(text), app_tenant_ids()"
DEFINER = "LANGUAGE sql STABLE SECURITY DEFINER SET search_path = public AS"


def run(*statements: str) -> None:
    # asyncpg executes one statement per call.
    for sql in statements:
        op.execute(sql)


def upgrade() -> None:
    pwd = settings.APP_DB_PASSWORD.replace("'", "''")
    run(
        f"""DO $$ BEGIN
          IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'imperion_app') THEN
            CREATE ROLE imperion_app LOGIN PASSWORD '{pwd}'
              NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
          END IF;
        END $$""",
        "GRANT USAGE ON SCHEMA public TO imperion_app",
        "GRANT SELECT ON tenants TO imperion_app",
        f"GRANT SELECT, INSERT, UPDATE ON {', '.join(TENANT_TABLES)} TO imperion_app",
        # Unset or empty context => NULL => no row matches (deny by default).
        """CREATE FUNCTION app_current_tenant() RETURNS uuid LANGUAGE sql STABLE AS
          $$ SELECT NULLIF(current_setting('app.current_tenant_id', true), '')::uuid $$""",
        # Narrow SECURITY DEFINER lookups used before a tenant context exists.
        f"""CREATE FUNCTION app_tenant_by_slug(p_slug text)
          RETURNS TABLE(id uuid, webhook_secret text) {DEFINER}
          $$ SELECT t.id, t.webhook_secret::text FROM tenants t WHERE t.slug = p_slug $$""",
        f"""CREATE FUNCTION app_tenant_by_api_key(p_hash text) RETURNS uuid {DEFINER}
          $$ SELECT t.id FROM tenants t WHERE t.api_key_hash = p_hash $$""",
        f"""CREATE FUNCTION app_tenant_ids() RETURNS SETOF uuid {DEFINER}
          $$ SELECT t.id FROM tenants t $$""",
        f"REVOKE ALL ON FUNCTION {DEFINER_FNS} FROM PUBLIC",
        f"GRANT EXECUTE ON FUNCTION {DEFINER_FNS} TO imperion_app",
        "ALTER TABLE tenants ENABLE ROW LEVEL SECURITY",
        "ALTER TABLE tenants FORCE ROW LEVEL SECURITY",
        "CREATE POLICY tenant_isolation ON tenants USING (id = app_current_tenant())",
    )
    for t in TENANT_TABLES:
        run(
            f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY",
            f"ALTER TABLE {t} FORCE ROW LEVEL SECURITY",
            f"""CREATE POLICY tenant_isolation ON {t}
              USING (tenant_id = app_current_tenant())
              WITH CHECK (tenant_id = app_current_tenant())""",
        )


def downgrade() -> None:
    for t in ("tenants", *TENANT_TABLES):
        run(f"DROP POLICY IF EXISTS tenant_isolation ON {t}",
            f"ALTER TABLE {t} DISABLE ROW LEVEL SECURITY")
    run(
        f"DROP FUNCTION IF EXISTS {DEFINER_FNS}, app_current_tenant()",
        "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM imperion_app",
        "REVOKE USAGE ON SCHEMA public FROM imperion_app",
    )
