
"""enable tenant row level security

Revision ID: 6868a9a5fbb0
Revises: 4541fab9e87c
"""

from typing import Sequence, Union

from alembic import op

revision: str = "6868a9a5fbb0"
down_revision: Union[str, Sequence[str], None] = "4541fab9e87c"
branch_labels = None
depends_on = None


TENANT_TABLES = [
    "leads",
    "lead_notes",
    "outbox_events",
    "qualification_results",
    "delivery_attempts",
]


def upgrade() -> None:
    for table in TENANT_TABLES:
        op.execute(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY")

        op.execute(
            f"""
            CREATE POLICY tenant_isolation_policy
            ON {table}
            USING (
                tenant_id = NULLIF(
                    current_setting('app.current_tenant_id', true),
                    ''
                )::uuid
            )
            WITH CHECK (
                tenant_id = NULLIF(
                    current_setting('app.current_tenant_id', true),
                    ''
                )::uuid
            )
            """
        )


def downgrade() -> None:
    for table in reversed(TENANT_TABLES):
        op.execute(
            f"DROP POLICY IF EXISTS tenant_isolation_policy ON {table}"
        )
        op.execute(
            f"ALTER TABLE {table} NO FORCE ROW LEVEL SECURITY"
        )
        op.execute(
            f"ALTER TABLE {table} DISABLE ROW LEVEL SECURITY"
        )
