
"""add tenant-scoped webhook idempotency

Revision ID: a7c92e51d604
Revises: 6868a9a5fbb0
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "a7c92e51d604"
down_revision: Union[str, Sequence[str], None] = "6868a9a5fbb0"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "webhook_idempotency",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            nullable=False,
        ),
        sa.Column(
            "tenant_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("tenants.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "idempotency_key",
            sa.String(255),
            nullable=False,
        ),
        sa.Column(
            "request_hash",
            sa.String(64),
            nullable=False,
        ),
        sa.Column(
            "lead_id",
            postgresql.UUID(as_uuid=True),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.UniqueConstraint(
            "tenant_id",
            "idempotency_key",
            name="uq_webhook_idempotency_tenant_key",
        ),
        sa.ForeignKeyConstraint(
            ["tenant_id", "lead_id"],
            ["leads.tenant_id", "leads.id"],
            ondelete="CASCADE",
            name="fk_webhook_idempotency_tenant_lead",
        ),
    )

    op.create_index(
        "ix_webhook_idempotency_created_at",
        "webhook_idempotency",
        ["created_at"],
    )

    op.execute(
        """
        ALTER TABLE webhook_idempotency
        ENABLE ROW LEVEL SECURITY
        """
    )

    op.execute(
        """
        ALTER TABLE webhook_idempotency
        FORCE ROW LEVEL SECURITY
        """
    )

    op.execute(
        """
        CREATE POLICY tenant_isolation_policy
        ON webhook_idempotency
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
    op.execute(
        """
        DROP POLICY IF EXISTS tenant_isolation_policy
        ON webhook_idempotency
        """
    )

    op.drop_index(
        "ix_webhook_idempotency_created_at",
        table_name="webhook_idempotency",
    )

    op.drop_table("webhook_idempotency")
