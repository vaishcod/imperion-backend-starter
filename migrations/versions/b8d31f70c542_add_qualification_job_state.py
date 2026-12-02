
"""add durable qualification job state

Revision ID: b8d31f70c542
Revises: a7c92e51d604
"""

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "b8d31f70c542"
down_revision: Union[str, Sequence[str], None] = "a7c92e51d604"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "leads",
        sa.Column(
            "qualification_status",
            sa.String(30),
            nullable=False,
            server_default="PENDING",
        ),
    )

    op.add_column(
        "leads",
        sa.Column(
            "qualification_locked_until",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )

    op.add_column(
        "leads",
        sa.Column(
            "qualification_attempts",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )

    op.add_column(
        "leads",
        sa.Column(
            "qualification_available_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )

    op.add_column(
        "leads",
        sa.Column(
            "qualification_correlation_id",
            sa.String(100),
            nullable=True,
        ),
    )

    op.create_index(
        "ix_leads_qualification_recovery",
        "leads",
        ["qualification_status", "qualification_available_at"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_leads_qualification_recovery",
        table_name="leads",
    )

    op.drop_column("leads", "qualification_correlation_id")
    op.drop_column("leads", "qualification_available_at")
    op.drop_column("leads", "qualification_attempts")
    op.drop_column("leads", "qualification_locked_until")
    op.drop_column("leads", "qualification_status")
