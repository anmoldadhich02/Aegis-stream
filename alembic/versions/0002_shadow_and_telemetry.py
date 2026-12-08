"""Add shadow_predictions table and model_version column on decisions.

Revision ID: 0002_shadow_and_telemetry
Revises: 0001_initial_schema
Create Date: 2026-12-08
"""
from alembic import op
import sqlalchemy as sa

revision = "0002_shadow_and_telemetry"
down_revision = "0001_initial_schema"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("decisions", sa.Column("model_version", sa.String(length=128), nullable=True))
    op.create_table(
        "shadow_predictions",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("event_id", sa.String(length=36), nullable=False),
        sa.Column("model_version", sa.String(length=128), nullable=False),
        sa.Column("feature_version", sa.String(length=64), nullable=False),
        sa.Column("feature_status", sa.String(length=32), nullable=False),
        sa.Column("shadow_action", sa.String(length=16), nullable=False),
        sa.Column("shadow_score", sa.Float(), nullable=True),
        sa.Column("live_action", sa.String(length=16), nullable=False),
        sa.Column("agreed", sa.Boolean(), nullable=False),
        sa.Column("fallback_or_error", sa.Boolean(), nullable=False),
        sa.Column("error_detail", sa.Text(), nullable=True),
        sa.Column("shadow_latency_ms", sa.Float(), nullable=False),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["event_id"], ["transactions.event_id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("event_id", "model_version", name="uq_shadow_event_model"),
    )
    op.create_index("ix_shadow_predictions_event_id", "shadow_predictions", ["event_id"])
    op.create_index("ix_shadow_predictions_recorded_at", "shadow_predictions", ["recorded_at"])


def downgrade() -> None:
    op.drop_index("ix_shadow_predictions_recorded_at", table_name="shadow_predictions")
    op.drop_index("ix_shadow_predictions_event_id", table_name="shadow_predictions")
    op.drop_table("shadow_predictions")
    op.drop_column("decisions", "model_version")
