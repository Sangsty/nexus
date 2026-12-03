"""store task status/type as lowercase values shared with the workers

Revision ID: 0003_enum_values
Revises: 0002_processed_events
Create Date: 2026-12-03

Before this, SQLAlchemy stored enum member names ("PENDING") while the Go and Python workers
wrote values ("extracted", "completed") with raw SQL, so the gateway could not read tasks the
workers had touched. Lowercasing the names yields exactly the values for every member.
"""

from alembic import op

revision = "0003_enum_values"
down_revision = "0002_processed_events"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("UPDATE tasks SET status = lower(status), type = lower(type)")


def downgrade() -> None:
    op.execute("UPDATE tasks SET status = upper(status), type = upper(type)")
