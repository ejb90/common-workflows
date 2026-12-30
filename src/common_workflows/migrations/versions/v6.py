"""Mark a task specification as frozen for its claimed attempt."""

from alembic import op

revision = "attempt_binding_6"
down_revision = "iterations_5"


def upgrade() -> None:
    op.execute("ALTER TABLE attempts ADD COLUMN bound INTEGER NOT NULL DEFAULT 0")
    op.execute("ALTER TABLE attempts ADD COLUMN binding TEXT NOT NULL DEFAULT '{}'")
