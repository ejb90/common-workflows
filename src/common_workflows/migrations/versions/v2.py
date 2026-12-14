"""Persist submission-host metadata separately from shared payload files."""

from alembic import op

revision = "slurm_2"
down_revision = "local_1"


def upgrade() -> None:
    op.execute("ALTER TABLE run ADD COLUMN shared_directory TEXT")
    op.execute("ALTER TABLE steps ADD COLUMN backend TEXT NOT NULL DEFAULT 'bash'")
    op.execute("ALTER TABLE steps ADD COLUMN batch_token TEXT")
    op.execute("ALTER TABLE steps ADD COLUMN array_index INTEGER")
    op.execute("ALTER TABLE steps ADD COLUMN job_id TEXT")
    op.execute("ALTER TABLE steps ADD COLUMN scheduler_state TEXT")
    op.execute("CREATE UNIQUE INDEX batch_element ON steps(batch_token, array_index)")
    op.execute("CREATE INDEX scheduler_job ON steps(job_id)")
