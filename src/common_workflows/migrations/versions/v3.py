"""Supplement events without changing the legacy inspection contract."""

from alembic import op

revision = "diagnostics_3"
down_revision = "slurm_2"


def upgrade() -> None:
    op.execute("ALTER TABLE steps ADD COLUMN cluster TEXT")
    op.execute("""CREATE TABLE event_evidence (
        seq INTEGER PRIMARY KEY REFERENCES events(seq),
        attempt TEXT, previous TEXT, source TEXT NOT NULL, data TEXT NOT NULL)""")
    op.execute("CREATE INDEX evidence_attempt ON event_evidence(attempt,seq)")
    op.execute("""CREATE TABLE observations (
        attempt TEXT NOT NULL, source TEXT NOT NULL, observed_at TEXT NOT NULL,
        last_success TEXT, data TEXT NOT NULL, PRIMARY KEY(attempt,source))""")
