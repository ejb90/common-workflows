"""Keep the current occurrence projection and preserve every replaced attempt."""

from alembic import op

revision = "attempts_4"
down_revision = "diagnostics_3"


def upgrade() -> None:
    op.execute("""CREATE TABLE attempts (
        attempt TEXT PRIMARY KEY, address TEXT NOT NULL REFERENCES steps(address),
        number INTEGER NOT NULL, previous TEXT, specification TEXT,
        manual INTEGER NOT NULL DEFAULT 0, ready_at REAL NOT NULL DEFAULT 0,
        sources TEXT NOT NULL DEFAULT '{}', checkpoints TEXT NOT NULL DEFAULT '{}',
        final_row TEXT, UNIQUE(address, number))""")
    op.execute("INSERT INTO attempts(attempt,address,number) SELECT attempt,address,1 FROM steps")
