"""Journal bounded local iterator expansions alongside ordinary occurrences."""

from alembic import op

revision = "iterations_5"
down_revision = "attempts_4"


def upgrade() -> None:
    op.execute("""CREATE TABLE iterations (
        parent TEXT NOT NULL REFERENCES steps(address),
        evaluation INTEGER NOT NULL CHECK(evaluation > 0),
        version INTEGER NOT NULL DEFAULT 1,
        candidate TEXT NOT NULL, body TEXT NOT NULL, producer TEXT NOT NULL,
        attempt TEXT, sha256 TEXT, measurements TEXT, state TEXT,
        decision TEXT NOT NULL DEFAULT 'pending', detail TEXT,
        PRIMARY KEY(parent, evaluation))""")
    op.execute("""CREATE UNIQUE INDEX open_iteration ON iterations(parent)
        WHERE decision='pending'""")
