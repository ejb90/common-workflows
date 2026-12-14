"""One database per local run. An occurrence has one initial attempt."""

from alembic import op

revision = "local_1"
down_revision = None


def upgrade() -> None:
    op.execute("""CREATE TABLE run (
        id TEXT PRIMARY KEY, status TEXT NOT NULL, snapshot TEXT NOT NULL, digest TEXT NOT NULL,
        stop_after TEXT, prior TEXT)""")
    op.execute("""CREATE TABLE steps (
        address TEXT PRIMARY KEY, ordinal INTEGER UNIQUE NOT NULL, id TEXT UNIQUE NOT NULL,
        attempt TEXT UNIQUE NOT NULL, state TEXT NOT NULL, started_ns INTEGER NOT NULL DEFAULT 0,
        inputs TEXT, outputs TEXT, exit_code INTEGER, detail TEXT, pid INTEGER, reused INTEGER DEFAULT 0)""")
    op.execute("CREATE INDEX step_state ON steps(state, ordinal)")
    op.execute("""CREATE TABLE events (
        seq INTEGER PRIMARY KEY, timestamp TEXT DEFAULT CURRENT_TIMESTAMP,
        address TEXT, state TEXT NOT NULL, detail TEXT)""")
