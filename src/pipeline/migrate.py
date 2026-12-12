"""Minimal forward-only migration runner.

Applies ``migrations/NNN_*.sql`` in file-name order. Each file runs in its own
transaction together with its row in ``schema_migrations``, guarded by an
advisory lock so two runners can never apply the same migration twice.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

import psycopg

from pipeline.config import PostgresSettings, env_str
from pipeline.db import connect

log = logging.getLogger("migrate")
_LOCK_ID = 727_001


def apply_migrations(conn: psycopg.Connection, directory: Path) -> list[str]:
    files = sorted(directory.glob("*.sql"))
    if not files:
        raise FileNotFoundError(f"no migrations found in {directory}")
    applied_now: list[str] = []
    with conn.transaction():
        conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " version TEXT PRIMARY KEY,"
            " applied_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        )
    for path in files:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s)", (_LOCK_ID,))
            done = conn.execute(
                "SELECT 1 FROM schema_migrations WHERE version = %s", (path.name,)
            ).fetchone()
            if done:
                continue
            conn.execute(path.read_text(encoding="utf-8"))
            conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (path.name,))
            applied_now.append(path.name)
            log.info("applied %s", path.name)
    return applied_now


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    directory = Path(env_str("MIGRATIONS_DIR", "migrations"))
    with connect(PostgresSettings.from_env()) as conn:
        applied = apply_migrations(conn, directory)
    log.info("database is up to date (%d migration(s) applied now)", len(applied))
    return 0


if __name__ == "__main__":
    sys.exit(main())
