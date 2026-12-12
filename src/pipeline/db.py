"""PostgreSQL connection helper shared by the sink and the migration runner."""

from __future__ import annotations

import logging
import time

import psycopg

from pipeline.config import PostgresSettings

log = logging.getLogger(__name__)


def connect(settings: PostgresSettings, timeout_s: float = 120.0) -> psycopg.Connection:
    """Connect with retries (PostgreSQL may still be starting) in autocommit mode.

    Autocommit means every write must be wrapped in ``conn.transaction()``,
    which makes transaction boundaries explicit in the code.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            return psycopg.connect(**settings.connect_kwargs(), autocommit=True, connect_timeout=5)
        except psycopg.OperationalError as exc:
            if time.monotonic() > deadline:
                raise
            log.info("waiting for PostgreSQL at %s:%s (%s)", settings.host, settings.port,
                     str(exc).strip().splitlines()[0] if str(exc).strip() else exc)
            time.sleep(2)
