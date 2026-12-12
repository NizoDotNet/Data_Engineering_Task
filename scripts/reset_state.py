#!/usr/bin/env python
"""Empty the result and state tables so the consumer reprocesses the topic from offset 0.

Stop the consumer first (`docker compose stop consumer`). Because the database,
not Kafka's committed offset, decides where the consumer resumes, emptying
``consumer_offsets`` is enough to make the next start read everything again.
"""

from __future__ import annotations

import sys

from pipeline.config import PostgresSettings
from pipeline.db import connect

TABLES = ("window_aggregates", "late_events", "dead_letters", "consumer_offsets", "entity_watermarks")


def main() -> int:
    with connect(PostgresSettings.from_env()) as conn, conn.transaction():
        conn.execute(f"TRUNCATE {', '.join(TABLES)}")
    print(f"truncated: {', '.join(TABLES)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
