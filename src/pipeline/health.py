"""File-based heartbeat used by the Docker healthchecks.

The long-running processes touch a file on every loop iteration. The
healthcheck (``python -m pipeline.health <file> <max_age_s>``) fails when the
file is missing or older than ``max_age_s``, i.e. when the loop is stuck.
"""

from __future__ import annotations

import contextlib
import sys
import time
from pathlib import Path


def beat(path: str) -> None:
    # A failing heartbeat must never crash the pipeline itself.
    with contextlib.suppress(OSError):
        Path(path).write_text(f"{time.time():.3f}\n", encoding="ascii")


def is_fresh(path: str, max_age_seconds: float, now: float | None = None) -> bool:
    try:
        modified = Path(path).stat().st_mtime
    except FileNotFoundError:
        return False
    return ((now if now is not None else time.time()) - modified) <= max_age_seconds


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: python -m pipeline.health <heartbeat-file> <max-age-seconds>")
        return 2
    return 0 if is_fresh(argv[0], float(argv[1])) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
