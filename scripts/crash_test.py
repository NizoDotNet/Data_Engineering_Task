#!/usr/bin/env python
"""Kill-and-restart test for the safe sink (runs on the host, needs only Docker).

1. Start from an empty stack and preload the whole replay file into Kafka.
2. Run the consumer several times with CRASH_AFTER_BATCHES=n: each run exits
   hard right after a database commit and *before* the Kafka offset commit,
   the exact failure from design question 2.
3. Let a normal consumer finish, run the Pandas verification, and record the
   table fingerprint.
4. Empty the tables, reprocess everything once without any crash, verify again.
5. Both fingerprints must be identical.

WARNING: step 1 runs `docker compose down -v`, which deletes the stack's volumes.

Usage: python scripts/crash_test.py --yes [--crashes 3,5,4]
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys


def compose(*args: str, check: bool = True, capture: bool = False,
            env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", *args]
    if env:
        # `docker compose run -e KEY=VALUE` overrides the service environment.
        run_index = cmd.index("run") + 1
        for key, value in env.items():
            cmd[run_index:run_index] = ["-e", f"{key}={value}"]
    print("$", " ".join(cmd), flush=True)
    result = subprocess.run(cmd, text=True, capture_output=capture, check=False)
    if capture:
        sys.stdout.write(result.stdout)
        sys.stderr.write(result.stderr)
    if check and result.returncode != 0:
        raise SystemExit(f"command failed with exit code {result.returncode}: {' '.join(cmd)}")
    return result


def db_offset_total() -> int:
    out = compose("exec", "-T", "postgres", "sh", "-c",
                  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc '
                  '"SELECT COALESCE(SUM(next_offset),0) FROM consumer_offsets"',
                  capture=True).stdout
    return int(out.strip() or 0)


def kafka_committed_total(group: str) -> int:
    out = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                  "--bootstrap-server", "localhost:9092", "--describe", "--group", group,
                  capture=True, check=False).stdout
    total = 0
    for line in out.splitlines():
        parts = line.split()
        # GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...
        if len(parts) >= 4 and parts[0] == group and parts[3].isdigit():
            total += int(parts[3])
    return total


def verify() -> str:
    result = compose("run", "--rm", "verify", capture=True, check=False)
    match = re.search(r"fingerprint: ([0-9a-f]{64})", result.stdout)
    if result.returncode != 0 or "VERIFICATION PASSED" not in result.stdout or not match:
        raise SystemExit("verification failed")
    return match.group(1)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--yes", action="store_true", help="confirm `docker compose down -v`")
    parser.add_argument("--crashes", default="3,5,4",
                        help="batches to process before each simulated crash")
    parser.add_argument("--group", default="window-aggregator")
    args = parser.parse_args()
    if not args.yes:
        parser.error("this test deletes the stack's volumes; pass --yes to confirm")

    compose("down", "-v", "--remove-orphans")
    compose("build")
    compose("up", "-d", "--wait", "postgres", "kafka")
    compose("run", "--rm", "migrate")
    compose("run", "--rm", "producer", env={"REPLAY_SPEED": "0"})

    for n in (int(x) for x in args.crashes.split(",")):
        result = compose("run", "--rm", "consumer", check=False,
                         env={"CRASH_AFTER_BATCHES": str(n), "CONSUMER_BATCH_SIZE": "500"})
        if result.returncode != 137:
            raise SystemExit(f"expected the consumer to crash with 137, got {result.returncode}")
        db, kafka = db_offset_total(), kafka_committed_total(args.group)
        print(f"after crash: database offsets cover {db} records, Kafka committed offsets {kafka} "
              f"-> the last batch is in PostgreSQL but Kafka does not know it", flush=True)

    compose("up", "-d", "consumer")
    with_crashes = verify()

    compose("stop", "consumer")
    compose("run", "--rm", "verify", "python", "scripts/reset_state.py")
    compose("up", "-d", "consumer")
    clean_run = verify()

    print(f"fingerprint with crashes : {with_crashes}")
    print(f"fingerprint clean rerun  : {clean_run}")
    if with_crashes != clean_run:
        print("CRASH TEST FAILED: tables differ")
        return 1
    print("CRASH TEST PASSED: identical tables after crashes, restarts and a full reprocess")
    return 0


if __name__ == "__main__":
    sys.exit(main())
