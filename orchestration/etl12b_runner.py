"""Airflow subprocess runner. Must be launched from the installed project root."""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import subprocess
import sys

from orchestration.discover_batch import ROOT, CHOICES, REPLAY, load_context, same_route


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=("discover", "ingest", "produce", "consume", "replay_silver", "business", "ml"))
    parser.add_argument("--day", required=True, choices=CHOICES)
    args = parser.parse_args()
    if args.step == "discover":
        context = load_context(args.day)
        print("ETL12B_DISCOVER " + json.dumps(context, sort_keys=True), flush=True)
        return

    expected = json.loads(os.environ["CLICKFLOW_ETL12B_CONTEXT"])
    if expected["day"] != args.day:
        raise RuntimeError("DAG day/context mismatch")
    # The same lock as phase3, in the actual production root. Airflow writer pool
    # and an operator-approved exclusive window are still required across tasks.
    with (ROOT / "runtime" / "phase3_writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        actual = same_route(expected, load_context(args.day))
        if args.step in ("produce", "consume", "replay_silver"):
            from orchestration.replay_route import run_replay
            run_replay(args.step, expected, actual)
            return
        if args.step == "ingest":
            if args.day == REPLAY:
                raise RuntimeError("Replay must pass Kafka producer and consumer")
            # Day 27 may already be committed but its incremental audit interrupted.
            if not actual["bronze_silver_done"] or args.day == "2020-02-27":
                from orchestration import phase3_cosmetics as phase3
                # Existing release-gated entrypoint, exactly one route per call.
                phase3.next_incremental(phase3.plan(), phase3.root_uri())
            same_route(expected, load_context(args.day, require_done=True))
            print("ETL12B_SILVER_READY " + args.day, flush=True)
            return

        same_route(expected, load_context(args.day, require_done=True))
        env = dict(os.environ, CLICKFLOW_ETL12B_STEP=args.step)
        subprocess.run(
            [sys.executable, "scripts/submit.py", "cluster",
             "orchestration/validate_publish.py", "--batch-id", actual["marker"]["anchor"]],
            cwd=ROOT, env=env, check=True)


if __name__ == "__main__":
    main()
