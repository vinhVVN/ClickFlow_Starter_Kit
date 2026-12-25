"""Replay receipts and guarded Kafka subprocesses. No data access on import."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import date

from orchestration.discover_batch import ROOT, REPLAY, REPLAY_COUNT, load_context, same_route


def expected_scope(cfg):
    root = cfg["storage"]["root"].rstrip("/")
    return {"scope": "feb_replay", "topic": cfg["kafka"]["topic"] + ".replay.feb2020",
            "checkpoint": root + "/checkpoints/replay/feb2020/stream",
            "target": root + "/tables/bronze/events"}


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def check_ack(report, scope):
    require(isinstance(report, dict) and report.get("scope") == scope["scope"]
            and report.get("topic") == scope["topic"] and report.get("phase") == "all"
            and report.get("sent") == report.get("acked") == REPLAY_COUNT,
            "Replay ACK scope/count mismatch")
    offsets = report.get("offset_ranges_inclusive")
    require(isinstance(offsets, dict) and bool(offsets), "Missing Kafka offsets")
    require(all(k.isdigit() and isinstance(v, list) and len(v) == 2
                and all(type(x) is int for x in v) and 0 <= v[0] <= v[1]
                for k, v in offsets.items()), "Invalid Kafka offsets")
    # Inclusive ranges may contain gaps or retried messages. ACK count is
    # authoritative for this producer invocation, not the range width.
    require(sum(v[1]-v[0]+1 for v in offsets.values()) >= REPLAY_COUNT,
            "Kafka offset ranges cannot cover acknowledged events")
    return report


def check_bronze(report, scope):
    require(isinstance(report, dict) and all(report.get(k) == v for k, v in scope.items())
            and report.get("after") == report.get("unique") == report.get("expected_total") == REPLAY_COUNT
            and report.get("manifest_committed") is True and bool(report.get("spark_app_id")),
            "Replay Bronze reconciliation mismatch")
    require(all(type(report.get(k)) is int and report[k] >= 0 for k in ("before", "inserted", "input"))
            and report["before"] + report["inserted"] == REPLAY_COUNT
            and report["inserted"] <= report["input"], "Invalid Bronze reconciliation counts")
    return report


def check_silver(report, marker):
    require(isinstance(report, dict) and report.get("range") == marker["range"]
            and report.get("input") == marker["records"] == REPLAY_COUNT
            and all(type(report.get(k)) is int and report[k] >= 0 for k in
                    ("valid", "rejected", "fact_inserted"))
            and report["valid"] + report["rejected"] == REPLAY_COUNT
            and report["fact_inserted"] <= report["valid"]
            and report.get("coverage") == ["2019-10-01", "2020-03-01"]
            and bool(report.get("spark_app_id")), "Replay Silver reconciliation mismatch")
    return report


def pending_batches(ds, rows):
    """Exact metadata and state; cannot accidentally call bulk_bronze."""
    from common.bronze import IMMUTABLE
    READY = ("SILVER_READY", "PUBLISHED")
    lookup = {r["batch_id"]: r for r in rows}
    require(len(rows) == len(lookup) == len(ds) and
            set(lookup) == {d["batch_id"] for d in ds}, "Missing/duplicate replay manifest")
    pending = []
    for d in ds:
        r = lookup[d["batch_id"]]
        require(all(r[k] == (date.fromisoformat(d[k]) if k == "event_date" and d[k] else d[k])
                    for k in IMMUTABLE), "Immutable replay manifest conflict")
        require(r["status"] in ("BRONZE_READY", *READY), "Kafka has not committed Bronze")
        if r["status"] == "BRONZE_READY":
            pending.append(d)
    return pending


def run_report(command, marker, passed=None, env=None):
    """Stream real child output to Airflow; require both exit zero and explicit evidence."""
    reports = []
    pass_count = 0
    with subprocess.Popen(command, cwd=ROOT, env=env, text=True, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, bufsize=1) as proc:
        for line in proc.stdout:
            print(line, end="", flush=True)
            if line.startswith(marker + " "):
                reports.append(json.loads(line[len(marker)+1:]))
            if passed and line.strip() == passed:
                pass_count += 1
        require(proc.wait() == 0, "Replay child process failed")
    require(len(reports) == 1 and (not passed or pass_count == 1),
            "Missing or ambiguous replay completion marker")
    return reports[0]


def run_replay(step, expected, actual):
    from common.config_loader import load_config
    from orchestration import phase3_cosmetics as phase3

    require(actual["day"] == REPLAY and step in ("produce", "consume", "replay_silver"),
            "Wrong route for replay step")
    cfg = load_config(ROOT / "configs/cluster.yaml")
    scope = expected_scope(cfg)
    ready, done, _, _ = phase3.paths(phase3.root_uri())
    base = ready.rsplit("/", 1)[0] + "/replay"
    marker = actual["marker"]

    def receipt(name, validator):
        path = base + "/" + name + ".json"
        if not phase3.exists(path):
            return None
        stored = phase3.read_json(path)
        require(stored.get("route") == marker, "Replay receipt route changed")
        return validator(stored.get("report"))

    def save(name, report):
        same_route(expected, load_context(REPLAY))
        phase3.put_json_immutable({"route": marker, "report": report}, base + "/" + name + ".json")

    ack = receipt("producer_ack", lambda r: check_ack(r, scope))
    if step == "produce":
        if ack is not None:
            print("REPLAY_PRODUCER_ALREADY_ACKED", flush=True)
            return
        require(not actual["bronze_silver_done"], "Replay done without producer receipt")
        # Read-only preflight: do not send demo events before day 27's Gold is published.
        env = dict(os.environ, CLICKFLOW_ETL12B_STEP="replay_preflight")
        preflight = run_report([sys.executable, "scripts/submit.py", "cluster",
                                 "orchestration/validate_publish.py", "--batch-id", marker["anchor"]],
                                "REPLAY_PREFLIGHT_RESULT", "REPLAY_PREFLIGHT_PASS", env=env)
        require(preflight == {"anchor": marker["anchor"], "coverage": "2020-02-28"},
                "Incorrect replay preflight result")
        same_route(expected, load_context(REPLAY))
        report = run_report([sys.executable, "streaming/producer.py", "--config", "configs/cluster.yaml",
                             "--batch-id", "feb_replay", "--phase", "all"], "ETL13_ACK")
        save("producer_ack", check_ack(report, scope))
        return

    require(ack is not None, "Producer ACK receipt required")
    bronze = receipt("bronze_ready", lambda r: check_bronze(r, scope))
    if step == "consume":
        if bronze is not None:
            print("REPLAY_BRONZE_ALREADY_READY", flush=True)
            return
        require(not actual["bronze_silver_done"], "Replay done without Bronze receipt")
        report = run_report([sys.executable, "scripts/submit.py", "cluster", "--kafka",
                             "streaming/consumer.py", "--batch-id", "feb_replay"],
                            "ETL14_RESULT", "ETL14_PASS")
        save("bronze_ready", check_bronze(report, scope))
        return

    require(bronze is not None, "Verified Kafka Bronze receipt required")
    if actual["bronze_silver_done"]:
        require(receipt("silver_ready", lambda r: check_silver(r, marker)) is not None,
                "Replay done without Silver receipt")
        print("REPLAY_SILVER_ALREADY_READY", flush=True)
        return
    silver = receipt("silver_ready", lambda r: check_silver(r, marker))
    if silver is None:
        report = run_report([sys.executable, "scripts/submit.py", "cluster",
                             "pipelines/silver_events/replay_to_silver.py", "--batch-id", marker["anchor"]],
                            "REPLAY_SILVER_RESULT", "REPLAY_SILVER_PASS")
        save("silver_ready", check_silver(report, marker))
    # Same immutable completion convention as the batch ingestion routes.
    same_route(expected, load_context(REPLAY))
    phase3.put_json_immutable(marker, done + "/feb_replay.json")
    same_route(expected, load_context(REPLAY, require_done=True))
    print("ETL12B_SILVER_READY REPLAY", flush=True)
