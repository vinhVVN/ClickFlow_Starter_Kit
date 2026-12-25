"""ETL12-B: select exactly one approved Cosmetics incremental day; never Replay."""
from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAYS = ("2020-02-25", "2020-02-26", "2020-02-27")
NEXT_DAYS = DAYS[1:]
BID = re.compile(r"b_[0-9a-f]{64}\Z")


def validate_ready(marker, day):
    expected = "feb_incremental_" + day[-2:]
    if (marker.get("route") != expected or marker.get("mode") != "incremental"
            or marker.get("range") != [day, day]):
        raise ValueError("Ready marker does not match approved route")
    if not re.fullmatch(r"[0-9a-f]{64}", marker.get("source_file_id") or ""):
        raise ValueError("Missing/invalid raw file identity")
    batches = marker.get("batches")
    if not isinstance(batches, dict) or not batches:
        raise ValueError("Missing batch mapping")
    if any(not BID.fullmatch(k) or type(v) is not int or v <= 0
           for k, v in batches.items()):
        raise ValueError("Invalid batch mapping")
    if marker.get("anchor") not in batches or sum(batches.values()) != marker.get("records"):
        raise ValueError("Invalid route anchor or record count")
    return marker


def select_route(day, gate, read_ready, read_done, read_audit):
    """Pure selection: read_done returns None for absent marker only."""
    if day == "HOLD" or gate in ("", "HOLD"):
        return None
    if day not in NEXT_DAYS or gate != day:
        raise ValueError("Only an exactly released day 26 or 27 is allowed")
    if read_audit() != {"status": "PASS", "scope": "historical"}:
        raise RuntimeError("Historical audit not PASS")
    prior = None
    for preceding in DAYS[:DAYS.index(day)]:
        prior = validate_ready(read_ready(preceding), preceding)
        if read_done(preceding) != prior:
            raise RuntimeError("A preceding incremental route is not complete")
    marker = validate_ready(read_ready(day), day)
    done = read_done(day)
    if done is not None and done != marker:
        raise RuntimeError("Ready/done marker mismatch")
    return {"day": day, "marker": marker, "previous_batches": sorted(prior["batches"]),
            "bronze_silver_done": done is not None}


def load_context(day, require_done=False):
    from orchestration import phase3_cosmetics as phase3

    gate = ROOT / "runtime" / "etl10_release_through.txt"
    release = gate.read_text().strip() if gate.is_file() else "HOLD"
    if day == "HOLD" or release in ("", "HOLD"):
        return None
    # Reject before HDFS calls.
    if day not in NEXT_DAYS or release != day:
        raise ValueError("Day is not exactly released")
    ready, done, _, audit = phase3.paths(phase3.root_uri())

    def uri(base, d):
        return base + "/feb_incremental_" + d[-2:] + ".json"

    def read_done(d):
        p = uri(done, d)
        return phase3.read_json(p) if phase3.exists(p) else None

    context = select_route(
        day, release, lambda d: phase3.read_json(uri(ready, d)), read_done,
        lambda: phase3.read_json(audit + "/historical.json"))
    if require_done and (context is None or not context["bronze_silver_done"]):
        raise RuntimeError("Route not fully committed to Silver")
    return context


def same_route(expected, actual):
    if actual is None or any(expected[k] != actual[k]
                             for k in ("day", "marker", "previous_batches")):
        raise RuntimeError("Route identity or approval changed")
    return actual


def main():
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("--day", required=True, choices=("HOLD", *NEXT_DAYS))
    args = p.parse_args()
    context = load_context(args.day)
    print("ETL12B_DISCOVER " + json.dumps(context, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
