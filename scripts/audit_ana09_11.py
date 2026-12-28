"""Recompute all nine fixture tables in Python, independently of Spark."""
import json
from collections import Counter

from audit_ana05_08 import FIX, ROOT, SPEC, events, expected, groups, ratio
from common.config_loader import load_config


def extended_expected(rows, batch, minimum):
    # ETL04 + E11 fixture only: all four sessions are finalized.
    tables = expected(rows, batch)
    metadata = {r["product_key"]: r for r in tables["silver.dim_products"]}
    baseline = {(r["source_id"], r["session_date"], r["category_code"]): r["conversion_rate"]
                for r in tables["gold.funnel_by_category"]}
    pairs = tables["silver.fact_session_products"]
    for (src, day, key), group in groups(pairs, "source_id", "session_date", "product_key").items():
        dim = metadata[key]
        v = sum(bool(r["view_count"]) for r in group)
        c = sum(r["has_ordered_view_cart"] for r in group)
        p = sum(r["has_ordered_funnel"] for r in group)
        direct = sum(bool(r["purchase_count"]) for r in group) - p
        category = baseline[src, day, dim["category_code"]]
        gap = ratio(p, v) - category if v else None
        tables["gold.product_performance"].append(dict(
            run_id=batch, source_id=src, session_date=day, product_key=key,
            brand=dim["brand"], category_code=dim["category_code"], viewed_pairs=v,
            cart_after_view_pairs=c, purchased_after_cart_pairs=p, direct_purchase_pairs=direct,
            view_to_cart_rate=ratio(c, v), cart_to_purchase_rate=ratio(p, c),
            conversion_rate=ratio(p, v), category_conversion_rate=category,
            conversion_gap=gap, is_low_conversion=v >= minimum and gap < 0))

    steps = Counter()
    for (src, session), group in groups(rows, "source_id", "session_key").items():
        if not session:
            continue
        times = Counter(r["ts"] for r in group)
        ordered = sorted(group, key=lambda r: r["ts"])
        for left, right in zip(ordered, ordered[1:]):
            if times[left["ts"]] == times[right["ts"]] == 1:
                steps[src, left["event_type"], right["event_type"]] += 1
    for (src, left, right), count in steps.items():
        tables["gold.customer_journey"].append(dict(
            run_id=batch, source_id=src, from_event=left, to_event=right, transition_count=count))

    timed = [dict(r, day=str(r["ts"].date()), hour=r["ts"].hour) for r in rows]
    for (src, day, hour, action), group in groups(timed, "source_id", "day", "hour", "event_type").items():
        ids = [r["session_key"] for r in group if r["session_key"]]
        tables["gold.hourly_behavior"].append(dict(
            run_id=batch, source_id=src, event_date=day, hour_of_day=hour, event_type=action,
            event_count=len(group), distinct_sessions=len(set(ids)), missing_session_events=len(group)-len(ids)))
    return tables


def main():
    rows = events(FIX/"multi.csv", "multi_category") + events(FIX/"cosmetics.csv", "cosmetics")
    batch = json.loads((ROOT/"results/etl04/etl04_fixture_sample.json").read_text())["rows"][0]["batch_id"]
    minimum = load_config(ROOT/"configs/local.yaml")["analytics"]["minimum_viewed_pairs"]
    for label in ("initial", "late", "retry"):
        if label == "late":
            rows.extend(events(FIX/"late_multi.csv", "multi_category"))
            batch = "late_test"
        actual = json.loads((ROOT/"results/ana09_11"/(label + ".json")).read_text())
        oracle = extended_expected(rows, batch, minimum)
        if actual.keys() != oracle.keys() or len(oracle) != 9:
            raise AssertionError("Wrong set of snapshot tables")
        for name, records in oracle.items():
            want = sorted(records, key=lambda r: tuple(r[k] for k in SPEC[name]["key"]))
            if actual[name] != want:
                raise AssertionError((label, name, actual[name], want))
            print("PASS", label, name, len(want), "rows", len(SPEC[name]["columns"]), "fields each")


if __name__ == "__main__":
    main()
