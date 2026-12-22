"""Pure resume planning and exact reconciliation guards (no Spark dependencies)."""

def make_schedule(descriptors, old, ready, max_chunks):
    """Group homogeneous states; preserve descriptor order within each path."""
    if max_chunks < 1 or max_chunks > 12:
        raise ValueError("Group size must be 1–12")
    ids = [d["batch_id"] for d in descriptors]
    if len(ids) != len(set(ids)):
        raise ValueError("Duplicate descriptors")
    if not set(old).issubset(ids):
        raise ValueError("Unexpected manifest outside route")
    skipped = []
    paths = {k: [] for k in ("bronze-ready", "strict-retry", "fresh")}
    for d in descriptors:
        bid = d["batch_id"]
        if bid not in old:
            paths["fresh"].append(d)
        elif old[bid]["status"] in ready:
            skipped.append(d)
        elif old[bid]["status"] == "BRONZE_READY":
            paths["bronze-ready"].append(d)
        else:
            paths["strict-retry"].append(d)
    groups = [(p, batches[i:i+max_chunks]) for p, batches in paths.items()
              for i in range(0, len(batches), max_chunks)]
    return skipped, groups


def exact_stats_ok(rows, expected):
    """Every output group exists exactly once, with exact payload and cardinality."""
    wanted = {k: int(n) for k, n in expected.items() if n}
    actual = {}
    for key, n, bad in rows:
        if key in actual or bad != 0 or n <= 0:
            return False
        actual[key] = n
    return actual == wanted


def matched_counts(rows, expected, scoped):
    """Left join emits at least one row per expected row.
    A target match must be exact; duplicate matches inflate count.
    Equality of matched and scoped cardinality proves no extra scoped rows.
    """
    wanted = {k: int(n) for k, n in expected.items() if n}
    actual = {}
    matched = {}
    for key, n, found, bad in rows:
        if key in actual or n <= 0 or bad or not 0 <= found <= n:
            raise ValueError("Existing target duplicate, conflict or invalid match")
        actual[key] = n
        if found:
            matched[key] = found
    if actual != wanted:
        raise ValueError("Existing target join cardinality mismatch")
    if matched != {k: int(n) for k, n in scoped.items() if n}:
        raise ValueError("Unexpected scoped rows or incorrect batch ownership")
    return matched
