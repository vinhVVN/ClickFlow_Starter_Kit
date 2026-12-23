"""TV3 -> TV4. Read-only Delta snapshot for the 100-batch Cosmetics release of 23 Dec."""
from pyspark.sql import functions as F


def read_tv3_snapshot(spark):
    """Return events, sessions, progress on the same release, or fail without falling back."""
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Use a UTC session")
    events = spark.sql("SELECT * FROM silver.fact_events VERSION AS OF 10")
    sessions = spark.sql("SELECT * FROM silver.fact_sessions VERSION AS OF 2")
    progress = spark.sql("SELECT * FROM silver.source_progress VERSION AS OF 2")
    bounds = progress.selectExpr(
        "source_id", "CAST(coverage_start AS STRING)", "CAST(complete_through AS STRING)"
    ).take(2)
    if bounds != [("cosmetics", "2019-10-01 00:00:00", "2019-11-02 00:00:00")]:
        raise RuntimeError("Unexpected coverage for the 100-batch handoff")
    if events.count() != 4221397:
        raise RuntimeError("Unexpected event snapshot")
    totals = sessions.agg(F.count("*"), F.sum("event_count"), F.count_if("is_finalized")).first()
    if tuple(totals) != (898901, 4220716, 898647):
        raise RuntimeError("Unexpected session snapshot")
    return events, sessions, progress
