"""ANA10 boundary cases with intentionally shuffled input."""
from pyspark.sql import functions as F

from pipelines.gold.customer_journey import customer_journey, reconcile_journey
from pipelines.sessions.reconstruct_sessions import prepare, ordered_events


def verify(spark):
    events = spark.sql("""
        SELECT source_id, 1 AS user_id, sid AS user_session, event_id, event_type,
               timestamp'2019-10-03 23:59:59' + sec * interval 1 second AS event_time
        FROM VALUES
          ('multi_category','s','f','cart',4),
          ('multi_category',' s ','a','view',0),
          ('multi_category','s','c','cart',1),
          ('multi_category','s','b','purchase',1),
          ('multi_category','s','d','view',2),
          ('multi_category','s','e','view',3),
          ('multi_category','s','g','purchase',5),
          ('multi_category','s','h','view',6),
          ('multi_category','only','i','cart',7),
          ('multi_category',' ','j','purchase',8),
          ('cosmetics','s','k','cart',1),
          ('cosmetics','s','l','view',0)
        AS t(source_id,sid,event_id,event_type,sec)
    """)
    ordered = ordered_events(prepare(events)).cache()
    try:
        rows = customer_journey(ordered, "edge").collect()
        assert len(rows) == 5 and all(r.run_id == "edge" for r in rows)
        assert {(r.source_id,r.from_event,r.to_event): r.transition_count for r in rows} == {
            ("multi_category","view","view"): 1, ("multi_category","view","cart"): 1,
            ("multi_category","cart","purchase"): 1, ("multi_category","purchase","view"): 1,
            ("cosmetics","view","cart"): 1}
        sessions = ordered.groupBy("source_id", "session_key").agg(
            F.min("event_time").alias("session_start"), F.max("event_time").alias("session_end"),
            F.count("*").alias("event_count")).withColumn("duration_seconds",
                F.col("session_end").cast("long") - F.col("session_start").cast("long"))
        assert sorted(r.duration_seconds for r in sessions.collect()) == [0, 1, 6]
        reconcile_journey(ordered, sessions)
        try:
            reconcile_journey(ordered, sessions.withColumn("duration_seconds", F.lit(0).cast("long")))
        except ValueError as exc:
            assert "timeline" in str(exc)
        else:
            raise AssertionError("Wrong ANA05 durations accepted")
        print("PASS ANA10 ties, no bridging, repeated and post-purchase steps, midnight, durations 0/1/6s", flush=True)
    finally:
        ordered.unpersist()


def verify_snapshot(data, late):
    actual = {(r["source_id"],r["from_event"],r["to_event"]): r["transition_count"]
              for r in data["gold.customer_journey"]}
    assert actual == {
        ("multi_category","view","cart"): 2,
        ("multi_category","cart","purchase"): 1 + late,
        ("multi_category","view","purchase"): 1,
        ("cosmetics","view","cart"): 1,
        ("cosmetics","cart","remove_from_cart"): 1}
    assert sum(actual.values()) == sum(r["event_count"] - 1 for r in data["silver.fact_sessions"])
    print(f"PASS ANA10 five keys, {6+late} transitions, wrong-product purchase remains a journey step", flush=True)
