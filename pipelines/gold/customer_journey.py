"""ANA10. Adjacent, unambiguous steps across the complete observed session."""
from pyspark.sql import functions as F

from pipelines.sessions.reconstruct_sessions import require_empty

JOURNEY = "gold.customer_journey"


def reconcile_journey(ordered, sessions):
    """Check the ANA04 timeline against ANA05, including singletons and ties."""
    observed = ordered.groupBy("source_id", "session_key").agg(
        F.min("event_time").alias("session_start"),
        F.max("event_time").alias("session_end"),
        F.count("*").alias("event_count"),
        F.coalesce(F.sum("gap_seconds"), F.lit(0)).alias("duration_seconds"))
    expected = sessions.select(*observed.columns)
    require_empty(observed.exceptAll(expected), "Event timeline differs from fact_sessions")
    require_empty(expected.exceptAll(observed), "Unmatched fact_sessions timeline")


def customer_journey(ordered, batch):
    # Compute lag before filtering ties. Dropping tied rows first invents transitions.
    return (ordered.where("transition_valid")
            .groupBy("source_id", "previous_type", "event_type")
            .agg(F.count("*").alias("transition_count"))
            .select(F.lit(batch).alias("run_id"), "source_id",
                    F.col("previous_type").alias("from_event"),
                    F.col("event_type").alias("to_event"), "transition_count"))
