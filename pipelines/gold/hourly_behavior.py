"""ANA11. UTC activity by event time, including events without a session."""
from pyspark.sql import functions as F

HOURLY = "gold.hourly_behavior"


def hourly_behavior(prepared, batch):
    if prepared.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Hourly behavior requires UTC")
    return (prepared.groupBy("source_id", F.to_date("event_time").alias("event_date"),
                             F.hour("event_time").alias("hour_of_day"), "event_type")
            .agg(F.count("*").alias("event_count"),
                 F.countDistinct("session_key").alias("distinct_sessions"),
                 F.count_if(F.col("session_key").isNull()).alias("missing_session_events"))
            .select(F.lit(batch).alias("run_id"), "*"))
