"""Isolated Delta fixture. Add --tv4 only with TV4's EPP modules on PYTHONPATH."""
import argparse
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from pyspark.sql import SparkSession
from common.config_loader import load_config
from common.identity import session_key
from pipelines.sessions.handoff_sessions import handoff, SESSIONS


def verify(s, tmp, tv4):
    config = load_config(ROOT / "configs/local.yaml")
    config["storage"]["root"] = tmp.as_uri()
    ddl = (ROOT / "contracts/create_tables.sql").read_text()
    for stmt in ddl.replace("${ROOT}", tmp.as_uri()).split(";"):
        if stmt.strip():
            s.sql(stmt)
    s.sql("""INSERT INTO silver.source_progress VALUES
             ('cosmetics', timestamp'2019-10-01', timestamp'2020-03-02', current_timestamp())""")
    s.sql("""INSERT INTO silver.fact_events
        SELECT concat('event_', id), 'cosmetics', timestamp'2019-10-10 10:00:00' + id * INTERVAL 1 MINUTE,
               date'2019-10-10', IF(id=8,'purchase','view'), 501L, 31L, 'care', 'b', 1.0,
               IF(id < 9,101L,202L), IF(id=17,NULL,'  shared  '),
               IF(id < 9,'cosmetics:101','cosmetics:202'), 'cosmetics:501',
               id=17, true, IF(id < 9,'b1','b2'), current_timestamp()
        FROM range(18)""")
    s.sql("""INSERT INTO bronze.ingestion_manifest (batch_id,source_id,record_count,status,event_date)
             SELECT batch_id, source_id, count(*), 'SILVER_READY', event_date
             FROM silver.fact_events GROUP BY batch_id, source_id, event_date""")
    try:
        handoff(s, config, "latest_ready", 19, 2)
    except ValueError as e:
        if "Unexpected manifest totals" not in str(e) or s.table(SESSIONS).count():
            raise
        print("PASS unexpected totals blocked before write", flush=True)
    else:
        raise AssertionError("Incorrect totals accepted")
    initial = handoff(s, config, "latest_ready", 18, 2)
    if [initial[k] for k in ("sessions", "finalized", "mapped", "missing", "batch")] != [2, 2, 17, 1, "b2"]:
        raise AssertionError(initial)
    def snapshot():
        return s.table(SESSIONS).orderBy("user_key").collect()
    first = snapshot()
    for row, uid, count in zip(first, (101, 202), (9, 8)):
        if row.session_key != session_key("cosmetics", uid, "shared") or row.event_count != count:
            raise AssertionError(row)
    handoff(s, config, "b1", 18, 2)
    if snapshot() != first:
        raise AssertionError("Replay changed persisted rows")
    print("PASS session Delta replay, missing ID, trim, user isolation and coverage", flush=True)
    if tv4:
        from machine_learning.pipeline import build_epp_dataset
        from machine_learning.session_adapter import build_event_sessions
        events, sessions = s.table("silver.fact_events"), s.table(SESSIONS)
        mapping = build_event_sessions(events, sessions).persist()
        if mapping.count() != 17 or mapping.where("event_id='event_17'").count():
            raise AssertionError("TV4 mapping mismatch")
        print("PASS TV4 adapter mapped 17/18 events to TV3 Delta sessions", flush=True)
        epp = build_epp_dataset(events, sessions, s.table("silver.source_progress"), mapping)
        rows = epp.features.select("session_key", "observation_interaction_count", "label").collect()
        expected = {(row.session_key, t, int(row.has_purchase)) for row in first for t in range(2, 9)}
        if len(rows) != 14 or {tuple(row) for row in rows} != expected:
            raise AssertionError(rows)
        print("PASS TV4 EPP T=2..8, 14 feature rows and correct labels", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tv4", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="tv3_sessions_") as folder:
        path = Path(folder)
        spark = (SparkSession.builder.master("local[2]").appName("tv3-handoff-local")
                 .config("spark.sql.catalogImplementation", "in-memory")
                 .config("spark.sql.warehouse.dir", (path/"warehouse").as_uri())
                 .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
                 .config("spark.databricks.delta.snapshotPartitions", "2").getOrCreate())
        try:
            spark.sparkContext.setLogLevel("ERROR")
            if not spark.sparkContext.master.startswith("local[") or spark.catalog.listDatabases()[1:]:
                raise RuntimeError("Use a fresh local Spark process")
            verify(spark, path, args.tv4)
        finally:
            spark.stop()
