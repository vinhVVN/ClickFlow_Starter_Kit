"""Exercise read-only TV3 SQL against local fixtures using the contract's business views."""
import json
import tempfile
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]


def statements(path):
    return [q for q in (ROOT/path).read_text().split(";") if q.strip()]


def verify(s):
    for db in ("gold", "silver"):
        s.sql("CREATE DATABASE " + db)
    # Only local fixture snapshots are read. Use the actual view definitions and a local pointer.
    data = [json.loads((ROOT/f"results/ana09_11/{label}.json").read_text())
            for label in ("initial", "late")]
    spec = json.loads((ROOT/"contracts/tables.json").read_text())["tables"]
    for name in data[0]:
        if name.startswith("gold.") or name == "silver.fact_sessions":
            schema = ", ".join(c["name"]+" "+c["type"] for c in spec[name]["columns"])
            rows = [json.dumps(row) for snapshot in (data if name.startswith("gold.") else data[:1])
                    for row in snapshot[name]]
            s.read.schema(schema).json(s.sparkContext.parallelize(rows, 1)).write.saveAsTable(name)
    s.sql("""CREATE TABLE silver.fact_events USING parquet AS
          SELECT source_id, false AS session_missing FROM silver.fact_sessions
          LATERAL VIEW explode(sequence(1L,event_count)) a AS i""")
    audit = statements("scripts/audit_session_handoff.sql")[0]
    checks = s.sql(audit).collect()
    assert len(checks) == 2 and all(r.result == "OK" for r in checks)
    s.sql("INSERT INTO silver.fact_events VALUES ('cosmetics',false)")
    assert [r.source_id for r in s.sql(audit).collect() if r.result == "CHECK"] == ["cosmetics"]
    print("PASS session SQL detects unmatched event count", flush=True)
    s.sql("CREATE TABLE gold.publish_state (stream_name STRING, run_id STRING, published_at TIMESTAMP) USING parquet")
    for q in statements("contracts/create_tables.sql"):
        if "CREATE VIEW IF NOT EXISTS gold.v_" in q and "'business'" in q:
            s.sql(q)
    show, sample, smoke = statements("dashboard/ana13_smoke.sql")
    overview, conversion, products, journey = statements("dashboard/ana14_business.sql")
    assert len(s.sql(show).collect()) >= 6
    assert not s.sql(sample).collect()
    for i, snapshot in enumerate(data):
        rid = snapshot["gold.funnel_daily"][0]["run_id"]
        s.sql(f"INSERT OVERWRITE gold.publish_state SELECT 'business', '{rid}', current_timestamp()")
        statuses = s.sql(smoke).collect()
        assert len(statuses) == 6 and all(r.result == "OK" for r in statuses)
        assert {r.run_id for r in s.sql(sample).collect()} == {rid}
        events, funnel, prod, transitions = [s.sql(q).collect() for q in
                                             (overview, conversion, products, journey)]
        assert all(r.run_id == rid for r in events+funnel+prod+transitions)
        assert sum(r.events_with_session for r in events) == 10+i
        assert len(prod) == 3 and sum(r.transition_count for r in transitions) == 6+i
        assert len(funnel) == 2
        totals = [sum(r[k] for r in funnel) for k in (
            "n1","n2","n3","lost_before_cart","lost_after_cart","direct_purchase_pairs",
            "cart_pairs","abandoned_pairs","remove_pairs")]
        assert totals == [4,3,1+i,1,2-i,1,3,2-i,1], totals
        print("PASS ANA13/14 published snapshot", i, totals, flush=True)
    s.sql("INSERT INTO gold.publish_state SELECT 'business','extra',current_timestamp()")
    assert {r.result for r in s.sql(smoke).collect()} == {"CHECK_POINTER"}
    print("PASS duplicate pointer rejected")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="tv3_bi_") as folder:
        spark = (SparkSession.builder.master("local[2]").appName("tv3-bi-local")
                 .config("spark.sql.catalogImplementation","in-memory")
                 .config("spark.sql.warehouse.dir",Path(folder).as_uri())
                 .config("spark.sql.session.timeZone","UTC")
                 .config("spark.sql.shuffle.partitions","2").getOrCreate())
        try:
            spark.sparkContext.setLogLevel("ERROR")
            if not spark.sparkContext.master.startswith("local[") or spark.catalog.listDatabases()[1:]:
                raise RuntimeError("Use a fresh local process")
            verify(spark)
        finally:
            spark.stop()
