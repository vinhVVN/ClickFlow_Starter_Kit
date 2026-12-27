"""Isolated Spark/Delta integration test for TV3. Collects tiny fixture outputs only."""
import json
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]
from pipelines.sessions.build_sessions import build_sessions, check_ready_batches, SESSIONS, PAIRS, PRODUCTS
from pipelines.gold.build_gold_analytics import stage_ana07_08, DAILY, CATEGORY, CART
from common.identity import session_key
from common.config_loader import load_config
from pipelines.sessions.reconstruct_sessions import prepare, ordered_events, session_frame, inspect_batch, validate
from pyspark.sql import SparkSession, functions as F
from reference_logic import events


def check(ok, message):
    if not ok:
        raise AssertionError(message)
    print("PASS", message, flush=True)


def verify(s, tmp, *, full=False, incremental=False, yarn_fixture=None):
    if yarn_fixture is not None:
        if not (full and incremental):
            raise ValueError("YARN fixture requires the entire incremental suite")
        yarn_fixture.check_isolation(s, fresh=True)
    elif not s.sparkContext.master.startswith("local["):
        raise RuntimeError("Distributed tests require the isolated YARN fixture")
    gold = [DAILY, CATEGORY, CART]
    stage = stage_ana07_08
    if full:
        import verify_ana09, verify_ana10, verify_ana11
        from pipelines.gold.build_gold_analytics import PERFORMANCE, JOURNEY, HOURLY, stage_business
        gold.extend([PERFORMANCE, JOURNEY, HOURLY])
        stage = stage_business
        for module in (verify_ana09, verify_ana10, verify_ana11):
            module.verify(s)
    config = load_config(ROOT/"configs/local.yaml") if yarn_fixture is None else yarn_fixture.config
    config["storage"]["root"] = tmp.as_uri() if yarn_fixture is None else yarn_fixture.root
    spec = json.loads((ROOT/"contracts/tables.json").read_text())["tables"]
    ddl = (ROOT/"contracts/create_tables.sql").read_text()
    for stmt in ddl.replace("${ROOT}", config["storage"]["root"]).split(";"):
        if stmt.strip():
            s.sql(stmt)
    owned = [k for k,v in spec.items() if v["owner"] == "TV3"]

    def matches(df, name):
        return [(k, t.upper()) for k,t in df.dtypes] == [(c["name"],c["type"]) for c in spec[name]["columns"]]

    check(len(owned)==9 and all(matches(s.table(k),k) for k in owned), "ANA03 9/9 TV3 Delta schemas")
    check(all(matches(s.table(k.replace("gold.","gold.v_")),k) for k in owned
              if k.startswith("gold.")), "6 published view schemas")
    sample = json.loads((ROOT/"results/etl04/etl04_fixture_sample.json").read_text())
    rows = sample["rows"]
    # JSON strings preserve identifiers and decimals until Spark casts them to the contract.
    def frame(data):
        if yarn_fixture is None:
            path = tmp / "fixture.json"
            path.write_text(json.dumps(data))
            raw = s.read.option("multiLine",True).json(str(path))
        else:
            raw = s.read.json(s.sparkContext.parallelize([json.dumps(r) for r in data], 1))
        return raw.select(*[
            F.col(c["name"]).cast(c["type"]).alias(c["name"]) for c in spec["silver.fact_events"]["columns"]])

    def insert(df, name):
        df.write.mode("append").insertInto("silver."+name)
        if yarn_fixture is not None:
            yarn_fixture.register_batches(s)

    insert(frame(rows), "fact_events")
    s.sql("""INSERT INTO silver.source_progress SELECT source_id, timestamp'2019-10-03 00:00:00',
        timestamp'2019-10-04 00:00:00', timestamp'2019-10-04 00:01:00'
        FROM silver.fact_events GROUP BY source_id""")
    progress = s.table("silver.source_progress")
    raw = s.table("silver.fact_events")
    manifest = raw.select("source_id", "batch_id").distinct()
    check_ready_batches(raw, progress, manifest.withColumn("status", F.lit("SILVER_READY")))
    for label, sources, status in (("Unready Silver batch", progress, "BRONZE_READY"),
                                   ("Missing source progress", progress.limit(0), "PUBLISHED")):
        try:
            check_ready_batches(raw, sources, manifest.withColumn("status", F.lit(status)))
        except ValueError as exc:
            check(label in str(exc), label)
        else:
            raise AssertionError(label)
    out = ROOT / "results" / ("ana09_11" if full else "ana05_08")
    if incremental:
        out = tmp / "ana12"
    out.mkdir(parents=True, exist_ok=True)
    original = rows[0]["batch_id"]

    def snapshot(batch):
        data = {}
        for name in [SESSIONS, PRODUCTS, PAIRS, *gold]:
            df = s.table(name)
            if name.startswith("gold."):
                df = df.where(F.col("run_id") == batch)
            values = df.orderBy(*spec[name]["key"]).collect()
            keys = [tuple(x[k] for k in spec[name]["key"]) for x in values]
            check(matches(df, name) and len(set(keys)) == len(values), name + " schema and unique keys")
            data[name] = [x.asDict() for x in values]
        return data

    def run(batch, label, late=False):
        if incremental and late:
            report = run_ana12(s, batch, config=config)
        else:
            report = build_sessions(s, batch, config=config)
            print(label, report, flush=True)
            check([report[k] for k in ["events","sessions","products","pairs","missing_session"]]
                  == [10+late,4,3,5,0], "ANA05–06 Silver reconciliation")
            report = stage(s, batch, config=config)
        check(report["staged"] == gold and report["published"] is False, "Expected staging scope")
        print(report, flush=True)
        data = snapshot(batch)
        (out/(label+".json")).write_text(json.dumps(data, default=str, indent=2)+"\n")
        sessions = {x["user_key"]: x for x in data[SESSIONS]}
        expected = {"multi_category:1":(3,120,1,1,0,1,1), "multi_category:2":(2+late,360 if late else 180,1,1,0,int(late),1),
                    "multi_category:3":(2,240,1,0,0,1,2), "cosmetics:1":(3,120,1,1,1,0,1)}
        fields = "event_count duration_seconds view_count cart_count remove_count purchase_count unique_products".split()
        check(len(data[SESSIONS])==4 and all(x["is_finalized"] and not x["is_censored"] and
              x["has_purchase"]==bool(x["purchase_count"]) for x in data[SESSIONS]) and
              {k:tuple(x[f] for f in fields) for k,x in sessions.items()}==expected, "ANA05 durations, counts, isolation")
        check(len(data[PRODUCTS])==3 and len(data[PAIRS])==5 and
              any(x["product_key"]=="multi_category:102" and x["purchase_count"]==1 and
                  not x["has_ordered_funnel"] and not x["view_count"] for x in data[PAIRS]),
              "ANA06 purchase-only retained, wrong product excluded from ordered funnel")
        for name in (DAILY, CATEGORY):
            daily = {x["source_id"]:x for x in data[name]}
            multi = daily["multi_category"]
            cos = daily["cosmetics"]
            keys = "viewed_pairs cart_after_view_pairs purchased_after_cart_pairs direct_purchase_pairs".split()
            check(len(data[name])==2 and [multi[k] for k in keys]==[3,2,1+late,1] and
                  [cos[k] for k in keys]==[1,1,0,0] and multi["conversion_rate"]==(1+late)/3 and
                  multi["view_to_cart_rate"]==2/3 and multi["cart_to_purchase_rate"]==(1+late)/2 and
                  cos["conversion_rate"]==0, f"ANA07 {name} 4/3/{1+late} CR={(1+late)/4} direct=1")
        carts = {x["source_id"]:x for x in data[CART]}
        m,c = carts["multi_category"],carts["cosmetics"]
        check(len(data[CART])==2 and m["cart_pairs"]==2 and m["purchased_after_any_cart_pairs"]==1+late and
              m["abandoned_pairs"]==1-late and m["abandonment_rate"]==(1-late)/2 and
              c["cart_pairs"]==c["abandoned_pairs"]==c["remove_pairs"]==c["abandonment_rate"]==1,
              f"ANA08 abandoned={2-late}/3 remove=1")
        if full:
            for module in (verify_ana09, verify_ana10, verify_ana11):
                module.verify_snapshot(data, late)
        return data

    from pipelines.gold.build_gold_analytics import run_ana12
    initial = run(original, "initial")
    s.sql(f"INSERT INTO gold.publish_state SELECT 'business','{original}',current_timestamp()")
    try:
        (run_ana12 if incremental else stage)(s, original, config=config)
    except ValueError as exc:
        check("immutable" in str(exc), "Reject writes to active run")
    else:
        raise AssertionError("Active snapshot was mutable")
    late = events(ROOT/"tests/fixtures/late_multi.csv","multi_category")[0]
    insert(frame([dict(rows[4],event_id=late["event_id"],event_type="purchase",
                       event_time=late["ts"].isoformat(),batch_id="late_test")]),"fact_events")
    changed = run("late_test","late",True)
    if incremental:
        # Simulate a coordinator interruption after staging but before publication.
        # Never execute these pointer writes against a persistent/shared catalog.
        if yarn_fixture is not None:
            yarn_fixture.interrupt_before_publish(s, original)
        elif (not s.sparkContext.master.startswith("local[") or
                s.conf.get("spark.sql.catalogImplementation") != "in-memory" or
                Path(s.sql("DESCRIBE DETAIL gold.publish_state").first().location
                     .removeprefix("file:")).resolve() != (tmp/"tables/gold/publish_state").resolve()):
            raise RuntimeError("T10 requires an isolated local fixture")

        def visible_snapshot(expected, label):
            for table in gold:
                view = table.replace("gold.", "gold.v_")
                rows = s.table(view).orderBy(*spec[table]["key"]).collect()
                check([r.asDict() for r in rows] == expected[table], f"T10 {label} {view}")

        visible_snapshot(initial, "staged run hidden before retry")
    check(run("late_test","retry",True)==changed,f"Retry identical across all {len(gold)+3} tables, all columns")
    if incremental:
        for name in (SESSIONS, PAIRS):
            updated = [r for r in changed[name] if r["updated_batch_id"] == "late_test"]
            check(len(updated) == 1, name + " only S2 changed")
        rebuilt = build_sessions(s, "late_test", config=config)
        check(rebuilt["sessions"] == 4, "Full comparison baseline")
        stage(s, "late_test", config=config)
        reference = snapshot("late_test")
        def business(data):
            return {name: [{k:v for k,v in row.items() if k != "updated_batch_id"}
                           for row in rows] for name, rows in data.items()}
        check(business(reference) == business(changed), "Incremental equals full rebuild on nine tables")
        for end, expected in (("2019-10-03 00:01:00", False), ("2019-10-04 00:00:00", True)):
            s.sql(f"UPDATE silver.source_progress SET complete_through=timestamp'{end}' "
                  "WHERE source_id='cosmetics'")
            build_sessions(s, "late_test", config=config, incremental=True)
            for name in (SESSIONS, PAIRS):
                flags = s.table(name).where("source_id='cosmetics'").select("is_finalized").collect()
                check(flags == [(expected,)], name + " coverage-only finalized=" + str(expected))
    for name in gold:
        visible = s.table(name.replace("gold.","gold.v_")).orderBy(*spec[name]["key"]).collect()
        check([x.asDict() for x in visible]==initial[name], name+" previous snapshot preserved in view")
    check(s.table("gold.publish_state").select("run_id").collect()==[(original,)],"No TV3 publication")
    # Compare the affected session alone against the persisted full refresh.
    from pipelines.sessions.build_sessions import session_products
    subset = ordered_events(prepare(s.table("silver.fact_events")), "late_test")
    affected = session_frame(subset,progress,"late_test")
    pair = session_products(subset,affected,"late_test")
    for name,df in ((SESSIONS,affected),(PAIRS,pair)):
        expected = [x for x in changed[name] if x["session_key"]==next(
            a["session_key"] for a in changed[SESSIONS] if a["user_key"]=="multi_category:2")]
        check([x.asDict() for x in df.collect()]==expected, name+" S2 affected history equals full rebuild")
    if incremental:
        # Stand in for TV2 only inside the disposable Delta test database.
        if yarn_fixture is not None:
            yarn_fixture.check_isolation(s)
        s.sql("""UPDATE gold.publish_state SET run_id='late_test', published_at=current_timestamp()
                 WHERE stream_name='business'""")
        visible_snapshot(changed, "all six views after pointer switch")
        checks = (ROOT / "dashboard/ana13_smoke.sql").read_text().split(";")
        status = s.sql(checks[2]).collect()
        check(len(status) == 6 and all(r.result == "OK" for r in status),
              "T10 BI smoke after retry")
    print("PASS Delta integration complete")
if __name__=="__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true", help="Include ANA09–11 and test all six Gold tables")
    parser.add_argument("--incremental", action="store_true", help="Include full suite and ANA12")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="clickflow_tv3_") as folder:
        path = Path(folder)
        spark = (SparkSession.builder.master("local[2]").appName("ana05-08-fixture")
                 .config("spark.sql.catalogImplementation","in-memory")
                 .config("spark.sql.warehouse.dir",(path/"warehouse").as_uri())
                 .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
                 .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
                 .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","2")
                 .config("spark.databricks.delta.snapshotPartitions","2").getOrCreate())
        try:
            spark.sparkContext.setLogLevel("ERROR")
            if not spark.sparkContext.master.startswith("local[") or spark.catalog.listTables("default"):
                raise RuntimeError("Requires an isolated local process")
            verify(spark, path, full=args.full or args.incremental, incremental=args.incremental)
        finally:
            spark.stop()
