"""ETL06 isolated Spark/Delta fixture integration test (local only).
Creates an independent runtime lakehouse/metastore; never touches shared tables.
"""
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common.config_loader import cli_args, load_config
from common.spark_session import get_spark
from common.bronze import register, ingest, manifest_row, check_chunk
from ingestion.stage_source import stage
from scripts.prepare_bronze_batch import prepare


def main():
    a = cli_args(__doc__)
    c = load_config(a.config)
    if c["mode"] != "local":
        raise ValueError("Fixture tests are local-only")
    run = ROOT / "runtime" / ("etl06_" + a.batch_id)
    run.mkdir(parents=True, exist_ok=False)
    lake = run / "lakehouse"
    c["storage"]["root"] = lake.resolve().as_uri()
    c["catalog"]["local_db"] = str((run / "metastore_db").resolve())
    root_uri = c["storage"]["root"]
    output = run / "results.json"
    reports = []
    # Test clean, then invalid input: Bronze preserves all raw events.
    fixtures = [("multi_category", "multi.csv", 7),
                ("cosmetics", "cosmetics.csv", 3),
                ("multi_category", "invalid.csv", 6)]
    spark = None
    try:
        spark = get_spark(c, "clickflow-etl06-local-" + a.batch_id)
        sql = (ROOT / "contracts/create_tables.sql").read_text(encoding="utf8")
        sql = "\n".join(x for x in sql.splitlines() if not x.startswith("--")).replace("${ROOT}", root_uri)
        # Original contract DDL, only the two Bronze tables needed here.
        for stmt in sql.split(";"):
            clean = stmt.strip()
            if clean.startswith(("CREATE DATABASE IF NOT EXISTS bronze",
                                 "CREATE TABLE IF NOT EXISTS bronze.")):
                spark.sql(clean)
        for source, name, expected in fixtures:
            source_dir = lake / "source" / source
            source_dir.mkdir(parents=True, exist_ok=True)
            raw = source_dir / name
            shutil.copyfile(ROOT / "tests/fixtures" / name, raw)
            staged = lake / "staging" / source / name.removesuffix(".csv")
            manifest = stage(source, raw, staged, max_rows=3, max_bytes=10000000)
            assert manifest["logical_records"] == manifest["selected_records"] == expected
            ds = prepare(staged, 3, root_uri, raw.resolve().as_uri(), staged.resolve().as_uri(),
                         lake / "staging/_registration", expected_records=expected)
            initial = []
            for d in ds:
                b = d["batch_id"]
                r = register(spark, c, b)
                assert r["status"] == "PREPARED" and r["action"] == "INSERT"
                first = ingest(spark, c, b)
                assert first["before"] == 0 and first["inserted"] == d["record_count"]
                assert first["status"] == "BRONZE_READY"
                initial.append(first)
            # Retry all clean and invalid batches without changing counts or timestamps.
            retry = []
            for first in initial:
                b = first["batch_id"]
                r = register(spark, c, b)
                assert r["action"] == "NOOP" and r["status"] == "BRONZE_READY"
                second = ingest(spark, c, b)
                assert second["inserted"] == 0 and second["after"] == first["after"]
                assert second["first_ingested_at"] == first["first_ingested_at"]
                assert second["last_ingested_at"] == first["last_ingested_at"]
                retry.append(second)
            reports.append({"fixture": name, "expected": expected, "first": initial, "retry": retry})
            if name == "cosmetics.csv":
                assert spark.table("bronze.events").count() == 10
            # Negative test: isolated stage chunk SHA mismatch, no table mutations.
            if name == "multi.csv":
                d = ds[0]
                try:
                    check_chunk(spark, d["chunk_uri"], "0" * 64)
                except ValueError as error:
                    assert "SHA256 mismatch" in str(error)
                else:
                    raise AssertionError("Wrong checksum accepted")
        from pyspark.sql import functions as F
        events = spark.table("bronze.events")
        stat = events.agg(F.count("*").alias("total"), F.countDistinct("event_id").alias("unique")).first()
        assert stat["total"] == stat["unique"] == 16
        assert events.where(F.col("source_error") == "FIELD_COUNT").count() == 1
        assert events.where(F.col("event_time") == "bad-time").count() == 1
        n_batches = sum(len(x["first"]) for x in reports)
        mani = spark.table("bronze.ingestion_manifest")
        assert mani.count() == n_batches == 7
        assert mani.where(F.col("status") == "BRONZE_READY").count() == n_batches
        assert mani.agg(F.sum("record_count")).first()[0] == 16
        result = {"task": "ETL06", "scope": "ISOLATED_LOCAL_SPARK_DELTA_FIXTURE",
                  "timestamp_utc": datetime.now(timezone.utc).isoformat(), "status": "PASS",
                  "spark_app_id": spark.sparkContext.applicationId,
                  "spark_version": spark.version, "lakehouse": root_uri,
                  "clean_rows": 10, "invalid_fixture_rows_preserved_in_bronze": 6,
                  "structural_errors_preserved": 1, "bad_timestamps_preserved": 1,
                  "after_all_retries": 16, "distinct_event_ids": 16,
                  "manifest_count": n_batches, "negative_checksum_test": "PASS",
                  "fixtures": reports}
        output.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf8")
        mani.select("batch_id","source_id","record_count","status").show(100, False)
        events.groupBy("source_id").count().show()
        print("ETL06_LOCAL_PASS " + str(output), flush=True)
    except Exception as exc:
        output.write_text(json.dumps({"task":"ETL06","status":"FAIL","scope":"LOCAL",
            "error":str(exc),"completed_fixtures":reports},indent=2),encoding="utf8")
        raise
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
