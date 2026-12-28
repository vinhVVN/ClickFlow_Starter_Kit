"""ANA15 / EXP03. Isolated Spark 3.5.7 comparison, never write a shared table."""

import argparse
import datetime as dt
import json
from pathlib import Path
import statistics
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from pyspark.sql import SparkSession, functions as F
from pipelines.sessions.reconstruct_sessions import prepare, session_frame
from pipelines.sessions.build_sessions import session_products

QUERIES = {
    "event_counts": (
        "events",
        """SELECT source_id, event_type, COUNT(*) AS events
        FROM exp03_events GROUP BY source_id, event_type ORDER BY source_id, event_type""",
    ),
    "ordered_funnel": (
        "pairs",
        """SELECT source_id, COUNT_IF(first_view_time IS NOT NULL) AS n1,
        COUNT_IF(has_ordered_view_cart) AS n2, COUNT_IF(has_ordered_funnel) AS n3
        FROM exp03_pairs WHERE is_finalized GROUP BY source_id ORDER BY source_id""",
    ),
    "day_filter": (
        "events",
        """SELECT source_id, event_type, COUNT(*) AS events
        FROM exp03_events WHERE event_date = DATE '{day}'
        GROUP BY source_id, event_type ORDER BY source_id, event_type""",
    ),
}
FORMATS = ("csv", "parquet", "delta")


def metrics(sc, group):
    # Read the same completed stage counters as the Spark UI (Spark 3.5.7).
    tracker = sc.statusTracker()
    store = sc._jsc.sc().statusStore()
    jobs = sorted(tracker.getJobIdsForGroup(group))
    stages = sorted({int(i) for j in jobs for i in tracker.getJobInfo(j).stageIds})
    if not stages:
        raise RuntimeError("Missing job metrics for " + group)
    names = ("inputBytes", "shuffleReadBytes", "shuffleWriteBytes", "diskBytesSpilled")
    totals = dict.fromkeys(names, 0)
    for sid in stages:
        args = [getattr(store, f"stageData$default${i}")() for i in range(2, 6)]
        attempts = store.stageData(sid, *args)
        for i in range(attempts.size()):
            stage = attempts.apply(i)
            if str(stage.status()) in ("SKIPPED", "PENDING"):
                continue
            if str(stage.status()) != "COMPLETE" or stage.numFailedTasks():
                raise RuntimeError(f"Invalid benchmark stage {sid}: {stage.status()}")
            for name in names:
                totals[name] += getattr(stage, name)()
    return dict(jobs=jobs, stages=stages, **totals)


def query(s, key, day):
    return s.sql(QUERIES[key][1].format(day=day))


def materialize(s, a, base):
    if a.sample:
        raw = s.read.parquet(str(Path(a.sample).resolve()))
    else:
        raw = (
            s.read.format("delta")
            .option("versionAsOf", a.version)
            .load(a.root.rstrip("/") + "/tables/silver/fact_events")
        )
    source = raw.where((F.col("event_date") >= a.start) & (F.col("event_date") < a.end))
    # Keep only fields required for the benchmark and the ANA06 pair calculation.
    e = (
        prepare(source)
        .select(
            "source_id",
            "event_date",
            "event_time",
            "event_type",
            "session_key",
            "user_key",
            "product_key",
        )
        .persist()
    )
    bounds = (
        e.select("source_id")
        .distinct()
        .selectExpr(
            "source_id",
            f"timestamp'{a.start} 00:00:00' AS coverage_start",
            f"timestamp'{a.end} 00:00:00' AS complete_through",
        )
    )
    valid = e.where("session_key IS NOT NULL")
    sessions = session_frame(valid, bounds, "exp03")
    p = (
        session_products(valid, sessions, "exp03")
        .select(
            "source_id",
            "session_date",
            "session_key",
            "product_key",
            "first_view_time",
            "has_ordered_view_cart",
            "has_ordered_funnel",
            "is_finalized",
        )
        .persist()
    )
    frames = {"events": e, "pairs": p}
    sizes = {}
    for label, frame in frames.items():
        frame.createOrReplaceTempView("exp03_" + label)
        sizes[label] = frame.count()
        if not sizes[label]:
            raise ValueError("Empty input: " + label)
    expected = {k: query(s, k, a.day).collect() for k in QUERIES}
    if not all(expected.values()) or not all(
        r.n1 >= r.n2 >= r.n3 >= 0 for r in expected["ordered_funnel"]
    ):
        raise ValueError("Empty reference query or invalid funnel")
    disk = {}
    for label, frame in frames.items():
        layout = frame.repartition(a.parts, "session_key").sortWithinPartitions("session_key")
        for fmt in FORMATS:
            path = f"{base}/{fmt}/{label}"
            writer = layout.write.format(fmt).mode("errorifexists")
            if fmt != "csv":
                writer = writer.option("compression", "snappy")
            writer.save(path)
            target = s._jvm.org.apache.hadoop.fs.Path(path)
            fs = target.getFileSystem(s._jsc.hadoopConfiguration())
            disk[fmt + "_" + label] = fs.getContentSummary(target).getLength()
    e.unpersist(blocking=True)
    p.unpersist(blocking=True)
    return frames, sizes, disk, expected


def run(s, a):
    sc = s.sparkContext
    if bool(a.sample) != sc.master.startswith("local[") or (not a.sample and sc.master != "yarn"):
        raise RuntimeError("Use a local sample or YARN with versioned Silver")
    report = Path(a.output).resolve() / sc.applicationId
    report.mkdir(parents=True, exist_ok=False)
    base = (
        (report / "sandbox").as_uri()
        if a.sample
        else a.root.rstrip("/") + "/sandbox/tv3/exp03/" + uuid4().hex
    )
    print("EXP03 sandbox", base, flush=True)
    frames, sizes, disk, expected = materialize(s, a, base)
    readers = {}
    for fmt in FORMATS:
        for label, frame in frames.items():
            reader = s.read.format(fmt)
            if fmt == "csv":
                reader = reader.schema(frame.schema).option("mode", "FAILFAST")
            df = reader.load(f"{base}/{fmt}/{label}")
            if df.dtypes != frame.dtypes or df.count() != sizes[label]:
                raise ValueError("Schema or count mismatch: " + fmt + label)
            readers[fmt, label] = df
    runs = []
    config = dict(sc.getConf().getAll())
    summary = dict(
        spark=s.version,
        master=sc.master,
        app=sc.applicationId,
        start=str(a.start),
        end_exclusive=str(a.end),
        day=str(a.day),
        parts=a.parts,
        version=a.version,
        source="local sample" if a.sample else "silver.fact_events",
        sizes=sizes,
        disk_bytes=disk,
        cache="uncached DataFrames, warm filesystem",
        config={
            k: config.get(k)
            for k in (
                "spark.driver.memory",
                "spark.executor.instances",
                "spark.executor.memory",
                "spark.executor.cores",
                "spark.sql.shuffle.partitions",
            )
        },
        expected={k: [r.asDict() for r in rows] for k, rows in expected.items()},
    )
    for i in range(a.repeats + 1):
        for fmt in FORMATS[i % 3 :] + FORMATS[: i % 3]:
            for label in frames:
                readers[fmt, label].createOrReplaceTempView("exp03_" + label)
            for key, (label, _) in QUERIES.items():
                group = f"exp03-{i}-{fmt}-{key}"
                sc.setJobGroup(group, group)
                start = time.perf_counter()
                result = query(s, key, a.day)
                rows = result.collect()
                elapsed = time.perf_counter() - start
                if rows != expected[key]:
                    raise AssertionError(f"{group} differs from source: {rows}")
                if i == 0:
                    plan = s._jvm.PythonSQLUtils.explainString(result._jdf.queryExecution(), "formatted")
                    (report / f"{fmt}_{key}.txt").write_text(plan)
                    continue
                row = dict(
                    query=key, format=fmt, run=i, seconds=elapsed, rows=len(rows), **metrics(sc, group)
                )
                runs.append(row)
                print("EXP03 PASS", json.dumps(row), flush=True)
    executors = sc._jsc.sc().statusStore().executorList(True)
    summary["executors"] = [executors.apply(i).hostPort() for i in range(executors.size())]
    summary["median_seconds"] = {
        f"{key}_{fmt}": statistics.median(
            r["seconds"] for r in runs if r["query"] == key and r["format"] == fmt
        )
        for key in QUERIES
        for fmt in FORMATS
    }
    summary["runs"] = runs
    (report / "results.json").write_text(json.dumps(summary, indent=2) + "\n")
    print("EXP03 COMPLETE", sc.applicationId, len(runs), flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sample", help="Local Parquet files covering the whole requested window")
    p.add_argument("--version", type=int, required=True, help="Silver Delta version")
    p.add_argument("--output", required=True, help="Driver directory for results")
    p.add_argument("--parts", type=int, default=4)
    p.add_argument("--repeats", type=int, default=3)
    for name in ("start", "end", "day"):
        p.add_argument("--" + name, required=True, type=dt.date.fromisoformat)
    a = p.parse_args()
    if a.version < 0 or min(a.parts, a.repeats) < 1 or not a.start <= a.day < a.end:
        p.error("Check dates, version and positive counts")
    if a.sample:
        s = (
            SparkSession.builder.appName("TV3-EXP03-sample")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.databricks.delta.snapshotPartitions", 2)
            .getOrCreate()
        )
    else:
        from common.config_loader import load_config
        from common.spark_session import get_spark

        cfg = load_config(ROOT / "configs/cluster.yaml")
        a.root = cfg["storage"]["root"]
        if not a.root.startswith("hdfs://"):
            raise ValueError("Expected HDFS")
        s = get_spark(cfg, "TV3-EXP03")
    try:
        s.sparkContext.setLogLevel("ERROR")
        run(s, a)
    finally:
        s.stop()


if __name__ == "__main__":
    main()
