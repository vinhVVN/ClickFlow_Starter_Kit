"""ETL03 profiling helper. Place under scripts/ in the ClickFlow starter."""
import argparse
import json
import sys
from contextlib import contextmanager, nullcontext
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingestion.source_io import FIELDS, rows

KEYS = ("user_id", "user_session", "product_id")
CSV_SCHEMA = T.StructType([T.StructField(name, T.StringType()) for name in FIELDS])


def missing(name):
    return F.col(name).isNull() | F.col(name).rlike(r"(?U)^\s*$")


def count_if(condition):
    return F.count(F.when(condition, 1))


@contextmanager
def sample_file(path, sample_rows):
    # Keep logical CSV row order without sending a Python collection to Spark workers.
    with TemporaryDirectory(prefix="clickflow-etl03-") as directory:
        sample = Path(directory) / "sample.jsonl"
        records = rows(path)
        try:
            with sample.open("w", encoding="utf-8") as handle:
                for number, row, error, _ in islice(records, sample_rows):
                    if error:
                        raise ValueError(f"Wrong field count at logical record {number}")
                    handle.write(json.dumps(row) + "\n")
        finally:
            records.close()
        yield sample


def read_input(spark, path, is_sample):
    if is_sample:
        return spark.read.schema(CSV_SCHEMA).option("mode", "FAILFAST").json(path.resolve().as_uri())
    return (
        spark.read.schema(CSV_SCHEMA)
        .option("header", "true")
        .option("enforceSchema", "false")
        .option("mode", "FAILFAST")
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(path.resolve().as_uri())
    )


def profile_key(frame, name):
    groups = frame.where(~missing(name)).groupBy(name).count().persist(StorageLevel.DISK_ONLY)
    try:
        summary = groups.agg(
            F.count("*").alias("distinct_nonempty"),
            F.max("count").alias("max_events_per_key"),
            F.percentile_approx("count", [0.5, 0.95], 10000).alias("p50_p95"),
        ).first().asDict()
        summary["top_5_key_event_counts"] = [
            row["count"] for row in groups.orderBy(F.desc("count")).limit(5).collect()
        ]
        return summary
    finally:
        groups.unpersist(blocking=True)


def profile(frame, baseline):
    priced = frame.withColumn("price_cast", F.expr("try_cast(trim(price) AS DECIMAL(18,4))"))
    summary = priced.agg(
        F.count("*").alias("logical_records"),
        *[count_if(missing(name)).alias(name) for name in FIELDS],
        count_if(~missing("price") & F.col("price_cast").isNull()).alias("unparseable"),
        count_if(F.col("price_cast") < 0).alias("negative"),
        F.min("price_cast").alias("min"),
        F.max("price_cast").alias("max"),
        F.percentile_approx("price_cast", [0.5, 0.95], 10000).alias("p50_p95"),
    ).first().asDict()
    total = summary.pop("logical_records")
    missing_counts = {name: summary.pop(name) for name in FIELDS}
    event_counts = {
        row["event"]: row["count"]
        for row in frame.select(F.coalesce(F.when(F.col("event_type") != "", F.col("event_type")),
                                           F.lit("<empty>")).alias("event")).groupBy("event").count().collect()
    }
    if baseline is not None:
        checks = {
            "logical_records": total == baseline["logical_records"],
            "missing_counts": all(
                missing_counts[name] == baseline["missing_counts"].get(name, 0) for name in FIELDS
            ),
            "event_type_counts": event_counts == baseline["event_type_counts"],
        }
        if not all(checks.values()):
            raise ValueError(f"Full profile differs from ETL02: {checks}")
    else:
        checks = None
    repeated = frame.groupBy(*FIELDS).count().where(F.col("count") > 1)
    duplicates = repeated.agg(
        F.count("*").alias("identical_field_groups"),
        F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("extra_records_in_groups"),
    ).first().asDict()
    return {
        "logical_records": total,
        "missing_counts": missing_counts,
        "event_type_counts": event_counts,
        "price_decimal_18_4": summary,
        "keys": {name: profile_key(frame, name) for name in KEYS},
        "repeated_content": duplicates,
        "etl02_reconciliation": checks,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-id", choices=["multi_category", "cosmetics"], required=True)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--sample-rows", type=int)
    scope.add_argument("--baseline", type=Path, help="ETL02 JSON for this source. Enables full scan.")
    args = parser.parse_args()
    if args.sample_rows is not None and not 1 <= args.sample_rows <= 20000:
        parser.error("--sample-rows must be between 1 and 20000")
    baseline = None
    if args.baseline is not None:
        with args.baseline.open("rb") as handle:
            baseline = json.load(handle)

    is_sample = args.sample_rows is not None
    source = sample_file(args.input, args.sample_rows) if is_sample else nullcontext(args.input)
    with source as path:
        spark = (
            SparkSession.builder.master("local[2]").appName("ClickFlow ETL03 profile")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", 48)
            .config("spark.sql.csv.parser.columnPruning.enabled", "false")
            .getOrCreate()
        )
        try:
            frame = read_input(spark, path, is_sample).persist(StorageLevel.DISK_ONLY)
            try:
                result = {
                    "source_id": args.source_id,
                    "scope": "first_logical_records_sample" if is_sample else "full",
                    "input_filename": args.input.name,
                    "spark_version": spark.version,
                    **profile(frame, baseline),
                }
            finally:
                frame.unpersist(blocking=True)
        finally:
            spark.stop()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8") as handle:
        json.dump(result, handle, ensure_ascii=False, default=str, indent=2)
        handle.write("\n")
    print(f"{result['logical_records']:,} records -> {args.output}")


if __name__ == "__main__":
    main()
