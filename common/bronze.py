"""ETL06 shared Bronze operations. One writer; Delta transactions are per table."""
import json
import re
from datetime import date
from urllib.parse import urlsplit

from common.identity import SOURCES

EVENT_FIELDS = [
    ("event_id", "string"), ("source_id", "string"),
    ("source_file_id", "string"), ("source_row_number", "bigint"),
    ("event_time", "string"), ("event_type", "string"), ("product_id", "string"),
    ("category_id", "string"), ("category_code", "string"), ("brand", "string"),
    ("price", "string"), ("user_id", "string"), ("user_session", "string"),
    ("batch_id", "string"), ("ingestion_mode", "string"),
    ("ingested_at", "timestamp"), ("source_error", "string"), ("raw_payload", "string"),
]
MANIFEST_FIELDS = [
    ("batch_id", "string"), ("source_id", "string"), ("source_file_id", "string"),
    ("source_uri", "string"), ("checksum", "string"), ("chunk_uri", "string"),
    ("chunk_checksum", "string"), ("event_date", "date"), ("ingestion_mode", "string"),
    ("raw_bytes", "bigint"), ("record_count", "bigint"), ("status", "string"),
    ("created_at", "timestamp"), ("completed_at", "timestamp"), ("error_message", "string")
]
IMMUTABLE = [n for n, _ in MANIFEST_FIELDS[:11]]
RAW = [n for n, _ in EVENT_FIELDS if n != "ingested_at"]
ADVANCED = ("BRONZE_READY", "SILVER_READY", "PUBLISHED")
STATUSES = ("PREPARED", "FAILED") + ADVANCED


def require(ok, message):
    if not ok:
        raise ValueError(message)


def ddl(fields):
    return ", ".join(name + " " + typ for name, typ in fields)


def check_bid(bid):
    require(isinstance(bid, str) and re.fullmatch(r"b_[0-9a-f]{64}", bid), "Invalid batch_id")


def rooted_uri(uri, root, folder):
    """Only paths inside the configured Lakehouse, never arbitrary local/HDFS paths."""
    require(isinstance(uri, str), "URI must be string")
    u, r = urlsplit(uri), urlsplit(root)
    require(u.scheme == r.scheme and u.netloc == r.netloc and
            u.path.startswith(r.path.rstrip("/") + "/" + folder + "/") and
            all(p not in ("", ".", "..") for p in u.path.split("/")[1:]) and
            not u.query and not u.fragment and "%" not in u.path,
            "URI outside configured " + folder + ": " + uri)


def validate_descriptor(d, root):
    require(set(d) == set(IMMUTABLE) | {"chunk_bytes", "manifest_sha256"},
            "Unexpected registration descriptor fields")
    check_bid(d["batch_id"])
    require(d["source_id"] in SOURCES, "Unknown source")
    for k in ("source_file_id", "checksum", "chunk_checksum", "manifest_sha256"):
        require(isinstance(d[k], str) and re.fullmatch(r"[0-9a-f]{64}", d[k]),
                "Invalid SHA256: " + k)
    require(d["checksum"] == d["source_file_id"], "Raw checksum mismatch")
    require(d["ingestion_mode"] in ("historical", "incremental", "replay"), "Invalid mode")
    if d["event_date"] is not None:
        require(date.fromisoformat(d["event_date"]).isoformat() == d["event_date"], "Invalid day")
    for k in ("raw_bytes", "record_count", "chunk_bytes"):
        require(type(d[k]) is int and 0 < d[k] < 2**63, "Invalid " + k)
    require(d["record_count"] <= 50000, "Chunk exceeds 50000 rows")
    rooted_uri(d["source_uri"], root, "source")
    rooted_uri(d["chunk_uri"], root, "staging")
    require(d["chunk_uri"].endswith("/" + d["batch_id"] + ".jsonl.gz"), "Wrong chunk URI")


def file_info(spark, uri):
    j = spark._jvm
    p = j.org.apache.hadoop.fs.Path(uri)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    st = fs.getFileStatus(p)
    require(st.isFile(), "Not a file: " + uri)
    return fs, p, int(st.getLen())


def check_chunk(spark, uri, sha, size=None):
    fs, p, n = file_info(spark, uri)
    require(size is None or n == size, "Chunk byte size mismatch")
    stream = fs.open(p)
    try:
        actual = str(spark._jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream))
    finally:
        stream.close()
    require(actual == sha, "Chunk SHA256 mismatch: " + uri)
    return n


def qualified(spark, uri):
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    u = p.getFileSystem(
        spark._jsc.hadoopConfiguration()
    ).makeQualified(p).toUri().normalize()
    return (
        str(u.getScheme() or "").lower(),
        str(u.getAuthority() or ""),
        str(u.getPath()).rstrip("/")
    )


def assert_contract(spark, config):
    root = config["storage"]["root"].rstrip("/")
    for name, fields in (("events", EVENT_FIELDS), ("ingestion_manifest", MANIFEST_FIELDS)):
        table = "bronze." + name
        actual = [(f.name, f.dataType.simpleString()) for f in spark.table(table).schema]
        require(actual == fields, "Schema mismatch: " + table)
        detail = spark.sql("DESCRIBE DETAIL " + table).select("format", "location").first()
        require(detail["format"] == "delta" and qualified(spark, detail["location"]) ==
                qualified(spark, root + "/tables/bronze/" + name), f"Wrong Delta location: {table}; actual={detail['location']}; expected={root}/tables/bronze/{name}; format={detail['format']}")


def manifest_row(spark, bid, required=True):
    from pyspark.sql import functions as F
    check_bid(bid)
    rows = spark.table("bronze.ingestion_manifest").where(F.col("batch_id") == bid).take(2)
    require(len(rows) <= 1, "Duplicate manifest key")
    require(rows or not required, "Batch not registered: " + bid)
    return rows[0].asDict() if rows else None


def read_descriptor(spark, config, bid):
    root = config["storage"]["root"].rstrip("/")
    check_bid(bid)
    uri = root + "/staging/_registration/" + bid + ".json"
    _, _, n = file_info(spark, uri)
    require(0 < n <= 16384, "Registration descriptor exceeds 16 KiB")
    lines = spark.read.text(uri, wholetext=True).take(2)
    require(len(lines) == 1, "Expected one descriptor")
    d = json.loads(lines[0]["value"])
    validate_descriptor(d, root)
    require(d["batch_id"] == bid, "Descriptor batch_id mismatch")
    return d


def register(spark, config, bid):
    from pyspark.sql import functions as F
    assert_contract(spark, config)
    d = read_descriptor(spark, config, bid)
    file_info(spark, d["source_uri"])  # raw hash verified independently before transfer
    check_chunk(spark, d["chunk_uri"], d["chunk_checksum"], d["chunk_bytes"])
    row = {k: d[k] for k in IMMUTABLE}
    row["event_date"] = date.fromisoformat(row["event_date"]) if row["event_date"] else None
    before = manifest_row(spark, bid, required=False)
    if before:
        require(all(before[k] == row[k] for k in IMMUTABLE), "Immutable manifest conflict")
        require(before["status"] in STATUSES, "Unknown status")
        return {"batch_id": bid, "action": "NOOP", "status": before["status"]}
    src = spark.createDataFrame([tuple(row[k] for k in IMMUTABLE)], ddl(MANIFEST_FIELDS[:11]))
    src = (src.withColumn("status", F.lit("PREPARED"))
           .withColumn("created_at", F.current_timestamp())
           .withColumn("completed_at", F.lit(None).cast("timestamp"))
           .withColumn("error_message", F.lit(None).cast("string")))
    src.createOrReplaceTempView("_etl06_register")
    spark.sql("""MERGE INTO bronze.ingestion_manifest t USING _etl06_register s
                 ON t.batch_id = s.batch_id WHEN NOT MATCHED THEN INSERT *""")
    after = manifest_row(spark, bid)
    require(all(after[k] == row[k] for k in IMMUTABLE) and after["status"] == "PREPARED",
            "Manifest registration postcheck failed")
    return {"batch_id": bid, "action": "INSERT", "status": after["status"]}


def validate_existing(spark, config, m):
    root = config["storage"]["root"].rstrip("/")
    d = {k: m[k] for k in IMMUTABLE}
    d["event_date"] = d["event_date"].isoformat() if d["event_date"] else None
    descriptor = read_descriptor(spark, config, m["batch_id"])
    require(all(d[k] == descriptor[k] for k in IMMUTABLE), "Manifest/descriptor mismatch")
    require(m["status"] in STATUSES, "Unexpected status")
    file_info(spark, m["source_uri"])
    check_chunk(spark, m["chunk_uri"], m["chunk_checksum"], descriptor["chunk_bytes"])
    return root


def ingest(spark, config, bid, write=True):
    """read and check one chunk; write=False requires a fully committed matching batch."""
    from functools import reduce
    from pyspark.sql import functions as F
    assert_contract(spark, config)
    m = manifest_row(spark, bid)
    validate_existing(spark, config, m)
    # Gzip auto-decoded by Spark. All nine raw business fields stay STRING.
    s = spark.read.schema(ddl([(n, t) for n, t in EVENT_FIELDS if n != "ingested_at"])) \
        .option("mode", "FAILFAST").json(m["chunk_uri"]).persist()
    try:
        # Canonical JSON of [ASCII source, hex digest, integer row], same as identity.py.
        canonical = F.concat(F.lit('["'), F.col("source_id"), F.lit('","'),
                             F.col("source_file_id"), F.lit('",'),
                             F.col("source_row_number").cast("string"), F.lit("]"))
        checks = [F.col(k).eqNullSafe(F.lit(m[k])) for k in
                  ("source_id", "source_file_id", "batch_id", "ingestion_mode")]
        checks += [F.col("source_row_number").isNotNull(), F.col("source_row_number") > 0,
                   F.col("event_id").isNotNull(), F.col("event_id").eqNullSafe(F.sha2(canonical, 256)),
                   F.col("source_error").isNull() | ((F.col("source_error") == "FIELD_COUNT") &
                                                     F.col("raw_payload").isNotNull())]
        ok = reduce(lambda a,b: a & b, checks)
        stats = s.agg(F.count("*").alias("n"), F.countDistinct("event_id").alias("u"),
                      F.sum(F.when(F.coalesce(ok, F.lit(False)), 0).otherwise(1)).alias("bad"),
                      F.sum(F.when(F.col("source_error").isNotNull(), 1).otherwise(0)).alias("structural")).first()
        n = m["record_count"]
        require(stats["n"] == n == stats["u"] and stats["bad"] == 0,
                "Chunk count/identity/metadata validation failed")
        t = spark.table("bronze.events")
        joined = t.alias("t").join(s.alias("s"), F.col("t.event_id") == F.col("s.event_id"))
        equal = reduce(lambda a,b: a & b, [F.col("t." + k).eqNullSafe(F.col("s." + k)) for k in RAW])
        require(not joined.where(~equal | F.col("t.ingested_at").isNull()).take(1),
                "Immutable event_id payload/metadata conflict")
        ids = s.select("event_id")
        already = t.where(F.col("batch_id") == bid)
        require(not already.select("event_id").join(ids, "event_id", "left_anti").take(1),
                "Unexpected event already in batch")
        old_count = already.count()
        missing = ids.join(t.select("event_id"), "event_id", "left_anti").count()
        require(old_count + missing == n, "Duplicate target key or incompatible batch ownership")
        if m["status"] in ADVANCED or not write:
            require(missing == 0 and m["status"] in ADVANCED, "Committed manifest has missing data")
        elif missing:
            s.withColumn("ingested_at", F.current_timestamp()).select(*[k for k,_ in EVENT_FIELDS]) \
                .createOrReplaceTempView("_etl06_events")
            spark.sql("""MERGE INTO bronze.events t USING _etl06_events s
                         ON t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT *""")
        after = spark.table("bronze.events").where(F.col("batch_id") == bid)
        agg = after.agg(F.count("*").alias("n"), F.countDistinct("event_id").alias("u"),
                        F.min("ingested_at").alias("first"), F.max("ingested_at").alias("last")).first()
        require(agg["n"] == agg["u"] == n and agg["first"] is not None, "Bronze count postcheck failed")
        verified = after.alias("t").join(s.alias("s"), F.col("t.event_id") == F.col("s.event_id"))
        require(not verified.where(~equal | F.col("t.ingested_at").isNull()).take(1) and
                verified.count() == n, "Bronze payload postcheck failed")
        if write and m["status"] in ("PREPARED", "FAILED"):
            # A crash after events MERGE but before state transition is safely retryable.
            spark.sql(f"""UPDATE bronze.ingestion_manifest
                 SET status = 'BRONZE_READY', completed_at = current_timestamp(), error_message = NULL
                 WHERE batch_id = '{bid}' AND status IN ('PREPARED','FAILED')""")
        final = manifest_row(spark, bid)
        require(final["status"] in ADVANCED, "Bronze state transition failed")
        return {"batch_id": bid, "source_id": m["source_id"], "source_file_id": m["source_file_id"],
                "event_date": str(m["event_date"]) if m["event_date"] else None,
                "ingestion_mode": m["ingestion_mode"], "chunk_uri": m["chunk_uri"],
                "chunk_checksum": m["chunk_checksum"], "record_count": n,
                "before": old_count, "inserted": missing, "after": agg["n"],
                "distinct_event_ids": agg["u"], "source_error_records": stats["structural"],
                "first_ingested_at": str(agg["first"]), "last_ingested_at": str(agg["last"]),
                "status": final["status"], "action": "INSERT" if missing else "NOOP"}
    finally:
        s.unpersist()


def mark_failed(spark, config, bid, error):
    """Do not regress an advanced batch. Best effort; original error remains fatal."""
    assert_contract(spark, config)
    row = manifest_row(spark, bid, required=False)
    if row and row["status"] in ("PREPARED", "FAILED"):
        # Encode message to avoid interpolation of untrusted SQL text; batch id validated.
        msg = str(error)[:1000].encode("utf-8", errors="replace").hex()
        spark.sql(f"""UPDATE bronze.ingestion_manifest
            SET status='FAILED', error_message=decode(unhex('{msg}'),'UTF-8')
            WHERE batch_id='{bid}' AND status IN ('PREPARED','FAILED')""")
