"""ETL07: deterministic Bronze -> typed Silver candidates, no persistent writes.

ETL08/09 must reuse classify()/split(), not parse source CSV again.
Contract 1.0. All expressions are native Spark SQL, no row-wise Python UDF.
"""
from common.identity import SOURCES
from common.bronze import require, assert_contract, check_bid

FACT_FIELDS = [
    ("event_id","string"), ("source_id","string"), ("event_time","timestamp"),
    ("event_date","date"), ("event_type","string"), ("product_id","bigint"),
    ("category_id","bigint"), ("category_code","string"), ("brand","string"),
    ("price","decimal(18,4)"), ("user_id","bigint"), ("user_session","string"),
    ("user_key","string"), ("product_key","string"), ("session_missing","boolean"),
    ("price_valid","boolean"), ("batch_id","string"), ("ingested_at","timestamp"),
]
EVENT_TYPES = ("view","cart","remove_from_cart","purchase")
RAW_FIELDS = ("event_time","event_type","product_id","category_id","category_code",
              "brand","price","user_id","user_session")


def classify(raw):
    """Preserve original fields; add typed _* columns and a single reason per event.
    Metadata invariants are checked by read_ready(); they aren't business DQ.
    """
    from pyspark.sql import functions as F
    spark = raw.sparkSession
    require(spark.conf.get("spark.sql.session.timeZone") == "UTC", "Require UTC Spark session")
    require(spark.conf.get("spark.sql.timestampType") == "TIMESTAMP_LTZ", "Require TIMESTAMP_LTZ")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

    def nonblank(col):
        v = F.trim(F.col(col))
        return F.when(v != "", v)
    def integer(col):
        return F.when(F.trim(F.col(col)).rlike(r"^[+-]?[0-9]+$"),
                      F.expr(f"try_cast(trim(`{col}`) as BIGINT)"))
    p = F.trim(F.col("price"))
    # Only plain decimal notation in these sources. Reject negative nonzero
    # BEFORE rounding (e.g. -0.00001 must not become valid zero).
    valid_syntax = p.rlike(r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)$")
    negative = p.rlike(r"^-.*[1-9]")
    price = F.when(valid_syntax & ~negative,
                   F.expr("try_cast(trim(price) as DECIMAL(18,4))"))
    time = F.trim(F.col("event_time"))
    timestamp = F.when(time.rlike(r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} UTC$"),
                       F.try_to_timestamp(time, F.lit("yyyy-MM-dd HH:mm:ss 'UTC'")))
    c = (raw.withColumn("_event_time", timestamp)
         .withColumn("_event_date", F.to_date("_event_time"))
         .withColumn("_event_type", F.lower(nonblank("event_type")))
         .withColumn("_product_id", integer("product_id"))
         .withColumn("_category_id", integer("category_id"))
         .withColumn("_user_id", integer("user_id"))
         .withColumn("_category_code", F.coalesce(F.lower(nonblank("category_code")), F.lit("unknown")))
         .withColumn("_brand", F.coalesce(F.lower(nonblank("brand")), F.lit("unknown")))
         .withColumn("_user_session", nonblank("user_session"))
         .withColumn("_price", price)
         .withColumn("_session_missing", F.col("_user_session").isNull())
         .withColumn("_price_valid", F.col("_price").isNotNull())
         .withColumn("_category_parse_error", nonblank("category_id").isNotNull() & F.col("_category_id").isNull()))
    reasons = [
        (F.col("source_error").isNotNull(), "SOURCE_STRUCTURE_ERROR"),
        (F.col("_event_time").isNull(), "INVALID_EVENT_TIME"),
        (~F.coalesce(F.col("_event_type").isin(*EVENT_TYPES), F.lit(False)), "INVALID_EVENT_TYPE"),
        (F.col("_user_id").isNull(), "INVALID_USER_ID"),
        (F.col("_product_id").isNull(), "INVALID_PRODUCT_ID"),
    ]
    # concat_ws ignores NULL; multiple errors kept in ONE reason string.
    c = c.withColumn("_reason", F.concat_ws("|", *[F.when(cond, F.lit(name)) for cond,name in reasons]))
    return c


def split(c):
    """Return two DataFrames; neither is committed. Caller controls publication."""
    from pyspark.sql import functions as F
    valid = c.where(F.col("_reason") == "")
    result = valid.select(
        "event_id", "source_id", F.col("_event_time").alias("event_time"),
        F.col("_event_date").alias("event_date"), F.col("_event_type").alias("event_type"),
        F.col("_product_id").alias("product_id"), F.col("_category_id").alias("category_id"),
        F.col("_category_code").alias("category_code"), F.col("_brand").alias("brand"),
        F.col("_price").alias("price"), F.col("_user_id").alias("user_id"),
        F.col("_user_session").alias("user_session"),
        F.concat(F.col("source_id"), F.lit(":"), F.col("_user_id").cast("string")).alias("user_key"),
        F.concat(F.col("source_id"), F.lit(":"), F.col("_product_id").cast("string")).alias("product_key"),
        F.col("_session_missing").alias("session_missing"), F.col("_price_valid").alias("price_valid"),
        "batch_id","ingested_at")
    require([(f.name, f.dataType.simpleString()) for f in result.schema] == FACT_FIELDS,
            "Silver schema mismatch")
    # Candidate payload for ETL08, NOT a committed quarantine table.
    rejected = c.where(F.col("_reason") != "").select(
        "event_id","source_id","batch_id", F.col("_reason").alias("reason"),
        F.coalesce(F.col("raw_payload"), F.to_json(F.struct(*RAW_FIELDS),
                  options={"ignoreNullFields":"false"})).alias("raw_payload"))
    return result, rejected


def read_ready(spark, config, batch_ids):
    """Read named Bronze tables only, verify manifest and identity, fail closed."""
    from pyspark.sql import functions as F
    require(0 < len(batch_ids) <= 7 and len(set(batch_ids)) == len(batch_ids),
            "Require one batch (or <=7 isolated fixture batches)")
    for bid in batch_ids: check_bid(bid)
    assert_contract(spark, config)
    m = spark.table("bronze.ingestion_manifest").where(F.col("batch_id").isin(*batch_ids))
    ms = m.select("batch_id","record_count","source_id","source_file_id","source_uri",
                  "event_date","ingestion_mode","status").take(len(batch_ids)+1)
    require(len(ms) == len(batch_ids) and len({x.batch_id for x in ms}) == len(ms),
            "Missing or duplicate manifest")
    require(all(x.status in ("BRONZE_READY","SILVER_READY","PUBLISHED") and
                x.source_id in SOURCES and 0 < x.record_count <= 50000 for x in ms),
            "Manifest not ready or bad source/count")
    raw = spark.table("bronze.events").where(F.col("batch_id").isin(*batch_ids))
    # Compare raw metadata to registered manifest.
    expected = m.select("batch_id", F.col("source_id").alias("_msource"),
                        F.col("source_file_id").alias("_mfile"),
                        F.col("ingestion_mode").alias("_mmode"))
    joined = raw.join(expected, "batch_id")
    canon = F.concat(F.lit('["'),F.col("source_id"),F.lit('","'),
                     F.col("source_file_id"),F.lit('",'),F.col("source_row_number").cast("string"),F.lit("]"))
    ok = (F.col("source_id").eqNullSafe(F.col("_msource")) &
          F.col("source_file_id").eqNullSafe(F.col("_mfile")) &
          F.col("ingestion_mode").eqNullSafe(F.col("_mmode")) &
          F.col("source_row_number").isNotNull() & (F.col("source_row_number") > 0) &
          F.col("event_id").isNotNull() & F.col("event_id").eqNullSafe(F.sha2(canon,256)) &
          F.col("ingested_at").isNotNull())
    stats = joined.groupBy("batch_id").agg(
        F.count("*").alias("n"), F.countDistinct("event_id").alias("unique"),
        F.sum(F.when(F.coalesce(ok,F.lit(False)),0).otherwise(1)).alias("bad")).collect()
    expected_n = {x.batch_id:x.record_count for x in ms}
    require(len(stats) == len(ms) and all(x.n == x["unique"] == expected_n[x.batch_id] and x.bad == 0 for x in stats),
            "Bronze count / event identity / manifest metadata mismatch")
    if len(batch_ids) > 1:
        require(raw.select("event_id").distinct().count() == sum(expected_n.values()), "Cross-batch duplicate")
    return raw, [x.asDict() for x in ms]


def preview(spark, config, batch_ids, scope, fixture=False):
    """Read, transform, reconcile and show bounded samples. No Delta writes."""
    from datetime import datetime, timezone
    from pyspark.sql import functions as F
    raw, manifests = read_ready(spark,config,batch_ids)
    c = classify(raw).persist()
    try:
        good, bad = split(c)
        by = c.groupBy("source_id").agg(
            F.count("*").alias("input"),
            F.sum(F.when(F.col("_reason") == "",1).otherwise(0)).alias("valid"),
            F.sum(F.when(F.col("_reason") != "",1).otherwise(0)).alias("rejected"),
            F.sum(F.when((F.col("_reason") == "") & ~F.col("_price_valid"),1).otherwise(0)).alias("valid_price_invalid"),
            F.sum(F.when((F.col("_reason") == "") & F.col("_session_missing"),1).otherwise(0)).alias("valid_session_missing"),
            F.sum(F.when(F.col("_category_parse_error"),1).otherwise(0)).alias("category_parse_errors"),
            F.sum(F.when(F.col("_brand") == "unknown",1).otherwise(0)).alias("brand_unknown"),
            F.sum(F.when(F.col("_category_code") == "unknown",1).otherwise(0)).alias("category_unknown")
        ).orderBy("source_id").collect()
        totals = {k:sum(row[k] for row in by) for k in ("input","valid","rejected")}
        require(totals["input"] == totals["valid"] + totals["rejected"] ==
                sum(x["record_count"] for x in manifests), "Count reconciliation failed")
        if fixture:
            require(totals == {"input":16,"valid":12,"rejected":4}, "Fixture expected 16 = 12 + 4")
            invalid_ids = {x["source_file_id"] for x in manifests if x["source_uri"].endswith("/invalid.csv")}
            require(len(invalid_ids)==1, "Expected invalid fixture")
            rows = c.where(F.col("source_file_id").isin(*invalid_ids)).select(
                "source_row_number","_reason","_price","_price_valid","_session_missing","_brand").collect()
            r = {x.source_row_number:x for x in rows}
            require(set(r)==set(range(1,7)), "Invalid fixture rows missing")
            require("INVALID_EVENT_TIME" in r[1]._reason and "INVALID_EVENT_TYPE" in r[2]._reason
                    and "INVALID_USER_ID" in r[3]._reason and r[4]._reason == ""
                    and r[4]._price is None and not r[4]._price_valid
                    and r[5]._reason == "" and r[5]._session_missing and r[5]._brand=="unknown"
                    and "SOURCE_STRUCTURE_ERROR" in r[6]._reason, "Fixture rule mismatch")
            require(good.where("category_id = 900000000000000001").count() >= 10, "BIGINT lost precision")
            test_keys = {r.user_key for r in good.where("user_id = 1").select("user_key").distinct().collect()}
            require({"multi_category:1","cosmetics:1"}.issubset(test_keys), "Source namespace collision")
        print("\n=== BRONZE BEFORE: schema ===",flush=True)
        raw.printSchema()
        print("=== BRONZE BEFORE: sample ===",flush=True)
        raw.orderBy("source_id","source_file_id","source_row_number").select(
            "source_id","source_row_number","event_time","event_type","product_id","price","brand").show(8,False)
        print("=== SILVER CANDIDATES: schema (not yet committed) ===",flush=True)
        good.printSchema()
        good.orderBy("source_id","event_time","event_id").select(
            "source_id","event_time","event_type","product_id","user_key","price","price_valid","session_missing").show(8,False)
        print("=== BEFORE / AFTER: normalized fields (same event_id) ===",flush=True)
        c.where(F.col("_reason") == "").orderBy("source_id","source_file_id","source_row_number").select(
            F.substring("event_id",1,12).alias("id_prefix"),"source_row_number",
            F.col("event_time").alias("raw_time"),F.col("_event_time").alias("clean_time"),
            F.col("event_type").alias("raw_type"),F.col("_event_type").alias("clean_type"),
            F.col("category_code").alias("raw_category"),F.col("_category_code").alias("clean_category")).show(8,32)
        print("=== BEFORE / AFTER: flagged valid rows (same event_id) ===",flush=True)
        c.where((F.col("_reason")=="") & (~F.col("_price_valid") | F.col("_session_missing") |
                  (F.col("_brand")=="unknown") | (F.col("_category_code")=="unknown") |
                  F.col("_category_parse_error"))).orderBy("source_id","source_file_id","source_row_number").select(
            F.substring("event_id",1,12).alias("id_prefix"),"source_id","source_row_number",
            F.col("price").alias("raw_price"),F.col("_price").alias("clean_price"),
            F.col("brand").alias("raw_brand"),F.col("_brand").alias("clean_brand"),
            "_session_missing","_price_valid").show(8,False)
        print("=== REJECTED CANDIDATES: no row deleted from Bronze ===",flush=True)
        c.where(F.col("_reason")!="").orderBy("source_id","source_file_id","source_row_number").select(
            F.substring("event_id",1,12).alias("id_prefix"),"source_row_number","event_time","event_type","_reason").show(8,False)
        print("=== VALID EVENT TYPE COUNTS ===",flush=True)
        distribution=[x.asDict() for x in good.groupBy("source_id","event_type").count().orderBy("source_id","event_type").collect()]
        for row in distribution: print(row,flush=True)
        print("=== SOURCE RECONCILIATION ===",flush=True)
        for row in by: print(row.asDict(),flush=True)
        return {"task":"ETL07","status":"PASS","scope":scope,"timestamp_utc":datetime.now(timezone.utc).isoformat(),
                "spark_app_id":spark.sparkContext.applicationId,"spark_version":spark.version,
                "lakehouse":config["storage"]["root"],"input_table":"bronze.events",
                "output":"CANDIDATE_DATAFRAMES_ONLY","manifest_status_unchanged":True,
                "batch_ids":batch_ids,"manifests":manifests,
                "counts":totals,"by_source":[x.asDict() for x in by],"valid_event_types":distribution,
                "silver_schema":FACT_FIELDS,"fixture_assertions":("PASS" if fixture else "NOT_APPLICABLE")}
    finally:
        c.unpersist()


def emit(report, path=None):
    import json
    payload=json.dumps(report,ensure_ascii=False,default=str)
    if path is not None:
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(report,indent=2,ensure_ascii=False,default=str)+"\n",encoding="utf-8")
    print("ETL07_RESULT "+payload,flush=True)
