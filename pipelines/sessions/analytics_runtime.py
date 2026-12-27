"""Runtime checks shared by the TV3 Silver and Gold staging jobs."""
import re

from common.bronze import qualified


def validate_config(config):
    analytics = config["analytics"]
    if (config["project"]["timezone"] != "UTC" or analytics["strict_order"] is not True
            or analytics["session_timeout_minutes"] != 30):
        raise ValueError("Analytics requires UTC, strict order and a 30-minute session timeout")
    mode = config["mode"]
    master = config["spark"]["master"]
    if mode == "local" and master.startswith("local["):
        return
    if (mode == "cluster" and master == "yarn" and config["spark"]["deploy_mode"] == "client"
            and config["storage"]["root"].startswith("hdfs://")):
        return
    raise ValueError("Expected local Spark or YARN client with HDFS")


def guard(spark, batch, config, tables, *, checked_tables=None):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,120}", batch):
        raise ValueError("Invalid batch ID")
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("ANA05–08 requires UTC")
    master = spark.sparkContext.master
    if config is None:
        # The isolated fixture calls the transformations directly.
        if not master.startswith("local["):
            raise ValueError("Cluster execution requires explicit config")
        return
    validate_config(config)
    if master != config["spark"]["master"]:
        raise ValueError("Spark master differs from config")
    if master == "yarn" and spark.sparkContext.getConf().get("spark.submit.deployMode") != "client":
        raise ValueError("YARN client deployment required")
    root = config["storage"]["root"].rstrip("/")
    for name in tables:
        expected = root + "/tables/" + name.replace(".", "/")
        key = (name, expected)
        if checked_tables is not None and key in checked_tables:
            continue
        detail = spark.sql("DESCRIBE DETAIL " + name).first()
        if detail.format != "delta" or qualified(spark, detail.location) != qualified(spark, expected):
            raise ValueError("Wrong Delta location or format: " + name)
        if checked_tables is not None:
            checked_tables.add(key)
