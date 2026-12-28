"""Optional ANA02 BR11 sensitivity analysis only. Never writes the Gold contract."""
from pyspark.sql import functions as F


def window_status(prepared, progress):
    """Each eligible key is a session-product in a contiguous source range."""
    keys = ["source_id", "session_key", "product_key"]
    pairs = prepared.where("session_key IS NOT NULL")
    carts = pairs.where("event_type='cart'").groupBy(*keys).agg(F.min("event_time").alias("cart"))
    purchases = pairs.where("event_type='purchase'").select(*keys, F.col("event_time").alias("p"))
    times = (carts.join(purchases,keys,"left").groupBy(*keys,"cart")
             .agg(F.min(F.when(F.col("p")>F.col("cart"),F.col("p"))).alias("bought"),
                  F.count_if(F.expr("p=cart")).alias("ties")))
    data = times.join(progress,"source_id","left").withColumn("deadline",F.expr("cart + interval 6 hours"))
    observed = F.expr("cart >= coverage_start AND deadline < complete_through")
    status = (F.when(~F.coalesce(observed,F.lit(False)),"insufficient")
              .when(F.expr("bought <= deadline"),"converted")
              .when(F.expr("ties > 0"),"ambiguous").otherwise("abandoned"))
    return data.select(*keys,F.to_date("cart").alias("cart_date"),status.alias("status"))
