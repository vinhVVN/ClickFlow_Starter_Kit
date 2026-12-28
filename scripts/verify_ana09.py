"""ANA09: weighted category benchmarks and drop-off boundaries on local Spark."""
from datetime import date
from math import isclose

from pipelines.gold.build_gold_analytics import finalized_pairs, product_performance, product_dropoffs


def verify(spark):
    # Product A is just at the threshold, B just below it. D has no views.
    pairs = spark.sql("""
        SELECT source_id, day AS session_date, product_key, i < n AS is_finalized,
               IF(i < v, timestamp'2019-10-03 00:00:00', NULL) AS first_view_time,
               i < c AS has_ordered_view_cart, i < p AS has_ordered_funnel,
               IF(i < p OR product_key='D',1L,0L) AS purchase_count
        FROM VALUES
          ('multi_category',date'2019-10-03','A',100,100,40,10),
          ('multi_category',date'2019-10-03','B',99,99,0,0),
          ('multi_category',date'2019-10-03','C',50,50,50,50),
          ('multi_category',date'2019-10-03','D',1,0,0,0),
          ('multi_category',date'2019-10-04','A',1,1,1,1),
          ('cosmetics',date'2019-10-03','A',1,1,1,0)
        AS t(source_id,day,product_key,n,v,c,p)
        LATERAL VIEW explode(sequence(0,n)) e AS i
    """)
    dim = spark.sql("""
        SELECT * FROM VALUES ('multi_category','A','phones','demo'),
        ('multi_category','B','phones','demo'), ('multi_category','C','phones','demo'),
        ('cosmetics','A','phones','other') AS t(source_id,product_key,category_code,brand)
    """)
    base = finalized_pairs(pairs, dim)
    for threshold in [0, -1, True, 1.5]:
        try:
            product_performance(base, "edge", threshold)
        except ValueError:
            continue
        raise AssertionError("Invalid sample threshold accepted")
    rows = product_dropoffs(product_performance(base, "edge", 100)).collect()
    assert len(rows) == 6
    sample = {r.product_key: r for r in rows if r.source_id == "multi_category"
              and r.session_date == date(2019, 10, 3)}
    a, b, c, d = (sample[k] for k in "ABCD")
    assert a.viewed_pairs == 100 and a.brand == "demo" and a.is_low_conversion
    assert isclose(a.category_conversion_rate, 60/249) and isclose(a.conversion_gap, .1-60/249)
    assert (a.lost_before_cart, a.lost_after_cart) == (60, 30)
    assert isclose(a.view_to_cart_dropoff, .6) and isclose(a.cart_to_purchase_dropoff, .75)
    assert b.viewed_pairs == 99 and b.conversion_gap < 0 and not b.is_low_conversion
    assert b.cart_to_purchase_rate is None and b.cart_to_purchase_dropoff is None
    assert c.conversion_rate == 1 and c.conversion_gap > 0 and not c.is_low_conversion
    assert d.direct_purchase_pairs == 1 and d.category_code == d.brand == "unknown"
    assert d.conversion_rate is d.category_conversion_rate is d.conversion_gap is None
    assert d.view_to_cart_dropoff is None and d.is_low_conversion is False
    assert all(r.conversion_gap == 0 for r in rows if r not in sample.values())
    print("PASS ANA09 weighted 60/249, threshold 99/100, drop-offs 60/30, NULL rates, cohorts", flush=True)


def verify_snapshot(data, late):
    products = data["gold.product_performance"]
    assert len(products) == 3
    counts = ("viewed_pairs", "cart_after_view_pairs", "purchased_after_cart_pairs", "direct_purchase_pairs")
    for name in ["gold.funnel_daily", "gold.funnel_by_category"]:
        for row in data[name]:
            cohort = [r for r in products if all(r[k] == row[k] for k in
                      ("run_id", "source_id", "session_date", "category_code") if k in row)]
            assert all(sum(r[k] for r in cohort) == row[k] for k in counts)
            if "category_code" in row:
                assert all(r["category_conversion_rate"] == row["conversion_rate"] for r in cohort)
    by_product = {r["product_key"]: r for r in products}
    assert by_product["multi_category:101"]["conversion_rate"] == (1 + late)/3
    assert by_product["multi_category:102"]["conversion_rate"] is None
    assert by_product["multi_category:102"]["direct_purchase_pairs"] == 1
    assert not any(r["is_low_conversion"] for r in products)
    print(f"PASS ANA09 three products match daily/category funnels 4/3/{1+late}", flush=True)
