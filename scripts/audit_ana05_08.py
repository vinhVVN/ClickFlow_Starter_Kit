"""Independent fixture oracle. Compare every exported Delta field with the raw CSV fixtures."""
import json
import sys
from collections import defaultdict, Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT/"tests")]
from reference_logic import events

FIX = ROOT/"tests/fixtures"
OUT = ROOT/"results/ana05_08"
SPEC = json.loads((ROOT/"contracts/tables.json").read_text())["tables"]


def groups(rows, *fields):
    result = defaultdict(list)
    for row in rows:
        result[tuple(row[k] for k in fields)].append(row)
    return result


def counts(group):
    c = Counter(r["event_type"] for r in group)
    return {k.split("_")[0]+"_count": c[k] for k in ("view","cart","remove_from_cart","purchase")}


def ratio(n, d):
    return n/d if d else None


def expected(rows, batch):
    tables = defaultdict(list)
    for r in rows:
        r["time"] = str(r["ts"].replace(tzinfo=None))
    for (key,),g in groups(rows,"session_key").items():
        start,end = min(r["ts"] for r in g),max(r["ts"] for r in g)
        source = g[0]["source_id"]
        day = str(start.date())
        tables["silver.fact_sessions"].append(dict(session_key=key,source_id=source,
            user_key=source+":"+g[0]["user_id"],session_start=str(start.replace(tzinfo=None)),
            session_end=str(end.replace(tzinfo=None)),session_date=day,duration_seconds=int((end-start).total_seconds()),
            event_count=len(g),**counts(g),unique_products=len({r["product_key"] for r in g}),
            has_purchase=any(r["event_type"]=="purchase" for r in g),is_finalized=True,is_censored=False,
            updated_batch_id=batch))
        for (product,),p in groups(g,"product_key").items():
            def first(action, after=""):
                return min((r["time"] for r in p if r["event_type"]==action and after is not None
                            and r["time"]>after),default=None)
            view,cart = first("view"),first("cart")
            vc = first("cart",view)
            vcp = first("purchase",vc)
            tables["silver.fact_session_products"].append(dict(session_key=key,product_key=product,
                source_id=source,session_date=day,first_view_time=view,first_cart_time=cart,
                first_cart_after_view_time=vc,first_purchase_after_cart_time=vcp,
                first_purchase_after_any_cart_time=first("purchase",cart),**counts(p),
                has_ordered_view_cart=bool(vc),has_ordered_funnel=bool(vcp),is_finalized=True,updated_batch_id=batch))
    categories = {}
    for (product,),g in groups(rows,"product_key").items():
        r = max(g,key=lambda e:(e["time"],e["event_id"]))
        categories[product] = r["category_code"]
        tables["silver.dim_products"].append(dict(product_key=product,source_id=r["source_id"],
            product_id=int(r["product_id"]),category_id=int(r["category_id"]),category_code=r["category_code"],
            brand=r["brand"],metadata_event_time=r["time"],updated_batch_id=batch))
    pairs = [dict(r,category_code=categories[r["product_key"]]) for r in tables["silver.fact_session_products"]]
    for by_cat in (False,True):
        fields = ["source_id","session_date"] + (["category_code"] if by_cat else [])
        for key,g in groups(pairs,*fields).items():
            dims = dict(zip(fields,key),run_id=batch)
            v = sum(bool(r["view_count"]) for r in g)
            c = sum(r["has_ordered_view_cart"] for r in g)
            p = sum(r["has_ordered_funnel"] for r in g)
            direct = sum(bool(r["purchase_count"]) and not r["has_ordered_funnel"] for r in g)
            tables["gold.funnel_by_category" if by_cat else "gold.funnel_daily"].append(dict(**dims,
                viewed_pairs=v,cart_after_view_pairs=c,purchased_after_cart_pairs=p,direct_purchase_pairs=direct,
                view_to_cart_rate=ratio(c,v),cart_to_purchase_rate=ratio(p,c),conversion_rate=ratio(p,v)))
            if by_cat:
                d = sum(bool(r["cart_count"]) for r in g)
                b = sum(bool(r["first_purchase_after_any_cart_time"]) for r in g)
                tables["gold.cart_abandonment"].append(dict(**dims,cart_pairs=d,purchased_after_any_cart_pairs=b,
                    abandoned_pairs=d-b,remove_pairs=sum(bool(r["remove_count"]) for r in g),abandonment_rate=ratio(d-b,d)))
    return tables


def main():
    rows = events(FIX/"multi.csv","multi_category")+events(FIX/"cosmetics.csv","cosmetics")
    batch = json.loads((ROOT/"results/etl04/etl04_fixture_sample.json").read_text())["rows"][0]["batch_id"]
    for label in ("initial","late","retry"):
        if label=="late":
            rows.extend(events(FIX/"late_multi.csv","multi_category"))
            batch = "late_test"
        actual = json.loads((OUT/(label+".json")).read_text())
        oracle = expected(rows,batch)
        if actual.keys()!=oracle.keys():
            raise AssertionError("Table set differs")
        for name,records in oracle.items():
            want = sorted(records,key=lambda r:tuple(r[k] for k in SPEC[name]["key"]))
            if actual[name]!=want:
                raise AssertionError((label,name,actual[name],want))
            print("PASS",label,name,len(records),"rows",len(records[0]),"fields each")


if __name__=="__main__":
    main()
