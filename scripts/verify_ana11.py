"""ANA11: session identities, UTC conversion, missing IDs and distinct grain."""
from pipelines.gold.hourly_behavior import hourly_behavior
from pipelines.sessions.reconstruct_sessions import prepare


def verify(spark):
    raw = spark.sql("""
        SELECT source_id, user_id, sid AS user_session, event_type, CAST(ts AS TIMESTAMP) AS event_time
        FROM VALUES
          ('multi_category',1,'s','view','2019-10-03T23:59:59Z'),
          ('multi_category',1,'s','view','2019-10-04T07:00:00+07:00'),
          ('multi_category',1,' s ','view','2019-10-04T00:00:01Z'),
          ('multi_category',2,'s','view','2019-10-04T00:00:02Z'),
          ('multi_category',2,' ','view','2019-10-04T00:59:59Z'),
          ('multi_category',2,NULL,'purchase','2019-10-04T00:00:03Z'),
          ('multi_category',1,'s','view','2019-10-04T01:00:00Z'),
          ('cosmetics',1,'s','view','2019-10-04T00:00:01Z')
        AS t(source_id,user_id,sid,event_type,ts)
    """)
    frame = prepare(raw)
    rows = hourly_behavior(frame, "edge").collect()
    assert len(rows) == 5 and all(r.run_id == "edge" for r in rows)
    assert {(r.source_id, str(r.event_date), r.hour_of_day, r.event_type): tuple(r[-3:])
            for r in rows} == {
        ("multi_category","2019-10-03",23,"view"): (1,1,0),
        ("multi_category","2019-10-04",0,"view"): (4,2,1),
        ("multi_category","2019-10-04",0,"purchase"): (1,0,1),
        ("multi_category","2019-10-04",1,"view"): (1,1,0),
        ("cosmetics","2019-10-04",0,"view"): (1,1,0)}
    alt = spark.newSession()
    alt.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    try:
        hourly_behavior(alt.range(1), "bad_zone")
    except ValueError as exc:
        assert "UTC" in str(exc)
    else:
        raise AssertionError("Non-UTC session accepted")
    print("PASS ANA11 8 events, 5 UTC buckets, 2 missing IDs, trim, midnight, offset, user/source isolation", flush=True)


def verify_snapshot(data, late):
    rows = data["gold.hourly_behavior"]
    assert all(str(r["event_date"]) == "2019-10-03" and r["missing_session_events"] == 0 for r in rows)
    actual = {(r["source_id"],r["hour_of_day"],r["event_type"]):
              (r["event_count"], r["distinct_sessions"]) for r in rows}
    assert actual == {
        ("multi_category",8,"view"): (3,3), ("multi_category",8,"cart"): (2,2),
        ("multi_category",8,"purchase"): (2+late,2+late),
        ("cosmetics",9,"view"): (1,1), ("cosmetics",9,"cart"): (1,1),
        ("cosmetics",9,"remove_from_cart"): (1,1)}
    print(f"PASS ANA11 six UTC buckets, {10+late} events, distinct sessions per type", flush=True)
