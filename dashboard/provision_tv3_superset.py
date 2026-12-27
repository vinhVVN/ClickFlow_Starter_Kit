"""Create or update the TV3 Superset dashboards. No lakehouse writes."""

import getpass
import http.cookiejar as cj
import json
import os
import urllib.request as u
import urllib.error as er
from pathlib import Path

base = os.environ.get("SUPERSET_URL", "http://cf-master:8090").rstrip("/")
csrf = None
jar = cj.CookieJar()
op = u.build_opener(u.HTTPCookieProcessor(jar))


def req(path, data=None, method=None, auth=None):
    h = {"Content-Type": "application/json"}
    if auth:
        h["Authorization"] = "Bearer " + auth
    if csrf:
        h["X-CSRFToken"] = csrf
    try:
        with op.open(
            u.Request(base + path, None if data is None else json.dumps(data).encode(), h, method=method),
            timeout=65,
        ) as r:
            b = r.read()
            return json.loads(b) if b else None
    except er.HTTPError as e:
        raise RuntimeError(
            f"Superset {method or ('POST' if data else 'GET')} {path} returned HTTP {e.code}"
        ) from None


def main():
    global csrf
    auth = req(
        "/api/v1/security/login",
        {
            "username": os.environ.get("SUPERSET_USERNAME") or input("Superset username: "),
            "password": os.environ.get("SUPERSET_PASSWORD") or getpass.getpass("Superset password: "),
            "provider": "db",
            "refresh": False,
        },
    )["access_token"]
    csrf = req("/api/v1/security/csrf_token/", auth=auth)["result"]


    def api(path, data=None, method=None):
        return req(path, data, method, auth)


    def upsert(kind, name, body, key):
        rows = api("/api/v1/" + kind + "/?q=(page_size:100)")["result"]
        hit = next((r for r in rows if r.get(key) == name), None)
        if hit:
            if kind == "dashboard" and hit.get("published") and not body.get("published"):
                raise RuntimeError("Refusing to turn a published dashboard into a draft")
            objid = hit["id"]
            api("/api/v1/" + kind + "/" + str(objid), body, "PUT")
        else:
            objid = api("/api/v1/" + kind + "/", body, "POST")["id"]
        print(kind, name, objid, flush=True)
        return objid


    def metric(sql, label):
        return {
            "expressionType": "SQL",
            "sqlExpression": sql,
            "label": label,
            "hasCustomLabel": True,
            "optionName": "metric_" + label,
        }


    def ctx(ds, metrics, cols=None, filters=None, extras=None):
        return {
            "datasource": {"id": ds, "type": "table"},
            "force": True,
            "queries": [
                {
                    "time_range": "No filter",
                    "filters": filters or [],
                    "extras": {"having": "", "where": "", "time_grain_sqla": None, **(extras or {})},
                    "columns": cols or [],
                    "metrics": metrics,
                    "orderby": [],
                    "annotation_layers": [],
                    "row_limit": 10000,
                    "series_limit": 0,
                    "order_desc": False,
                    "url_params": {},
                }
            ],
            "result_format": "json",
            "result_type": "full",
        }


    def chart(name, ds, viz, params, metrics, cols=None):
        form = {
            "datasource": str(ds) + "__table",
            "viz_type": viz,
            "time_range": "No filter",
            "adhoc_filters": [],
            "color_scheme": "supersetColors",
            "row_limit": 10000,
            "show_legend": True,
            **params,
        }
        cid = upsert(
            "chart",
            name,
            {
                "slice_name": name,
                "datasource_id": ds,
                "datasource_type": "table",
                "viz_type": viz,
                "params": json.dumps(form, ensure_ascii=False),
                "query_context": json.dumps(ctx(ds, metrics, cols)),
            },
            "slice_name",
        )
        return cid


    # A previously published dashboard can have renamed charts. Protect those
    # resources before the first dataset or chart upsert, not just at the end.
    dashboards = api("/api/v1/dashboard/?q=(page_size:100)")["result"]
    for dashboard in dashboards:
        if dashboard.get("slug") == "tv3-clickflow-business" and dashboard.get("published"):
            raise RuntimeError("TV3 Gold is already published. Use dashboard/ana16_gold_qa.sql to verify it.")

    rows = api("/api/v1/dataset/?q=(page_size:100)")["result"]
    found = next((r for r in rows if r["table_name"] == "TV3_Silver_Sessions_Daily"), None)
    silver = (
        found["id"]
        if found
        else api(
            "/api/v1/dataset/",
            {
                "database": 1,
                "schema": "silver",
                "table_name": "TV3_Silver_Sessions_Daily",
                "sql": Path(__file__).with_name("ana13_silver_daily.sql").read_text(encoding="utf8").strip(),
            },
            "POST",
        )["id"]
    )
    api("/api/v1/dataset/" + str(silver), {"cache_timeout": 0}, "PUT")
    session = metric("SUM(sessions)", "Số phiên")
    purch = metric("SUM(purchasing_sessions)", "Phiên có mua")
    rate = metric("CAST(SUM(purchasing_sessions) AS DOUBLE) / NULLIF(SUM(sessions),0)", "Tỷ lệ mua")
    ev = metric("SUM(session_events)", "Sự kiện")
    cids = []
    for title, met, fmt in [
        ("TV3 · Tổng số phiên", session, ",.0f"),
        ("TV3 · Phiên có mua", purch, ",.0f"),
        ("TV3 · Tỷ lệ phiên có mua", rate, ".2%"),
        ("TV3 · Sự kiện thuộc phiên", ev, ",.0f"),
    ]:
        cids.append(
            chart(
                title,
                silver,
                "big_number_total",
                {
                    "metric": met,
                    "subheader": "Silver · phiên bản đang phục vụ",
                    "y_axis_format": fmt,
                    "header_font_size": 0.35,
                    "subheader_font_size": 0.13,
                },
                [met],
            )
        )
    cids.append(
        chart(
            "TV3 · Phiên theo ngày",
            silver,
            "echarts_timeseries_line",
            {
                "x_axis": "session_date",
                "time_grain_sqla": "P1D",
                "metrics": [session, purch],
                "groupby": [],
                "x_axis_time_format": "%d/%m",
                "y_axis_format": ",.0f",
                "show_value": False,
                "rich_tooltip": True,
                "legendType": "scroll",
                "only_total": False,
            },
            [session, purch],
            ["session_date"],
        )
    )
    cids.append(
        chart(
            "TV3 · Tỷ lệ mua theo ngày",
            silver,
            "echarts_timeseries_bar",
            {
                "x_axis": "session_date",
                "time_grain_sqla": "P1D",
                "metrics": [rate],
                "groupby": [],
                "x_axis_time_format": "%d/%m",
                "y_axis_format": ".1%",
                "rich_tooltip": True,
                "orientation": "vertical",
            },
            [rate],
            ["session_date"],
        )
    )


    def markdown(id, text):
        return {"id": id, "type": "MARKDOWN", "children": [], "meta": {"code": text, "height": 13, "width": 12}}


    pos = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {
            "id": "GRID_ID",
            "type": "GRID",
            "parents": ["ROOT_ID"],
            "children": ["MD-SILVER", "ROW-KPI", "ROW-LINES"],
        },
    }
    pos["MD-SILVER"] = markdown(
        "MD-SILVER",
        "## ClickFlow · Phiên mua sắm\nDữ liệu trực tiếp từ **silver.fact_sessions**. Mỗi phiên có mua được tính một lần, dù có nhiều sự kiện mua. Tỷ lệ mua bằng số phiên có mua chia cho tổng số phiên sau khi lọc.\nNgày trên biểu đồ là ngày bắt đầu phiên theo UTC. Phiên và sự kiện có thể cập nhật khác lúc.",
    )
    for row, ids, width, height in [("ROW-KPI", cids[:4], 3, 25), ("ROW-LINES", cids[4:], 6, 50)]:
        pos[row] = {
            "id": row,
            "type": "ROW",
            "parents": ["ROOT_ID", "GRID_ID"],
            "children": [],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for cid in ids:
            k = "CHART-" + str(cid)
            pos[row]["children"].append(k)
            pos[k] = {
                "id": k,
                "type": "CHART",
                "parents": ["ROOT_ID", "GRID_ID", row],
                "children": [],
                "meta": {"chartId": cid, "width": width, "height": height},
            }


    def filt(id, name, typ, targets, scope, default=None):
        return {
            "id": id,
            "name": name,
            "filterType": typ,
            "targets": targets,
            "defaultDataMask": {"extraFormData": {}, "filterState": {}} if default is None else default,
            "controlValues": {
                "enableEmptyFilter": False,
                "multiSelect": True,
                "searchAllOptions": False,
                "inverseSelection": False,
            },
            "cascadeParentIds": [],
            "scope": {"rootPath": [], "excluded": []},
            "type": "NATIVE_FILTER",
            "chartsInScope": scope,
            "tabsInScope": [],
        }


    metadata = {
        "color_scheme": "supersetColors",
        "refresh_frequency": 0,
        "native_filter_configuration": [
            filt(
                "TV3-SOURCE",
                "Nguồn",
                "filter_select",
                [{"datasetId": silver, "column": {"name": "source_id"}}],
                cids,
            ),
            filt("TV3-DATE", "Ngày bắt đầu phiên UTC", "filter_time", [{}], cids),
        ],
    }
    dash = upsert(
        "dashboard",
        "TV3 · Silver Sessions · Trực tiếp",
        {
            "dashboard_title": "TV3 · Silver Sessions · Trực tiếp",
            "slug": "tv3-silver-sessions",
            "published": True,
            "position_json": json.dumps(pos, ensure_ascii=False),
            "json_metadata": json.dumps(metadata, ensure_ascii=False),
        },
        "dashboard_title",
    )
    print("SILVER_DASHBOARD", dash)
    test = api("/api/v1/chart/data", ctx(silver, [session, purch, rate, ev]), "POST")
    print(
        "SILVER_CHART_DATA",
        json.dumps(
            [{"status": r.get("status"), "data": r.get("data")} for r in test.get("result", [])],
            ensure_ascii=False,
        ),
        flush=True,
    )

    for cid in cids:
        api("/api/v1/chart/" + str(cid), {"dashboards": [dash], "cache_timeout": 0}, "PUT")
    definitions = {
        "TV3_Gold_Overview": "SELECT h.run_id, h.source_id, h.event_date, h.hour_of_day, h.event_type, h.event_count, h.missing_session_events, h.event_count - h.missing_session_events AS events_with_session, p.published_at FROM gold.v_hourly_behavior h JOIN gold.publish_state p ON p.run_id=h.run_id AND p.stream_name='business'",
        "TV3_Gold_Conversion": "SELECT f.*, n1-n2 AS lost_before_cart, n2-n3 AS lost_after_cart, c.cart_pairs,c.abandoned_pairs,c.remove_pairs FROM (SELECT run_id,source_id,session_date,category_code,viewed_pairs AS n1,cart_after_view_pairs AS n2,purchased_after_cart_pairs AS n3,direct_purchase_pairs FROM gold.v_funnel_by_category) f JOIN gold.v_cart_abandonment c ON f.run_id=c.run_id AND f.source_id=c.source_id AND f.session_date=c.session_date AND f.category_code <=> c.category_code",
        "TV3_Gold_Product": "SELECT run_id,source_id,session_date,category_code,product_key,brand,viewed_pairs,cart_after_view_pairs,purchased_after_cart_pairs,conversion_rate,category_conversion_rate,conversion_gap,is_low_conversion FROM gold.v_product_performance",
        "TV3_Gold_Journey": "SELECT run_id,source_id,from_event,to_event,transition_count FROM gold.v_customer_journey",
    }
    existing = api("/api/v1/dataset/?q=(page_size:100)")["result"]
    gold = {}
    for name, sql in definitions.items():
        hit = next((r for r in existing if r["table_name"] == name), None)
        if hit:
            gold[name] = hit["id"]
        else:
            gold[name] = api(
                "/api/v1/dataset/", {"database": 1, "schema": "gold", "table_name": name, "sql": sql}, "POST"
            )["id"]
        print("GOLD_DATASET", name, gold[name], flush=True)
    gold = {
        r["table_name"]: r["id"]
        for r in api("/api/v1/dataset/?q=(page_size:100)")["result"]
        if r["table_name"].startswith("TV3_Gold_")
    }
    hourly = gold["TV3_Gold_Overview"]
    conv = gold["TV3_Gold_Conversion"]
    prod = gold["TV3_Gold_Product"]
    journey = gold["TV3_Gold_Journey"]
    count_events = metric("SUM(event_count)", "Số sự kiện")
    n1 = metric("SUM(n1)", "Đã xem")
    n2 = metric("SUM(n2)", "Thêm sau xem")
    n3 = metric("SUM(n3)", "Mua đúng chuỗi")
    cvr = metric("CAST(SUM(n3) AS DOUBLE)/NULLIF(SUM(n1),0)", "Tỷ lệ chuyển đổi")
    abn = metric("SUM(abandoned_pairs)", "Cặp chưa mua")
    car = metric("SUM(cart_pairs)", "Cặp có giỏ")
    abr = metric("CAST(SUM(abandoned_pairs) AS DOUBLE)/NULLIF(SUM(cart_pairs),0)", "Tỷ lệ bỏ giỏ")
    trans = metric("SUM(transition_count)", "Số chuyển bước")
    tabs = [[], [], [], [], [], []]


    def add(tab, name, ds, viz, params, ms, cols=None):
        c = chart("TV3 Gold · " + name, ds, viz, params, ms, cols)
        tabs[tab].append(c)
        return c


    def big(tab, name, ds, m, f=",.0f"):
        return add(
            tab,
            name,
            ds,
            "big_number_total",
            {"metric": m, "y_axis_format": f, "subheader": "Chỉ dữ liệu đã publish", "header_font_size": 0.35},
            [m],
        )


    big(0, "Sự kiện đã công bố", hourly, count_events)
    big(
        0,
        "Tỷ lệ có mã phiên",
        hourly,
        metric("CAST(SUM(events_with_session) AS DOUBLE)/NULLIF(SUM(event_count),0)", "Event có mã phiên"),
        ".2%",
    )
    big(0, "Chuyển đổi cùng sản phẩm", conv, cvr, ".2%")
    big(0, "Bỏ giỏ", conv, abr, ".2%")
    add(
        0,
        "Sự kiện theo ngày",
        hourly,
        "echarts_timeseries_bar",
        {
            "x_axis": "event_date",
            "metrics": [count_events],
            "groupby": ["event_type"],
            "time_grain_sqla": "P1D",
            "stack": "stack",
            "rich_tooltip": True,
            "y_axis_format": ",.0f",
        },
        [count_events],
        ["event_date", "event_type"],
    )
    add(
        1,
        "Phễu theo ngày và danh mục",
        conv,
        "table",
        {
            "query_mode": "aggregate",
            "groupby": ["session_date", "category_code"],
            "metrics": [n1, n2, n3, cvr],
            "all_columns": [],
            "percent_metrics": [],
            "order_desc": True,
            "table_timestamp_format": "%d/%m/%Y",
            "column_config": {"Tỷ lệ chuyển đổi": {"d3NumberFormat": ".2%"}},
        },
        [n1, n2, n3, cvr],
        ["session_date", "category_code"],
    )
    loss = [
        metric("SUM(lost_before_cart)", "Thiếu bước thêm giỏ"),
        metric("SUM(lost_after_cart)", "Thiếu bước mua"),
    ]
    add(
        1,
        "Cặp mất ở từng bước",
        conv,
        "echarts_timeseries_bar",
        {
            "x_axis": "session_date",
            "metrics": loss,
            "groupby": [],
            "time_grain_sqla": "P1D",
            "y_axis_format": ",.0f",
        },
        loss,
        ["session_date"],
    )
    big(2, "Cặp đã thêm giỏ", conv, car)
    big(2, "Cặp thêm chưa mua", conv, abn)
    big(2, "Tỷ lệ thêm chưa mua", conv, abr, ".2%")
    add(
        2,
        "Danh mục cần kiểm tra giỏ",
        conv,
        "table",
        {
            "query_mode": "aggregate",
            "groupby": ["category_code"],
            "metrics": [car, abn, abr],
            "all_columns": [],
            "percent_metrics": [],
            "order_desc": True,
            "column_config": {"Tỷ lệ bỏ giỏ": {"d3NumberFormat": ".2%"}},
        },
        [car, abn, abr],
        ["category_code"],
    )
    pcols = [
        "source_id",
        "session_date",
        "category_code",
        "product_key",
        "brand",
        "viewed_pairs",
        "purchased_after_cart_pairs",
        "conversion_rate",
        "category_conversion_rate",
        "conversion_gap",
        "is_low_conversion",
    ]
    add(
        3,
        "Hiệu suất sản phẩm",
        prod,
        "table",
        {
            "query_mode": "raw",
            "all_columns": pcols,
            "groupby": [],
            "metrics": [],
            "order_by_cols": ['["conversion_gap", true]'],
            "column_config": {
                k: {"d3NumberFormat": ".2%"}
                for k in ["conversion_rate", "category_conversion_rate", "conversion_gap"]
            },
        },
        [],
        pcols,
    )
    add(
        4,
        "Chuyển bước quan sát",
        journey,
        "table",
        {
            "query_mode": "aggregate",
            "groupby": ["from_event", "to_event"],
            "metrics": [trans],
            "all_columns": [],
            "percent_metrics": [],
            "order_desc": True,
        },
        [trans],
        ["from_event", "to_event"],
    )
    add(
        4,
        "Hoạt động theo giờ UTC",
        hourly,
        "echarts_timeseries_bar",
        {
            "x_axis": "hour_of_day",
            "metrics": [count_events],
            "groupby": ["event_type"],
            "stack": "stack",
            "y_axis_format": ",.0f",
        },
        [count_events],
        ["hour_of_day", "event_type"],
    )
    pos = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {
            "id": "GRID_ID",
            "type": "GRID",
            "parents": ["ROOT_ID"],
            "children": ["MD-STATUS", "TABS-MAIN"],
        },
    }
    pos["MD-STATUS"] = markdown(
        "MD-STATUS",
        "## ClickFlow · Phân tích chuyển đổi\n**[Mở dashboard Silver để xem số phiên và tỷ lệ mua](/superset/dashboard/tv3-silver-sessions/)**\n\nBản nháp này đọc các view Gold. Khi chưa có bản công bố, các ô hiển thị “No data”. Đơn vị của phễu và giỏ hàng là cặp phiên–sản phẩm. Thời gian tính theo UTC.",
    )
    pos["MD-STATUS"]["parents"] = ["ROOT_ID", "GRID_ID"]
    pos["MD-STATUS"]["meta"]["height"] = 17
    pos["TABS-MAIN"] = {
        "id": "TABS-MAIN",
        "type": "TABS",
        "parents": ["ROOT_ID", "GRID_ID"],
        "children": [],
        "meta": {},
    }
    titles = [
        "01 Tổng quan",
        "02 Phễu chuyển đổi",
        "03 Phục hồi giỏ",
        "04 Sản phẩm",
        "05 Hành trình",
        "06 Khuyến nghị",
    ]
    notes = [
        "Tổng quan chỉ bao gồm dữ liệu của run_id do TV2 công bố. Tỷ lệ được tính lại sau khi lọc. Kiểm tra nguồn và thời điểm publish trước khi diễn giải.",
        "Phễu xem → thêm giỏ → mua cùng sản phẩm, thời gian tăng nghiêm ngặt, phiên đã chốt. Mua ngoài chuỗi cần được điều tra riêng. Tỷ lệ thấp chưa chứng minh lỗi giao diện.",
        "Mẫu số là cặp có giỏ, gồm cả cặp thiếu lượt xem. Mua phải sau giỏ đầu trong cùng phiên. Một phiên có thể có nhiều cặp. Không suy ra số đơn hàng hay người mua tăng thêm từ số cặp bỏ giỏ.",
        "Giữ ngày, nguồn và danh mục khi so sánh. conversion_gap là tỷ lệ sản phẩm trừ tỷ lệ danh mục cùng ngày. Dùng is_low_conversion để sàng lọc theo ngưỡng mẫu. Nhóm unknown cần kiểm tra metadata.",
        "Bảng chuyển bước chỉ hỗ trợ lọc nguồn. Bộ lọc thời gian trên tab này chỉ áp dụng biểu đồ giờ. Loại mốc trùng timestamp, không suy diễn đường đi giữa hai sự kiện cùng lúc.",
        """### Ưu tiên kiểm chứng trước khi can thiệp
    1. Đối soát KPI và run_id sau TV2 publish. Kiểm tra tỷ lệ mua thiếu chuỗi và danh mục unknown.
    2. Chọn nhóm có giỏ, chưa mua tại thời điểm gửi và đã đồng ý nhận tin. Không dùng số cặp bỏ giỏ để đếm số khách.
    3. Thử đối chứng không nhắc với nhắc sau 15 hoặc 60 phút. Chia theo người dùng và giữ nhóm ban đầu khi đo.
    4. Đo tỷ lệ người mua trong 24h, lợi nhuận sau chi phí gửi và tỷ lệ hủy nhận tin. Cỡ mẫu và tiêu chí dừng được chốt trước khi chạy.
    5. Chỉ đưa khuyến nghị định lượng sau khi có dữ liệu Gold khớp cùng kỳ. Các kịch bản trong báo cáo ngoại tuyến gắn với kỳ tháng 10–01/11/2019 đã đối soát riêng.""",
    ]
    for i, (title, ids) in enumerate(zip(titles, tabs)):
        tid = "TAB-" + str(i)
        pos["TABS-MAIN"]["children"].append(tid)
        parents = ["ROOT_ID", "GRID_ID", "TABS-MAIN"]
        pos[tid] = {"id": tid, "type": "TAB", "parents": parents, "children": [], "meta": {"text": title}}
        mdid = "MD-TAB-" + str(i)
        pos[mdid] = markdown(mdid, notes[i])
        pos[mdid]["parents"] = parents + [tid]
        pos[mdid]["meta"]["height"] = 40 if i == 5 else 13
        pos[tid]["children"].append(mdid)
        groups = [ids[:4], ids[4:]] if i == 0 else ([ids[:3], ids[3:]] if i == 2 else [ids])
        for j, grp in enumerate(groups):
            if not grp:
                continue
            rid = "ROW-T" + str(i) + "-" + str(j)
            pos[tid]["children"].append(rid)
            pos[rid] = {
                "id": rid,
                "type": "ROW",
                "parents": parents + [tid],
                "children": [],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            }
            for cid in grp:
                key = "CHART-" + str(cid)
                pos[rid]["children"].append(key)
                pos[key] = {
                    "id": key,
                    "type": "CHART",
                    "parents": parents + [tid, rid],
                    "children": [],
                    "meta": {
                        "chartId": cid,
                        "width": 12 // len(grp),
                        "height": 25 if (i == 0 and j == 0) or (i == 2 and j == 0) else 48,
                    },
                }
    allcharts = [x for t in tabs for x in t]
    source = filt(
        "GOLD-SOURCE",
        "Nguồn",
        "filter_select",
        [{"datasetId": ds, "column": {"name": "source_id"}} for ds in [hourly, conv, prod, journey]],
        allcharts,
    )
    time = filt(
        "GOLD-DATE", "Khoảng ngày UTC", "filter_time", [{}], [x for x in allcharts if x not in tabs[4][:1]]
    )
    time["scope"]["excluded"] = tabs[4][:1]
    cat = filt(
        "GOLD-CATEGORY",
        "Danh mục",
        "filter_select",
        [{"datasetId": ds, "column": {"name": "category_code"}} for ds in [conv, prod]],
        tabs[1] + tabs[2] + tabs[3],
    )
    cat["scope"]["excluded"] = tabs[0] + tabs[4]
    metadata = {
        "color_scheme": "supersetColors",
        "refresh_frequency": 0,
        "native_filter_configuration": [source, time, cat],
        "default_filters": "{}",
        "expanded_slices": {},
    }
    did = upsert(
        "dashboard",
        "TV3 · ClickFlow Business · Gold",
        {
            "dashboard_title": "TV3 · ClickFlow Business · Gold",
            "slug": "tv3-clickflow-business",
            "published": False,
            "position_json": json.dumps(pos, ensure_ascii=False),
            "json_metadata": json.dumps(metadata, ensure_ascii=False),
        },
        "dashboard_title",
    )
    for cid in allcharts:
        api("/api/v1/chart/" + str(cid), {"dashboards": [did]}, "PUT")
    print("GOLD_DASHBOARD", did, "tabs", len(tabs), "charts", len(allcharts), flush=True)
    schema = {
        gold["TV3_Gold_Overview"]: [
            ("run_id", "STRING"),
            ("source_id", "STRING"),
            ("event_date", "DATE"),
            ("hour_of_day", "INT"),
            ("event_type", "STRING"),
            ("event_count", "BIGINT"),
            ("missing_session_events", "BIGINT"),
            ("events_with_session", "BIGINT"),
            ("published_at", "TIMESTAMP"),
        ],
        gold["TV3_Gold_Conversion"]: [
            ("run_id", "STRING"),
            ("source_id", "STRING"),
            ("session_date", "DATE"),
            ("category_code", "STRING"),
            ("n1", "BIGINT"),
            ("n2", "BIGINT"),
            ("n3", "BIGINT"),
            ("direct_purchase_pairs", "BIGINT"),
            ("lost_before_cart", "BIGINT"),
            ("lost_after_cart", "BIGINT"),
            ("cart_pairs", "BIGINT"),
            ("abandoned_pairs", "BIGINT"),
            ("remove_pairs", "BIGINT"),
        ],
        gold["TV3_Gold_Product"]: [
            ("run_id", "STRING"),
            ("source_id", "STRING"),
            ("session_date", "DATE"),
            ("category_code", "STRING"),
            ("product_key", "STRING"),
            ("brand", "STRING"),
            ("viewed_pairs", "BIGINT"),
            ("cart_after_view_pairs", "BIGINT"),
            ("purchased_after_cart_pairs", "BIGINT"),
            ("conversion_rate", "DOUBLE"),
            ("category_conversion_rate", "DOUBLE"),
            ("conversion_gap", "DOUBLE"),
            ("is_low_conversion", "BOOLEAN"),
        ],
        gold["TV3_Gold_Journey"]: [
            ("run_id", "STRING"),
            ("source_id", "STRING"),
            ("from_event", "STRING"),
            ("to_event", "STRING"),
            ("transition_count", "BIGINT"),
        ],
    }
    for id, cols in schema.items():
        old = {c["column_name"]: c["id"] for c in api("/api/v1/dataset/" + str(id))["result"]["columns"]}
        api(
            "/api/v1/dataset/" + str(id),
            {
                "columns": [
                    {
                        **({"id": old[n]} if n in old else {}),
                        "column_name": n,
                        "type": t,
                        "groupby": True,
                        "filterable": True,
                        "is_dttm": t in ("DATE", "TIMESTAMP"),
                    }
                    for n, t in cols
                ],
                "main_dttm_col": (
                    "event_date" if id == hourly else "session_date" if id in (conv, prod) else None
                ),
                "cache_timeout": 0,
            },
            "PUT",
        )
        print("COLUMNS_SAVED", id, len(api("/api/v1/dataset/" + str(id))["result"]["columns"]), flush=True)
    # Explicit chart time columns let the time filter apply to KPIs as well.
    for id in cids + allcharts:
        c = api("/api/v1/chart/" + str(id))["result"]
        p = json.loads(c["params"])
        ds = int(p["datasource"].split("__")[0])
        if ds in (silver, hourly, conv, prod):
            p["granularity_sqla"] = "event_date" if ds == hourly else "session_date"
        api(
            "/api/v1/chart/" + str(id), {"params": json.dumps(p, ensure_ascii=False), "cache_timeout": 0}, "PUT"
        )
    print("TIME_COLUMNS_SAVED")

    for id in (dash, did):
        d = api("/api/v1/dashboard/" + str(id))["result"]
        meta = json.loads(d["json_metadata"])
        for f in meta["native_filter_configuration"]:
            f["scope"]["rootPath"] = ["ROOT_ID"]
        api("/api/v1/dashboard/" + str(id), {"json_metadata": json.dumps(meta, ensure_ascii=False)}, "PUT")
    print(
        "RESOURCE_COUNTS",
        {k: api("/api/v1/" + k + "/?q=(page_size:100)")["count"] for k in ["dashboard", "dataset", "chart"]},
        flush=True,
    )


if __name__ == "__main__":
    main()
