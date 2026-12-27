"""Provision only ML15 objects on an existing Superset 5 connection (no CSV).

Default writes a reviewable specification. --apply requires an existing database ID.
Credentials are prompted in memory and never included in the spec/state/output.
API schemas: https://github.com/apache/superset/tree/5.0.0/superset/{datasets,charts,dashboards}/schemas.py
"""

import argparse
from datetime import datetime, timezone
import getpass
import json
from pathlib import Path
import re
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[1]
SLUG = "clickflow-ml15-cosmetics-t05"
MARKER = "ClickFlow ML15 managed artifact; Cosmetics/f14/T=5; offline historical predictions."


def load_queries():
    sql = (ROOT / "dashboard/ml15_ml_dashboard.sql").read_text()
    return {name: text.strip().rstrip(";") for name, text in
            re.findall(r"-- name: (\w+)\n(.*?)(?=\n-- name: |\Z)", sql, re.S)}


def metric(label, expression):
    return {"expressionType": "SQL", "sqlExpression": expression, "label": label,
            "hasCustomLabel": True, "optionName": label}


def specification():
    queries = load_queries()
    datasets = {name: {"table_name": "ml15_" + name, "schema": "gold", "sql": queries[name]}
                for name in ("readiness", "prediction_daily", "evaluation", "model_metadata", "audit", "coverage")}
    # Dense bins per observation date/split preserve date filtering and display zero-count buckets.
    datasets["histogram"] = {"table_name": "ml15_histogram", "schema": "gold", "sql": f"""
WITH daily AS ({queries['prediction_daily']}),
dates AS (SELECT DISTINCT observation_date, split FROM daily),
bins AS (SELECT EXPLODE(SEQUENCE(0,9)) AS bucket_id)
SELECT d.observation_date, d.split, b.bucket_id, COALESCE(SUM(p.scored_sessions),0) AS scored_sessions
FROM dates d CROSS JOIN bins b LEFT JOIN daily p
ON p.observation_date=d.observation_date AND p.split <=> d.split AND p.bucket_id=b.bucket_id
GROUP BY d.observation_date, d.split, b.bucket_id
""".strip()}
    scored = metric("Scored sessions", "SUM(scored_sessions)")
    buyers = metric("Predicted buyers", "SUM(predicted_buyers)")
    charts = []

    def chart(key, title, dataset, viz, **params):
        charts.append({"key": key, "title": title, "dataset": dataset,
                       "params": {"viz_type": viz, "time_range": "No filter", "adhoc_filters": [],
                                  "row_limit": 10000, **params}})

    chart("readiness", "ML15 • Trạng thái dữ liệu hiển thị", "readiness", "table",
          query_mode="raw", all_columns=["status", "active_models", "scored_rows", "distinct_features", "distinct_sessions", "invalid_scores", "last_scored_at"])
    chart("model", "ML15 • Model và threshold", "model_metadata", "table", query_mode="raw",
          all_columns=["model_version", "source_id", "policy_version", "threshold", "trained_at", "training_snapshot", "status"])
    chart("coverage", "ML15 • Coverage thực tế (UTC, mốc cuối exclusive)", "coverage", "table", query_mode="raw",
          all_columns=["source_id", "coverage_start", "complete_through", "updated_at"])
    for key, title, value, fmt in (
        ("sessions", "ML15 • Phiên đã score", scored, ",d"),
        ("buyers", "ML15 • Phiên dự đoán mua", buyers, ",d"),
        ("rate", "ML15 • Tỷ lệ dự đoán mua", metric("Predicted buyer rate", "SUM(predicted_buyers)*1.0/NULLIF(SUM(scored_sessions),0)"), ".2%"),
        ("probability", "ML15 • Probability trung bình", metric("Mean probability", "SUM(probability_sum)/NULLIF(SUM(scored_sessions),0)"), ".4f"),
    ):
        chart(key, title, "prediction_daily", "big_number_total", metric=value,
              granularity_sqla="observation_date", y_axis_format=fmt)
    chart("distribution", "ML15 • Probability: bucket 0–9 (1.0 thuộc bucket 9)", "histogram",
          "echarts_timeseries_bar", x_axis="bucket_id", metrics=[scored], groupby=[],
          granularity_sqla="observation_date", x_axis_sort_asc=True, x_axis_sort="bucket_id",
          truncateXAxis=False, show_legend=False)
    chart("trend", "ML15 • Phiên theo ngày observation UTC", "prediction_daily", "echarts_timeseries_line",
          x_axis="observation_date", granularity_sqla="observation_date", time_grain_sqla="P1D",
          metrics=[scored, buyers], groupby=[], show_legend=True, x_axis_sort_asc=True)
    chart("evaluation", "ML15 • RF và constant baseline — validation/test", "evaluation", "table",
          query_mode="raw", all_columns=["model_name", "model_version", "split", "evaluation_status",
          "eligible_count", "positive_count", "class_prevalence", "threshold", "precision", "recall", "f1",
          "pr_auc", "roc_auc", "training_seconds"])
    chart("audit", "ML15 • Đối soát trên phiên có nhãn", "audit", "table", query_mode="raw",
          all_columns=["split", "labeled_sessions", "actual_buyers", "predicted_buyers", "actual_buy_rate", "predicted_buy_rate"])
    return {"title": "ClickFlow ML • Cosmetics • T=5", "slug": SLUG, "description": MARKER,
            "datasets": datasets, "charts": charts,
            "filter_scopes": {"observation_date": [c["key"] for c in charts if c["dataset"] in ("prediction_daily", "histogram")],
                              "split": ["evaluation", "audit"]},
            "notes": "Offline historical predictions. Coverage shown from Silver. NULL is undefined, not zero. Readiness is visible-view integrity only; ML16 audits physical tables separately."}


def dashboard_layout(spec, chart_ids):
    layout = {"DASHBOARD_VERSION_KEY": "v2",
              "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
              "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]},
              "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": spec["title"]}}}
    layout["GRID_ID"]["children"].append("ROW-ML15-NOTE")
    layout["ROW-ML15-NOTE"] = {"id": "ROW-ML15-NOTE", "type": "ROW", "children": ["MARKDOWN-ML15-NOTE"],
                               "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    layout["MARKDOWN-ML15-NOTE"] = {"id": "MARKDOWN-ML15-NOTE", "type": "MARKDOWN", "children": [],
        "parents": ["ROOT_ID", "GRID_ID", "ROW-ML15-NOTE"],
        "meta": {"width": 12, "height": 15, "code":
            "**Dự đoán offline trên dữ liệu lịch sử Cosmetics — quan sát 5 tương tác.**\n\n"
            "Khoảng dữ liệu thực tế xem Coverage (UTC, mốc cuối exclusive). NULL là chỉ số không xác định. "
            "Filter ngày áp dụng KPI/phân bố/trend; filter split áp dụng evaluation/đối soát nhãn."}}
    rows = [["readiness", "model"], ["coverage"], ["sessions", "buyers", "rate", "probability"],
            ["distribution", "trend"], ["evaluation"], ["audit"]]
    for n, keys in enumerate(rows):
        row_id = f"ROW-ML15-{n}"
        layout["GRID_ID"]["children"].append(row_id)
        layout[row_id] = {"id": row_id, "type": "ROW", "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                          "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for key in keys:
            ident = "CHART-ML15-" + key
            layout[row_id]["children"].append(ident)
            layout[ident] = {"id": ident, "type": "CHART", "children": [], "parents": ["ROOT_ID", "GRID_ID", row_id],
                            "meta": {"chartId": chart_ids[key], "width": 12 // len(keys), "height": 35}}
    return layout


def native_filters(spec, datasets, charts):
    all_ids = set(charts.values())
    result = []
    for column, keys in spec["filter_scopes"].items():
        is_date = column == "observation_date"
        included = [charts[key] for key in keys]
        targets = ([{}] if is_date else [{"datasetId": datasets[name], "column": {"name": "split"}}
                                       for name in ("evaluation", "audit")])
        result.append({"id": "NATIVE_FILTER-ML15-" + column, "name": "Ngày observation UTC" if is_date else "Split đánh giá",
                       "filterType": "filter_time" if is_date else "filter_select", "type": "NATIVE_FILTER",
                       "targets": targets, "cascadeParentIds": [],
                       "defaultDataMask": {"extraFormData": {}, "filterState": {}},
                       "controlValues": {} if is_date else {"multiSelect": True, "enableEmptyFilter": False, "searchAllOptions": False},
                       "scope": {"rootPath": ["ROOT_ID"], "excluded": sorted(all_ids - set(included))},
                       "chartsInScope": included, "tabsInScope": []})
    return result


class SupersetAPI:
    def __init__(self, url, username, password, timeout=180):
        import requests
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc or parsed.username or parsed.password:
            raise ValueError("URL phải là HTTP(S), không chứa credentials")
        self.url = url.rstrip("/")
        self.timeout = int(timeout)
        self.session = requests.Session()
        self.session.trust_env = False  # Private cluster; do not send credentials via an ambient proxy.
        data = self.request("POST", "/api/v1/security/login", {
            "username": username, "password": password, "provider": "db", "refresh": False})
        self.session.headers["Authorization"] = "Bearer " + data["access_token"]
        token = self.request("GET", "/api/v1/security/csrf_token/")["result"]
        self.session.headers.update({"X-CSRFToken": token, "Referer": self.url + "/"})

    def request(self, method, path, body=None):
        import requests
        endpoint = path.split('?')[0]
        print(f"Superset {method} {endpoint}", flush=True)
        try:
            response = self.session.request(method, self.url + path, json=body, timeout=(10, self.timeout),
                                            allow_redirects=False)
        except requests.exceptions.Timeout:
            raise RuntimeError(
                f"Timeout Superset {method} {endpoint}. "
                "Nếu là POST, server có thể đã tạo object; kiểm tra trước khi chạy lại. "
                "Cần log Superset và kiểm tra Spark Thrift, không tự động retry POST."
            ) from None
        if not 200 <= response.status_code < 300:
            # Do not print server response bodies (may contain connection credentials).
            raise RuntimeError(f"Superset {method} {path.split('?')[0]} HTTP {response.status_code}")
        return response.json()


def apply_spec(api, spec, database_id, state_path):
    """Resume only objects recorded by this installer; never alter someone else's dashboard."""
    state = json.loads(state_path.read_text()) if state_path.exists() else {
        "url": api.url, "database_id": database_id, "datasets": {}, "charts": {}}
    if (state["url"], state["database_id"]) != (api.url, database_id):
        raise ValueError("State thuộc endpoint/database khác")

    def save():
        state_path.write_text(json.dumps(state, indent=2) + "\n")

    # Verify the selected existing SQL connection; do not create/change database credentials.
    api.request("GET", f"/api/v1/database/{database_id}")
    if "dashboard_id" not in state:
        from urllib.parse import quote
        query = quote(json.dumps({"filters": [{"col": "slug", "opr": "eq", "value": SLUG}]}))
        existing = api.request("GET", "/api/v1/dashboard/?q=" + query)
        if existing["count"]:
            raise ValueError("Dashboard slug đã tồn tại nhưng không có state; không ghi đè")
        state["dashboard_id"] = api.request("POST", "/api/v1/dashboard/", {
            "dashboard_title": spec["title"], "slug": SLUG, "published": False})["id"]
        save()
    for name, dataset in spec["datasets"].items():
        print(f"Dataset {name}: {dataset['table_name']}", flush=True)
        if name not in state["datasets"]:
            state["pending_dataset"] = {"key": name, "table_name": dataset["table_name"],
                                        "started_at": datetime.now(timezone.utc).isoformat()}
            save()
            state["datasets"][name] = api.request("POST", "/api/v1/dataset/", {"database": database_id, **dataset})["id"]
            state.pop("pending_dataset", None)
            save()
        ident = state["datasets"][name]
        detail = api.request("GET", f"/api/v1/dataset/{ident}")["result"]
        if detail["table_name"] != dataset["table_name"] or detail.get("sql", "").strip().rstrip(";") != dataset["sql"]:
            raise ValueError("Dataset đã thay đổi ngoài installer: " + name)
        update = {"description": MARKER, "cache_timeout": 0}
        if name in ("prediction_daily", "histogram"):
            update["main_dttm_col"] = "observation_date"
            columns = [c for c in detail["columns"] if c["column_name"] == "observation_date"]
            if len(columns) != 1:
                raise ValueError("Dataset thiếu observation_date sau SQL introspection")
            # Preserve the remaining columns; PUT columns is a replacement collection.
            update["columns"] = [{"id": c["id"], "column_name": c["column_name"],
                                  "type": c["type"], "is_dttm": c["column_name"] == "observation_date" or c.get("is_dttm", False)}
                                 for c in detail["columns"]]
        api.request("PUT", f"/api/v1/dataset/{ident}", update)
    for chart in spec["charts"]:
        dataset_id = state["datasets"][chart["dataset"]]
        params = {**chart["params"], "datasource": f"{dataset_id}__table"}
        payload = {"slice_name": chart["title"], "description": MARKER,
                   "datasource_id": dataset_id, "datasource_type": "table", "viz_type": params["viz_type"],
                   "params": json.dumps(params), "dashboards": [state["dashboard_id"]], "cache_timeout": 0}
        if chart["key"] not in state["charts"]:
            state["charts"][chart["key"]] = api.request("POST", "/api/v1/chart/", payload)["id"]
            save()
        else:
            ident = state["charts"][chart["key"]]
            current = api.request("GET", f"/api/v1/chart/{ident}")["result"]
            if current.get("description") != MARKER or current.get("slice_name") != chart["title"]:
                raise ValueError("Chart ownership marker thay đổi; dừng trước overwrite")
            api.request("PUT", f"/api/v1/chart/{ident}", payload)
    metadata = {"native_filter_configuration": native_filters(spec, state["datasets"], state["charts"]),
                "refresh_frequency": 0, "cross_filters_enabled": False}
    api.request("PUT", f"/api/v1/dashboard/{state['dashboard_id']}", {
        "position_json": json.dumps(dashboard_layout(spec, state["charts"])),
        "json_metadata": json.dumps(metadata), "published": False})
    saved = api.request("GET", f"/api/v1/dashboard/{state['dashboard_id']}")["result"]
    if saved["slug"] != SLUG:
        raise ValueError("Dashboard readback không khớp")
    # Configuration-only export; intentionally excludes database URIs/extras and auth responses.
    exported = {"format": "clickflow-ml15-config-v1", "specification": spec,
                "object_ids": {k: state[k] for k in ("dashboard_id", "datasets", "charts")},
                "dashboard": {k: saved.get(k) for k in (
                    "dashboard_title", "slug", "position_json", "json_metadata", "published")}}
    (state_path.parent / "configuration_export.json").write_text(
        json.dumps(exported, indent=2, ensure_ascii=False) + "\n")
    state.update(status="CREATED_PENDING_SQL_UI_ACCEPTANCE", checked_at=datetime.now(timezone.utc).isoformat(),
                 dashboard_url=api.url + f"/superset/dashboard/{state['dashboard_id']}/")
    save()
    return state


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--url")
    parser.add_argument("--database-id", type=int)
    parser.add_argument("--username")
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--output", type=Path, default=ROOT / "results/ml15_ml16/dashboard")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    spec = specification()
    (args.output / "specification.json").write_text(json.dumps(spec, ensure_ascii=False, indent=2) + "\n")
    if not args.apply:
        print("PREPARED_ONLY " + str(args.output / "specification.json"))
        return 0
    if not args.url or not args.database_id or not args.username:
        parser.error("--apply yêu cầu --url, --database-id và --username")
    api = SupersetAPI(args.url, args.username, getpass.getpass("Superset password (not saved): "), timeout=args.timeout)
    state = apply_spec(api, spec, args.database_id, args.output / "deployment.json")
    print(state["status"] + " " + state["dashboard_url"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
