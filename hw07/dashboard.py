import argparse
import json
import os
import re

import requests


TITLE = "team37_taxi_dashboard"
ROOT = "ROOT_ID"
GRID = "GRID_ID"


def filters(dataset_id, zone):
    result = []
    for key, name, column in (
        ("date", "Дата посадки", None),
        ("zone", "Зона посадки", zone),
        ("vendor", "Поставщик", "vendor_id"),
    ):
        target = {"datasetId": dataset_id, "column": {"name": column}} if column else {}
        result.append({
            "id": f"NATIVE_FILTER-team37-{key}",
            "type": "NATIVE_FILTER",
            "name": name,
            "filterType": "filter_select" if column else "filter_time",
            "targets": [target],
            "controlValues": {"multiSelect": True, "enableEmptyFilter": False} if column else {},
            "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
            "cascadeParentIds": [],
            "scope": {"rootPath": [ROOT], "excluded": []},
        })
    return result


def layout(charts, old):
    cards = {}
    for key, node in old.items():
        if key == "DASHBOARD_VERSION_KEY":
            continue
        if node["type"] == "CHART":
            cid = node["meta"]["chartId"]
            if cid in cards:
                raise ValueError(f"График {cid} уже встречался в макете.")
            cards[cid] = node
        elif key != "HEADER_ID" and node["type"] not in {"ROOT", "GRID", "ROW", "COLUMN"}:
            raise ValueError(f"В макете есть {key}. Автосборка может удалить этот блок.")
    if cards and (set(cards) != {c["id"] for c in charts} or len(cards) != len(charts)):
        raise ValueError("Состав макета и список графиков различаются.")

    rows = []
    pos = {
        "DASHBOARD_VERSION_KEY": "v2",
        ROOT: {"id": ROOT, "type": "ROOT", "children": [GRID]},
        GRID: {"id": GRID, "type": "GRID", "parents": [ROOT], "children": rows},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": TITLE}},
    }
    metrics, plots, tables = [], [], []
    for chart in sorted(charts, key=lambda c: c["id"]):
        kind = chart["form_data"]["viz_type"]
        if kind.startswith("big_number"):
            metrics.append(chart)
        elif "table" in kind:
            tables.append(chart)
        else:
            plots.append(chart)

    for group, count, height in ((metrics, 3, 18), (plots, 2, 42), (tables, 1, 48)):
        for start in range(0, len(group), count):
            batch = group[start:start + count]
            row = f"ROW-team37-{len(rows)}"
            rows.append(row)
            pos[row] = {
                "id": row, "type": "ROW", "parents": [ROOT, GRID],
                "children": [], "meta": {"background": "BACKGROUND_TRANSPARENT"},
            }
            for chart in batch:
                cid = chart["id"]
                card = cards.get(cid, {})
                key = card.get("id", f"CHART-{cid}")
                pos[row]["children"].append(key)
                pos[key] = {
                    "id": key, "type": "CHART", "parents": [ROOT, GRID, row], "children": [],
                    "meta": {**card.get("meta", {}), "chartId": cid, "sliceName": chart["slice_name"],
                             "width": 12 // len(batch), "height": height},
                }
    return pos


def build(dashboard, charts, dataset, zone):
    if dataset["schema"] != "team37" or not dataset["table_name"].startswith("team37_"):
        raise ValueError("Нужен датасет team37_* в схеме team37.")
    columns = {c["column_name"]: c for c in dataset["columns"] if c.get("is_active", True)}
    for name in (zone, "vendor_id"):
        if not columns.get(name, {}).get("filterable"):
            raise ValueError(f"Нет доступного для фильтра поля {name}.")
    for chart in charts:
        form = chart["form_data"]
        date = form.get("granularity_sqla") or dataset.get("main_dttm_col")
        if date not in ("pickup_at", "pickup_day") or not columns.get(date, {}).get("is_dttm"):
            raise ValueError(f'Проверьте дату посадки в графике {chart["id"]}.')

    meta = json.loads(dashboard["json_metadata"] or "{}")
    native = filters(dataset["id"], zone)
    ids = {f["id"] for f in native}
    other = [f for f in meta.get("native_filter_configuration") or [] if f["id"] not in ids]
    meta.update(native_filter_configuration=native + other, color_scheme="supersetColors",
                filter_bar_orientation="VERTICAL")
    return {"position_json": layout(charts, json.loads(dashboard["position_json"] or "{}")),
            "json_metadata": meta}


def run(args):
    url = os.environ["SUPERSET_URL"].rstrip("/")
    session = requests.Session()

    def api(method, path, **kwargs):
        response = session.request(method, f"{url}/api/v1/{path}", timeout=30,
                                   allow_redirects=False, **kwargs)
        if response.status_code != 200:
            raise ValueError(f"{method} {path} — HTTP {response.status_code}")
        return response.json()

    token = api("POST", "security/login", json={
        "username": os.environ["SUPERSET_USERNAME"],
        "password": os.environ["SUPERSET_PASSWORD"], "provider": "db",
    })["access_token"]
    session.headers.update({"Authorization": f"Bearer {token}", "Referer": url + "/"})
    path = f"dashboard/{args.id}"
    dashboard = api("GET", path)["result"]
    if dashboard["id"] != args.id or dashboard["dashboard_title"] != TITLE:
        raise ValueError(f"Проверьте ID дашборда {TITLE}.")
    charts = api("GET", path + "/charts")["result"]
    sources = {c["form_data"]["datasource"] for c in charts}
    if len(sources) != 1 or not re.fullmatch(r"[0-9]+__table", next(iter(sources))):
        raise ValueError("Добавьте графики на одном общем датасете.")
    dataset_id = sources.pop().split("__")[0]
    dataset = api("GET", f"dataset/{dataset_id}")["result"]
    if str(dataset["id"]) != dataset_id:
        raise ValueError("ID датасета не совпадает с источником графиков.")
    plan = build(dashboard, charts, dataset, args.zone)
    print(f'{TITLE} · {dataset["table_name"]} · {len(charts)} графиков')
    print(f"{url}/superset/dashboard/{args.id}/")
    if not args.apply:
        print(json.dumps(plan, ensure_ascii=False, indent=2))
        return

    if all(json.loads(dashboard[k] or "{}") == v for k, v in plan.items()):
        print("Настройки уже совпадают. Сверьте данные в браузере.")
        return
    session.headers["X-CSRFToken"] = api("GET", "security/csrf_token/")["result"]
    current = api("GET", path)["result"]
    if any(current[k] != dashboard[k] for k in ("dashboard_title", "changed_on", *plan)):
        raise ValueError("Дашборд изменился во время сборки. Повторите просмотр.")
    api("PUT", path, json={key: json.dumps(value) for key, value in plan.items()})
    saved = api("GET", path)["result"]
    for field, expected in plan.items():
        actual = json.loads(saved[field])
        if any(actual.get(k) != v for k, v in expected.items()):
            raise ValueError(f"После записи не совпадает {field}. Проверьте дашборд.")
    print("Макет, палитра и фильтры сохранены. Сверьте данные в браузере.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Сборка дашборда team37 в Superset")
    parser.add_argument("id", type=int, help="ID готового дашборда")
    parser.add_argument("--zone", default="pickup_zone_id", help="Поле зоны посадки")
    parser.add_argument("--apply", action="store_true", help="Сохранить настройки")
    try:
        run(parser.parse_args())
    except (ValueError, KeyError, requests.RequestException) as error:
        raise SystemExit(f"Сборка остановлена. Проверьте параметры и ответ API. {error}")
