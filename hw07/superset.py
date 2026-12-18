import argparse
import getpass
import json
import os
import re

import requests

from dashboard import TITLE, build
from kpi import ensure_kpi

URL = "http://127.0.0.1:18088"
SITE = "http://171.22.73.82:8088"
TABLE = "team37_taxi_dataset"
SHARED_DB = "Cloudberry idp (team-05)"
DATABASE = os.getenv("SUPERSET_DATABASE", SHARED_DB)


def csrf(page):
    match = re.search(r'name="csrf_token"[^>]+value="([^"]+)', page.text)
    if not match:
        raise ValueError("Форма Superset не вернула CSRF-токен.")
    return match.group(1)


class Superset:
    def __init__(self):
        self.session = requests.Session()
        self.session.trust_env = False
        login = URL + "/login/"
        page = self.session.get(login, timeout=20)
        page.raise_for_status()
        data = {
            "csrf_token": csrf(page),
            "username": os.getenv("SUPERSET_USERNAME") or input("Логин Superset: "),
            "password": os.getenv("SUPERSET_PASSWORD") or getpass.getpass("Пароль Superset: "),
        }
        home = self.session.post(login, data=data, timeout=30)
        home.raise_for_status()
        if "/login" in home.url:
            raise ValueError("Вход в Superset не выполнен.")
        self.session.headers.update({"X-CSRFToken": csrf(home), "Referer": URL + "/"})

    def api(self, path, method="GET", **kwargs):
        response = self.session.request(method, f"{URL}/api/v1/{path}", timeout=45,
                                        allow_redirects=False, **kwargs)
        if response.status_code not in (200, 201):
            raise ValueError(f"{method} {path} — HTTP {response.status_code}")
        return response.json()

    def find(self, resource, column, value):
        query = f"(filters:!((col:{column},opr:eq,value:'{value}')))"
        data = self.api(resource + "/", params={"q": query})
        if data["count"] > 1:
            raise ValueError(f"Найдено несколько объектов {value}. Проверьте имена.")
        if data["count"]:
            item = data["result"][0]
            if item[column] != value:
                raise ValueError(f"Ожидалось имя {value}.")
            return item["id"]
        return None


def dataset(client):
    if DATABASE != SHARED_DB and (not re.search(r"\bteam37(?![0-9])", DATABASE, re.I) or "'" in DATABASE):
        raise ValueError("Укажите подключение команды team37.")
    did = client.find("dataset", "table_name", TABLE)
    if did is None:
        db = client.find("database", "database_name", DATABASE)
        if db is None and DATABASE == SHARED_DB:
            source = client.find("dataset", "table_name", "taxi_small")
            if source is not None:
                sample = client.api(f"dataset/{source}")["result"]
                if sample["schema"] == "public" and sample["database"]["database_name"] == SHARED_DB:
                    db = sample["database"]["id"]
        if db is None:
            return None
        did = client.api("dataset/", "POST", json={
            "database": db, "schema": "team37", "table_name": TABLE,
        })["id"]
    path = f"dataset/{did}"
    data = client.api(path)["result"]
    if (data["table_name"], data["schema"], data["database"]["database_name"]) != (
        TABLE, "team37", DATABASE
    ):
        raise ValueError("Проверьте имя датасета, схему и подключение team37.")
    columns = {c["column_name"]: c for c in data["columns"] if c.get("is_active", True)}
    if not columns.get("pickup_day", {}).get("is_dttm"):
        raise ValueError("В датасете нужна временная колонка pickup_day.")
    for name in ("zone", "vendor_id"):
        if not columns.get(name, {}).get("filterable"):
            raise ValueError(f"Проверьте доступность фильтра {name}.")
    if data.get("main_dttm_col") != "pickup_day":
        client.api(path, "PUT", json={"main_dttm_col": "pickup_day"})
    print(f"Датасет {did} · {SITE}/explore/?datasource_type=table&datasource_id={did}")
    return did


def check_data(client, did):
    day = "2024-01-01 : 2024-01-02"
    zone = {"col": "zone", "op": "IN", "val": ["JFK Airport"]}
    vendor = {"col": "vendor_id", "op": "IN", "val": [2]}
    cases = [
        ("Все", "No filter", [], 100000),
        ("Дата", day, [], 70495),
        ("Зона", "No filter", [zone], 8035),
        ("Поставщик", "No filter", [vendor], 77128),
        ("Вместе", day, [zone, vendor], 4740),
    ]
    metric = {"expressionType": "SIMPLE", "column": {"column_name": "pickup_day"},
              "aggregate": "COUNT", "label": "trips", "hasCustomLabel": True}
    for label, period, values, expected in cases:
        query = {"granularity": "pickup_day", "time_range": period, "filters": values,
                 "metrics": [metric], "columns": [], "is_timeseries": False}
        result = client.api("chart/data", "POST", json={
            "datasource": {"id": did, "type": "table"}, "queries": [query],
            "force": True, "result_format": "json", "result_type": "full",
        })["result"][0]
        if result.get("error") or not result.get("data"):
            raise ValueError(f"{label} — Superset не вернул данные.")
        actual = int(result["data"][0]["trips"])
        print(f"{label} — {actual}")
        if actual != expected:
            raise ValueError(f"Ожидалось {expected} поездок.")


def assemble(client, add, kpi=False):
    bid = client.find("dashboard", "dashboard_title", TITLE)
    if bid is None:
        bid = client.api("dashboard/", "POST", json={
            "dashboard_title": TITLE, "slug": TITLE, "published": False,
        })["id"]
    path = f"dashboard/{bid}"
    board = client.api(path)["result"]
    print(f'Дашборд {bid} · {SITE}{board["url"]}')
    did = dataset(client)
    if kpi:
        if did is None:
            raise ValueError(f"Нет доступа к подключению {DATABASE}. Обратитесь к преподавателю.")
        add = [*add, *ensure_kpi(client, did)]
    charts = client.api(path + "/charts")["result"]
    existing = {c["id"] for c in charts}
    new = set(add) - existing
    if did is None and (new or existing):
        raise ValueError(f"Сначала нужен датасет {TABLE}.")
    for cid in sorted(new):
        chart = client.api(f"chart/{cid}")["result"]
        form = json.loads(chart["params"] or "{}")
        form.update(viz_type=chart["viz_type"],
                    datasource=f'{chart["datasource_id"]}__{chart["datasource_type"]}')
        charts.append({"id": cid, "slice_name": chart["slice_name"], "form_data": form})

    pos, meta = build(board, charts, did)
    old_pos = json.loads(board["position_json"] or "{}")
    old_meta = json.loads(board["json_metadata"] or "{}")
    if new or pos != old_pos or meta != old_meta:
        current = client.api(path)["result"]
        if any(current[k] != board[k] for k in ("dashboard_title", "changed_on",
                                                "position_json", "json_metadata")):
            raise ValueError("Дашборд изменился во время сборки. Запустите ещё раз.")
        payload = dict(meta, positions=pos) if new else meta
        client.api(path, "PUT", json={"position_json": json.dumps(pos),
                                      "json_metadata": json.dumps(payload)})
    saved = client.api(path)["result"]
    linked = client.api(path + "/charts")["result"]
    if {c["id"] for c in linked} != existing | new or build(saved, linked, did) != (
        json.loads(saved["position_json"]), json.loads(saved["json_metadata"])
    ):
        raise ValueError("Проверьте сохранённый макет и состав графиков.")
    print("Графики:", sorted(existing | new))
    if did is None:
        raise ValueError(f"Нет доступа к подключению {DATABASE}. Обратитесь к преподавателю.")
    check_data(client, did)
    if not charts:
        print("Источник готов. После добавления графиков повторите команду.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Сборка и проверка HW7 в Superset")
    parser.add_argument("--add", nargs="+", type=int, default=[], help="ID готовых графиков")
    parser.add_argument("--kpi", action="store_true", help="Добавить три KPI и две дневные диаграммы")
    args = parser.parse_args()
    try:
        assemble(Superset(), args.add, args.kpi)
    except (ValueError, KeyError, requests.RequestException) as error:
        raise SystemExit(f"Сборка остановлена. {error}")
