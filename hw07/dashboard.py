import json


TITLE = "team37_taxi_dashboard"
ROOT = "ROOT_ID"
GRID = "GRID_ID"


def filters(dataset_id):
    result = []
    for key, name, column in (
        ("date", "Дата посадки", None),
        ("zone", "Зона посадки", "zone"),
        ("vendor", "Поставщик", "vendor_id"),
    ):
        if column and dataset_id is None:
            continue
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
    if cards.keys() - {c["id"] for c in charts}:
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


def build(board, charts, dataset_id):
    if board["dashboard_title"] != TITLE:
        raise ValueError(f"Ожидался дашборд {TITLE}.")
    for chart in charts:
        form = chart["form_data"]
        if dataset_id is None or form["datasource"] != f"{dataset_id}__table":
            raise ValueError(f'Чужой источник графика {chart["id"]}. Сборка остановлена.')
        if form.get("granularity_sqla") not in (None, "", "pickup_day", "pickup_at"):
            raise ValueError(f'Проверьте дату посадки в графике {chart["id"]}.')

    meta = json.loads(board["json_metadata"] or "{}")
    native = filters(dataset_id)
    ids = {f["id"] for f in native}
    other = [f for f in meta.get("native_filter_configuration") or [] if f["id"] not in ids]
    meta.update(native_filter_configuration=native + other, color_scheme="supersetColors",
                filter_bar_orientation="VERTICAL")
    return layout(charts, json.loads(board["position_json"] or "{}")), meta
