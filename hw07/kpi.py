import json


def chart_forms(did):
    trips = {"expressionType": "SQL", "sqlExpression": "COUNT(*)",
             "label": "Поездки", "hasCustomLabel": True}
    revenue = dict(trips, sqlExpression="SUM(amount_usd)", label="Выручка, USD")
    average = dict(trips, sqlExpression="AVG(amount_usd)", label="Средний чек, USD")
    common = dict(datasource=f"{did}__table", granularity_sqla="pickup_day",
                  time_range="No filter", adhoc_filters=[])

    for metric in (trips, revenue, average):
        yield "team37_" + metric["label"], dict(
            common, viz_type="big_number_total", metric=metric,
            y_axis_format=",.0f" if metric is trips else ",.2f",
        )

    day = dict(expressionType="SQL", sqlExpression="TO_CHAR(pickup_day, 'YYYY-MM-DD')",
               label="Дата", hasCustomLabel=True)
    for name, metric in (("Поездки по дням", trips), ("Выручка по дням, USD", revenue)):
        yield "team37_" + name, dict(
            common, viz_type="echarts_timeseries_bar", metrics=[metric], groupby=[],
            x_axis=day, x_axis_sort="Дата", x_axis_sort_asc=True, x_axis_label_rotation=30,
            show_legend=False, show_value=True,
            y_axis_format=",.0f" if metric is trips else ",.2f",
        )


def ensure_kpi(client, did):
    ids = []
    for name, form in chart_forms(did):
        cid = client.find("chart", "slice_name", name)
        if cid is None:
            cid = client.api("chart/", "POST", json={
                "slice_name": name, "datasource_id": did, "datasource_type": "table",
                "viz_type": form["viz_type"], "params": json.dumps(form, ensure_ascii=False),
            })["id"]
        chart = client.api(f"chart/{cid}")["result"]
        saved = json.loads(chart["params"])
        if (chart["datasource_id"] != did or chart["datasource_type"] != "table"
                or chart["viz_type"] != form["viz_type"]
                or any(saved.get(k) != form.get(k) for k in ("metric", "metrics", "x_axis"))):
            raise ValueError(f"Проверьте источник и метрики графика {name} (ID {cid}).")
        print(f"{name} · ID {cid}")
        ids.append(cid)
    return ids
