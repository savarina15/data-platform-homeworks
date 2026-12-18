import json
import unittest
from unittest.mock import Mock, patch

import superset
from dashboard import TITLE, build


def chart(cid, kind):
    return {"id": cid, "slice_name": kind,
            "form_data": {"viz_type": kind, "datasource": "9__table"}}


@patch("builtins.print", new=Mock())
class DashboardTest(unittest.TestCase):
    def setUp(self):
        self.board = dict(dashboard_title=TITLE, position_json=None, changed_on="1",
                          json_metadata='{"refresh_frequency":60}', url="/dashboard/30/")
        self.charts = [chart(1, "table"), chart(2, "pie"), chart(3, "big_number_total")]
        self.columns = [dict(column_name="pickup_day", is_dttm=True),
                        dict(column_name="zone", filterable=True),
                        dict(column_name="vendor_id", filterable=True)]

    def test_layout_and_filters(self):
        pos, meta = build(self.board, self.charts + [chart(4, "line")], 9)
        self.assertEqual(meta["refresh_frequency"], 60)
        filters = meta["native_filter_configuration"]
        self.assertEqual([f["filterType"] for f in filters], ["filter_select"] * 3)
        self.assertEqual([f["targets"][0] for f in filters], [
            {"datasetId": 9, "column": {"name": name}} for name in ("pickup_day", "zone", "vendor_id")
        ])
        for f in filters:
            self.assertEqual(f["scope"], {"rootPath": ["ROOT_ID"], "excluded": []})
        rows = [[pos[k]["meta"] for k in pos[r]["children"]] for r in pos["GRID_ID"]["children"]]
        self.assertEqual([[c["chartId"] for c in row] for row in rows], [[3], [2, 4], [1]])
        self.assertEqual([sum(c["width"] for c in row) for row in rows], [12, 12, 12])

    def test_missing_database(self):
        client = Mock()
        client.find.return_value = None
        self.assertIsNone(superset.dataset(client))
        client.api.assert_not_called()
        _, meta = build(self.board, [], None)
        self.assertEqual(meta["native_filter_configuration"], [])

    def test_shared_connection_from_public_dataset(self):
        client = Mock()
        client.find.side_effect = [None, None, 1]
        db = {"id": 1, "database_name": superset.SHARED_DB}
        client.api.side_effect = [
            {"result": {"schema": "public", "database": db}},
            {"id": 13},
            {"result": dict(table_name=superset.TABLE, schema="team37", database=db,
                            columns=self.columns, main_dttm_col="pickup_day")},
        ]
        self.assertEqual(superset.dataset(client), 13)
        client.api.assert_any_call("dataset/", "POST", json={
            "database": 1, "schema": "team37", "table_name": superset.TABLE,
        })

    def test_create_dataset(self):
        client = Mock()
        client.find.side_effect = [None, 7]
        client.api.side_effect = [
            {"id": 9},
            {"result": dict(table_name=superset.TABLE, schema="team37", columns=self.columns,
                            database={"database_name": superset.DATABASE}, main_dttm_col="pickup_day")},
        ]
        self.assertEqual(superset.dataset(client), 9)
        client.api.assert_any_call("dataset/", "POST", json={
            "database": 7, "schema": "team37", "table_name": superset.TABLE,
        })

    @patch("superset.dataset", return_value=9)
    @patch("superset.check_data")
    def test_append_and_repeat(self, check, dataset):
        writes = []

        def api(path, method="GET", **kwargs):
            if path == "chart/4":
                return {"result": dict(params="{}", slice_name="line", viz_type="line",
                                       datasource_id=9, datasource_type="table")}
            if path == "dashboard/30/charts":
                return {"result": self.charts.copy()}
            self.assertEqual(path, "dashboard/30")
            if method == "PUT":
                payload = kwargs["json"]
                meta = json.loads(payload["json_metadata"])
                writes.append(meta.pop("positions"))
                self.board.update(position_json=payload["position_json"], json_metadata=json.dumps(meta))
                self.charts.append(chart(4, "line"))
            return {"result": self.board.copy()}

        client = Mock()
        client.find.return_value = 30
        client.api.side_effect = api
        superset.assemble(client, [4, 4])
        superset.assemble(client, [4])
        self.assertEqual(len(writes), 1)
        self.assertEqual({v["meta"]["chartId"] for v in writes[0].values()
                          if isinstance(v, dict) and v["type"] == "CHART"}, {1, 2, 3, 4})
        self.assertEqual(check.call_count, 2)

    def test_wrong_data(self):
        client = Mock()
        client.api.return_value = {"result": [{"data": [{"trips": 0}]}]}
        with self.assertRaisesRegex(ValueError, "100000"):
            superset.check_data(client, 9)

    def test_reject_unsafe_changes(self):
        for obj, key, value in [
            (self.board, "dashboard_title", "team38_taxi_dashboard"),
            (self.board, "position_json", '{"note":{"type":"MARKDOWN"}}'),
            (self.charts[0]["form_data"], "datasource", "10__table"),
            (self.charts[0]["form_data"], "granularity_sqla", "dropoff_at"),
        ]:
            with self.subTest(key=key), patch.dict(obj, {key: value}):
                with self.assertRaises(ValueError):
                    build(self.board, self.charts, 9)
