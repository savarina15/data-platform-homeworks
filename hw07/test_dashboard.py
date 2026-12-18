import json
import os
import unittest
from argparse import Namespace
from unittest.mock import Mock, patch

import dashboard


@patch.dict(os.environ, SUPERSET_URL="http://localhost", SUPERSET_USERNAME="", SUPERSET_PASSWORD="")
class DashboardTest(unittest.TestCase):
    def setUp(self):
        self.board = dict(id=7, dashboard_title=dashboard.TITLE, changed_on="1",
                          position_json=None, json_metadata='{"refresh_frequency": 60}')
        self.dataset = dict(id=9, schema="team37", table_name="team37_taxi",
                            main_dttm_col="pickup_at", columns=[
                                dict(column_name="pickup_at", is_dttm=True),
                                dict(column_name="pickup_zone_id", filterable=True),
                                dict(column_name="vendor_id", filterable=True),
                            ])
        self.charts = [
            dict(id=i, slice_name=kind, form_data=dict(viz_type=kind, datasource="9__table"))
            for i, kind in enumerate(["table", "pie", "big_number_total", "line"], 1)
        ]
        self.writes = []
        session = self.enterContext(patch("dashboard.requests.Session")).return_value
        session.request.side_effect = self.api
        self.enterContext(patch("builtins.print"))
        self.args = Namespace(id=7, zone="pickup_zone_id", apply=True)

    def api(self, method, url, **kwargs):
        path = url.split("/api/v1/")[1]
        if method == "PUT":
            self.assertEqual(path, "dashboard/7")
            self.writes.append(kwargs["json"])
            self.board.update(kwargs["json"])
        data = {
            "security/login": {"access_token": "test"},
            "security/csrf_token/": {"result": "test"},
            "dashboard/7": {"result": self.board.copy()},
            "dashboard/7/charts": {"result": self.charts},
            "dataset/9": {"result": self.dataset},
        }
        return Mock(status_code=200, json=lambda: data[path])

    def test_apply_twice(self):
        dashboard.run(self.args)
        dashboard.run(self.args)
        self.assertEqual(len(self.writes), 1)
        self.assertEqual(set(self.writes[0]), {"position_json", "json_metadata"})
        meta = json.loads(self.board["json_metadata"])
        self.assertEqual(meta["refresh_frequency"], 60)
        filters = meta["native_filter_configuration"]
        self.assertEqual(filters[0]["filterType"], "filter_time")
        self.assertEqual([f["targets"][0] for f in filters[1:]], [
            {"datasetId": 9, "column": {"name": name}} for name in ("pickup_zone_id", "vendor_id")
        ])
        for f in filters:
            self.assertEqual(f["scope"], {"rootPath": ["ROOT_ID"], "excluded": []})
        pos = json.loads(self.board["position_json"])
        rows = [[pos[k]["meta"] for k in pos[r]["children"]] for r in pos["GRID_ID"]["children"]]
        self.assertEqual([[c["chartId"] for c in row] for row in rows], [[3], [2, 4], [1]])
        self.assertEqual([sum(c["width"] for c in row) for row in rows], [12, 12, 12])

    def test_preview(self):
        self.args.apply = False
        dashboard.run(self.args)
        self.assertFalse(self.writes)

    def test_reject_unsafe_changes(self):
        for obj, key, value in [
            (self.board, "dashboard_title", "team38_taxi_dashboard"),
            (self.board, "position_json", '{"note": {"type": "MARKDOWN"}}'),
            (self.dataset, "schema", "team38"),
            (self.dataset, "table_name", "taxi"),
            (self.dataset, "main_dttm_col", "dropoff_at"),
            (self.dataset, "columns", self.dataset["columns"][:-1]),
            (self.charts[0]["form_data"], "datasource", "10__table"),
        ]:
            with self.subTest(key=key), patch.dict(obj, {key: value}):
                with self.assertRaises(ValueError):
                    dashboard.run(self.args)
                self.assertFalse(self.writes)
