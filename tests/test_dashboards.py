import glob
import json
import os

import pytest

from mavenmarket.config import load_config
from tools.render_dashboards import render

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FILES = sorted(glob.glob(os.path.join(ROOT, "dashboards", "*.lvdash.json")))


def load(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def encoded_fields(node):
    if isinstance(node, dict):
        if "fieldName" in node:
            yield node["fieldName"]
        for value in node.values():
            yield from encoded_fields(value)
    elif isinstance(node, list):
        for value in node:
            yield from encoded_fields(value)


def test_the_four_required_dashboards_exist():
    assert [os.path.basename(f).split(".")[0] for f in FILES] == [
        "executive_overview", "platform_health", "realtime_ops", "regional_sales"]


@pytest.mark.parametrize("path", FILES)
def test_widgets_match_their_datasets_and_fill_the_grid(path):
    dashboard = load(path)
    datasets = {d["name"] for d in dashboard["datasets"]}
    for page in dashboard["pages"]:
        cells = set()
        for item in page["layout"]:
            widget, p = item["widget"], item["position"]
            area = {(x, y) for x in range(p["x"], p["x"] + p["width"]) for y in range(p["y"], p["y"] + p["height"])}
            assert not cells & area, f"{widget['name']} overlaps another widget"
            cells |= area
            selected = set()
            for query in widget.get("queries", []):
                assert query["query"]["datasetName"] in datasets
                selected |= {f["name"] for f in query["query"]["fields"]}
            assert set(encoded_fields(widget.get("spec", {}))) <= selected, widget["name"]
        rows = max(y for _, y in cells) + 1
        assert len(cells) == 12 * rows, "the page has gaps"


@pytest.mark.parametrize("path", FILES)
def test_every_filter_reaches_a_dataset_that_has_the_column(path):
    dashboard = load(path)
    sql = {d["name"]: "".join(d["queryLines"]) for d in dashboard["datasets"]}
    widgets = [i["widget"] for page in dashboard["pages"] for i in page["layout"]]
    filters = [w for w in widgets if w.get("spec", {}).get("widgetType", "").startswith("filter-")]
    assert filters
    assert any(page["pageType"] == "PAGE_TYPE_GLOBAL_FILTERS" for page in dashboard["pages"])
    for widget in filters:
        names = {q["name"] for q in widget["queries"]}
        assert {f["queryName"] for f in widget["spec"]["encodings"]["fields"]} == names
        for query in widget["queries"]:
            for field in query["query"]["fields"]:
                assert field["name"] in sql[query["query"]["datasetName"]], widget["name"]


@pytest.mark.parametrize("path", FILES)
def test_catalog_comes_from_config(path):
    assert "maven_market_uc" not in json.dumps(load(path))
    cfg = load_config("dev", os.path.join(ROOT, "config"))
    sql = "".join(line for d in render(load(path), cfg)["datasets"] for line in d["queryLines"])
    for schema in ("gold", "silver", "audit"):
        assert sql.count(f" {schema}.") == 0
    assert f"{cfg.catalog}." in sql


def test_regional_dashboard_reads_only_what_regional_managers_may_read():
    sql = "".join(line for d in load(os.path.join(ROOT, "dashboards", "regional_sales.lvdash.json"))["datasets"]
                  for line in d["queryLines"])
    assert "silver." not in sql and "audit." not in sql and "agg_product_performance" not in sql
