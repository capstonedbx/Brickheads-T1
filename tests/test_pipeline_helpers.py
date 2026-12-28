import os
from datetime import datetime, timedelta

import pytest

from mavenmarket.config.loader import load_config
from mavenmarket.ingest.kafka import kafka_options
from mavenmarket.ingest.mongo import all_columns, normalize_docs
from mavenmarket.logging.audit import AUDIT_COLUMNS
from mavenmarket.logging.pipeline_events import build_rows, flow_metrics_sql
from mavenmarket.pipeline.quality import expectations, quarantine_condition
from mavenmarket.pipeline.specs import ORDER_LOOKUPS, SPECS, to_expr, typed_exprs

CONFIG_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config")


@pytest.fixture(scope="module")
def cfg():
    return load_config("dev", CONFIG_DIR)


def test_config_sources_mongo_kafka(cfg):
    assert set(cfg.require("sources")) == {"transactions", "returns", "stores", "regions", "calendar"}
    assert cfg.source("transactions")["full_path"].endswith("/transactions")
    assert set(cfg.require("mongo", "collections")) == {"customers", "products"}
    assert {t["table"] for t in cfg.require("kafka", "topics").values()} == {"orders_raw", "inventory_raw"}


def test_every_expectation_table_has_a_spec(cfg):
    for table in cfg.require("expectations"):
        assert table in SPECS or table == "orders_enriched"   # built from a join, not from a bronze table


def test_order_lookups_use_real_columns_and_never_clash():
    taken = {c[0] for c in SPECS["orders"]}
    for table, key in (("products", "product_id"), ("stores", "store_id")):
        assert ORDER_LOOKUPS[table][0] == key and key in taken
        assert set(ORDER_LOOKUPS[table]) <= {c[0] for c in SPECS[table]}
        assert not taken & set(ORDER_LOOKUPS[table][1:])
        taken |= set(ORDER_LOOKUPS[table])


def test_expectations_split_by_level(cfg):
    r = expectations(cfg, "orders")
    assert "positive_quantity" in r["drop"]
    assert "event_time_present" in r["warn"]
    assert r["fail"] == {}
    assert expectations(cfg, "not_a_table") == {"drop": {}, "warn": {}, "fail": {}}


def test_bad_expectation_level_rejected(cfg):
    class Fake:
        def get(self, *keys, default=None):
            return {"skip": {"x": "1=1"}}
    with pytest.raises(ValueError):
        expectations(Fake(), "t")


def test_quarantine_condition_is_inverse_of_drop_rules():
    cond = quarantine_condition({"a": "quantity > 0", "b": "id IS NOT NULL"})
    assert cond == "NOT coalesce((quantity > 0), false) OR NOT coalesce((id IS NOT NULL), false)"
    assert quarantine_condition({}) == "false"


def test_type_expressions_are_ansi_safe():
    assert to_expr("quantity", "int", "quantity") == "try_cast(`quantity` AS INT) AS `quantity`"
    d = to_expr("transaction_date", "date", "transaction_date")
    assert "try_to_date(`transaction_date`, 'M/d/yyyy')" in d and "yyyy-MM-dd" in d
    assert to_expr("low_fat", "flag", "low_fat").startswith("coalesce(lower(trim(`low_fat`))")
    assert to_expr("product_id", "int", "data.product_id") == "try_cast(data.product_id AS INT) AS `product_id`"
    with pytest.raises(ValueError):
        to_expr("x", "nope", "x")


def test_every_spec_builds():
    for table in SPECS:
        assert len(typed_exprs(table)) == len(SPECS[table])


def test_mongo_and_kafka_helpers():
    rows = normalize_docs([{"_id": 1, "customer_id": 5, "birthdate": ""}])
    assert rows == [{"mongo_id": "1", "customer_id": "5", "birthdate": None}]
    assert all_columns(rows) == ["mongo_id", "customer_id", "birthdate"]
    opts = kafka_options("b:9092", "k", "s", "orders")
    assert opts["subscribe"] == "orders" and opts["kafka.security.protocol"] == "SASL_SSL"


def test_event_log_rows_match_audit_schema():
    t0 = datetime(2026, 12, 23, 10, 0, 0)
    recs = [{"flow_name": "silver.orders", "start_ts": t0, "end_ts": t0 + timedelta(seconds=30),
             "status": "COMPLETED", "rows_out": 98, "rows_dropped": 2},
            {"flow_name": "gold.fact_sales", "start_ts": t0, "end_ts": t0, "status": "FAILED",
             "rows_out": 0, "rows_dropped": 0}]
    rows = build_rows(recs, "run1", "mm_medallion", "dev", "me", "upd1")
    assert list(rows[0]) == list(AUDIT_COLUMNS)
    assert rows[0]["status"] == "SUCCESS" and rows[0]["rows_in"] == 100 and rows[0]["duration_s"] == 30.0
    assert rows[1]["status"] == "FAILED" and rows[1]["error_message"]
    assert "upd1" in flow_metrics_sql("c.audit.pipeline_event_log", "upd1")


def test_recon_check_and_summary():
    from mavenmarket.pipeline.recon import EXPECTED, check, summary
    assert EXPECTED["transactions"] == EXPECTED["transactions_1997"] + EXPECTED["transactions_1998"]
    assert round(EXPECTED["revenue"] - EXPECTED["cost"], 2) == EXPECTED["profit"]
    rows = [check("g", "a", 10, 10), check("g", "b", 1.00, 1.04, 0.05), check("g", "c", 5, 6),
            check("g", "d", 5, 6, warn_only=True), check("g", "e", "1997-01-01", "1997-01-01"),
            check("g", "f", None, None)]
    assert [r["status"] for r in rows] == ["PASS", "PASS", "FAIL", "WARN", "PASS", "PASS"]
    assert summary(rows) == {"PASS": 4, "WARN": 1, "FAIL": 1}


def test_deep_recon_tables_and_columns_exist():
    from mavenmarket.pipeline.recon import COLUMN_SUMS, DATE_RANGES, DISTINCT_KEYS, FOREIGN_KEYS, silver_filter
    from mavenmarket.pipeline.specs import PRODUCT_HISTORY_COLUMNS
    cols = {t: {c[0] for c in spec} for t, spec in SPECS.items()}
    for table, col in list(COLUMN_SUMS) + list(DATE_RANGES) + list(DISTINCT_KEYS):
        assert col in cols[table], (table, col)
    for (ct, cc), (pt, pc) in FOREIGN_KEYS:
        assert cc in cols[ct] and pc in cols[pt]
    assert set(PRODUCT_HISTORY_COLUMNS) <= cols["products"]
    assert silver_filter("customers") == "__END_AT IS NULL" and silver_filter("stores") == "true"


def test_skipped_flows_count_as_success_in_the_audit_log():
    from mavenmarket.logging.pipeline_events import flow_metrics_sql
    sql = " ".join(flow_metrics_sql("c.audit.log", "u1").split())
    assert "IN ('COMPLETED', 'SKIPPED')) > 0 THEN 'COMPLETED'" in sql
