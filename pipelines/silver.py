# SILVER: typed, cleaned and validated data. Rules come from config/<env>.yml -> expectations.
import sys

from pyspark import pipelines as dp
from pyspark.sql import functions as F

ROOT = spark.conf.get("mm.bundle_root")
sys.path.insert(0, f"{ROOT}/src")

from mavenmarket.config import load_config  # noqa: E402
from mavenmarket.pipeline.quality import expectations, quarantine_condition  # noqa: E402
from mavenmarket.pipeline.specs import (  # noqa: E402
    CUSTOMER_HISTORY_COLUMNS, DATE_PARTS, INVENTORY_JSON_SCHEMA, ORDER_JSON_SCHEMA, ORDER_LOOKUPS,
    PRODUCT_HISTORY_COLUMNS, typed_exprs)

cfg = load_config(spark.conf.get("mm.env"), f"{ROOT}/config")
BRONZE = f"{cfg.catalog}.{cfg.require('schemas', 'bronze')}"
SILVER = f"{cfg.catalog}.{cfg.require('schemas', 'silver')}"
KAFKA_META = ["_source_topic", "_partition", "_offset", "_kafka_ts", "_ingest_ts"]


def rules(table):
    """Apply drop / warn / fail expectations from config to a dataset function."""
    r = expectations(cfg, table)

    def deco(fn):
        if r["drop"]:
            fn = dp.expect_all_or_drop(r["drop"])(fn)
        if r["warn"]:
            fn = dp.expect_all(r["warn"])(fn)
        if r["fail"]:
            fn = dp.expect_all_or_fail(r["fail"])(fn)
        return fn
    return deco


def bronze(name):
    return f"{BRONZE}.{cfg.source(name)['table']}"


# ---------- historical CSV facts (incremental streaming tables) ----------
@dp.table(name=f"{SILVER}.transactions", comment="Historical sales 1997-1998, typed and validated")
@rules("transactions")
def transactions():
    return (spark.readStream.table(bronze("transactions"))
            .selectExpr(*typed_exprs("transactions"), "_source_file", "_ingest_ts"))


@dp.table(name=f"{SILVER}.returns", comment="Product returns, typed and validated")
@rules("returns")
def returns():
    return (spark.readStream.table(bronze("returns"))
            .selectExpr(*typed_exprs("returns"), "_source_file", "_ingest_ts"))


# ---------- small reference tables (materialized views) ----------
@dp.materialized_view(name=f"{SILVER}.stores", comment="Stores, typed")
@rules("stores")
def stores():
    return spark.read.table(bronze("stores")).selectExpr(*typed_exprs("stores")).dropDuplicates(["store_id"])


@dp.materialized_view(name=f"{SILVER}.regions", comment="Sales regions, typed")
@rules("regions")
def regions():
    return spark.read.table(bronze("regions")).selectExpr(*typed_exprs("regions")).dropDuplicates(["region_id"])


@dp.materialized_view(name=f"{SILVER}.calendar", comment="Calendar with date parts")
@rules("calendar")
def calendar():
    return (spark.read.table(bronze("calendar")).selectExpr(*typed_exprs("calendar")).dropDuplicates(["date"])
            .selectExpr("*", *DATE_PARTS))


# ---------- MongoDB master data: snapshot -> SCD ----------
@dp.materialized_view(name=f"{SILVER}.customers_snapshot", comment="Latest Mongo customers, typed (CDC source)")
@rules("customers")
def customers_snapshot():
    return spark.read.table(f"{BRONZE}.customers_raw").selectExpr(*typed_exprs("customers"))


dp.create_streaming_table(name=f"{SILVER}.customers",
                          comment="Customers with history (SCD Type 2: __START_AT / __END_AT)")
dp.create_auto_cdc_from_snapshot_flow(
    target=f"{SILVER}.customers",
    source=f"{SILVER}.customers_snapshot",
    keys=["customer_id"],
    stored_as_scd_type=2,
    track_history_column_list=CUSTOMER_HISTORY_COLUMNS,
)


@dp.materialized_view(name=f"{SILVER}.products_snapshot", comment="Latest Mongo products, typed (CDC source)")
@rules("products")
def products_snapshot():
    return spark.read.table(f"{BRONZE}.products_raw").selectExpr(*typed_exprs("products"))


dp.create_streaming_table(name=f"{SILVER}.products", comment="Current product master (SCD Type 1)")
dp.create_auto_cdc_from_snapshot_flow(
    target=f"{SILVER}.products",
    source=f"{SILVER}.products_snapshot",
    keys=["product_id"],
    stored_as_scd_type=1,
)


# Same snapshot, second target: full product history (SCD Type 2). products stays the simple
# "current price" table used by fact_sales; products_history keeps every price/cost version.
dp.create_streaming_table(name=f"{SILVER}.products_history",
                          comment="Products with history (SCD Type 2: __START_AT / __END_AT)")
dp.create_auto_cdc_from_snapshot_flow(
    target=f"{SILVER}.products_history",
    source=f"{SILVER}.products_snapshot",
    keys=["product_id"],
    stored_as_scd_type=2,
    track_history_column_list=PRODUCT_HISTORY_COLUMNS,
)


# ---------- Kafka events: parse JSON, type, validate, quarantine ----------
def parsed(key, json_schema):
    table = cfg.require("kafka", "topics", key, "table")
    return (spark.readStream.table(f"{BRONZE}.{table}")
            .withColumn("data", F.from_json("raw_value", json_schema))
            .selectExpr(*typed_exprs(key), "raw_value", *KAFKA_META))


@dp.table(name=f"{SILVER}.orders", comment="Live orders from Kafka, typed and validated")
@rules("orders")
def orders():
    return (parsed("orders", ORDER_JSON_SCHEMA).drop("raw_value")
            .withWatermark("event_time", "1 hour")
            .dropDuplicatesWithinWatermark(["order_id"]))


@dp.table(name=f"{SILVER}.orders_enriched",
          comment="Live orders joined with product and store data (stream-static join)")
@rules("orders_enriched")
def orders_enriched():
    """The orders are a stream, products and stores are static tables: each new order is joined once, with the
    product and store data of that moment. Left joins, so an order is never lost."""
    orders_stream = spark.readStream.table(f"{SILVER}.orders")
    products_static = spark.read.table(f"{SILVER}.products").select(*ORDER_LOOKUPS["products"])
    stores_static = spark.read.table(f"{SILVER}.stores").select(*ORDER_LOOKUPS["stores"])
    return (orders_stream
            .join(products_static, "product_id", "left")
            .join(stores_static, "store_id", "left")
            .withColumn("revenue", F.col("quantity") * F.col("product_retail_price")))


@dp.table(name=f"{SILVER}.inventory_events", comment="Live stock changes from Kafka, typed and validated")
@rules("inventory")
def inventory_events():
    return (parsed("inventory", INVENTORY_JSON_SCHEMA).drop("raw_value")
            .withWatermark("event_time", "1 hour")
            .dropDuplicatesWithinWatermark(["event_id"]))


QUARANTINE = f"{SILVER}.{cfg.require('kafka', 'quarantine_table')}"
dp.create_streaming_table(name=QUARANTINE, comment="Kafka messages that failed a drop rule (raw kept for review)")


def quarantine_flow(key, json_schema, rule_table):
    cond = quarantine_condition(expectations(cfg, rule_table)["drop"])

    @dp.append_flow(target=QUARANTINE, name=f"quarantine_{key}")
    def _flow():
        return (parsed(key, json_schema).where(cond)
                .select(F.lit(key).alias("stream"), "raw_value", *KAFKA_META,
                        F.lit(cond).alias("failed_rule_set")))


quarantine_flow("orders", ORDER_JSON_SCHEMA, "orders")
quarantine_flow("inventory", INVENTORY_JSON_SCHEMA, "inventory")
