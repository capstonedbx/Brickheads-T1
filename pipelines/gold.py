# GOLD: star schema + aggregates for the dashboards (materialized views over silver).
import sys

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

ROOT = spark.conf.get("mm.bundle_root")
sys.path.insert(0, f"{ROOT}/src")

from mavenmarket.config import load_config  # noqa: E402
from mavenmarket.governance import load_governance, require_gold_tags  # noqa: E402
from mavenmarket.pipeline.specs import DATE_PARTS  # noqa: E402

cfg = load_config(spark.conf.get("mm.env"), f"{ROOT}/config")
gov = load_governance(f"{ROOT}/config")
SILVER = f"{cfg.catalog}.{cfg.require('schemas', 'silver')}"
GOLD = f"{cfg.catalog}.{cfg.require('schemas', 'gold')}"


def date_key(col):
    return F.date_format(col, "yyyyMMdd").cast("int")


def gold_table(name, comment):
    """Structural rule: a gold table without owner_team and data_sensitivity in config/governance.yml
    raises here, so the pipeline update fails before the table is created."""
    require_gold_tags(gov, name)
    return dp.materialized_view(name=f"{GOLD}.{name}", comment=comment)


def store_regions():
    """store_id -> sales_region. Facts carry the region so the ABAC row filter can read it directly."""
    s = spark.read.table(f"{SILVER}.stores").select("store_id", "region_id")
    r = spark.read.table(f"{SILVER}.regions").select("region_id", "sales_region")
    return s.join(r, "region_id", "left").select("store_id", "sales_region")


# ---------- dimensions ----------
@gold_table("dim_date", "Date dimension: the 1997-98 calendar plus every day from the first to the last live order")
def dim_date():
    calendar = spark.read.table(f"{SILVER}.calendar")
    live = (spark.read.table(f"{SILVER}.orders")
            .agg(F.min("transaction_date").alias("first_day"), F.max("transaction_date").alias("last_day"))
            .select(F.explode(F.sequence("first_day", "last_day")).alias("date"))
            .join(calendar.select("date"), "date", "left_anti")
            .selectExpr("date", *DATE_PARTS))
    return calendar.unionByName(live).withColumn("date_key", date_key("date"))


@gold_table("dim_store", "Stores with their sales region")
def dim_store():
    s = spark.read.table(f"{SILVER}.stores")
    r = spark.read.table(f"{SILVER}.regions")
    return s.join(r, "region_id", "left")


@gold_table("dim_product", "Products with margin")
def dim_product():
    return (spark.read.table(f"{SILVER}.products")
            .withColumn("unit_margin", F.col("product_retail_price") - F.col("product_cost"))
            .withColumn("margin_pct", F.round(F.col("unit_margin") / F.col("product_retail_price") * 100, 2)))


@gold_table("dim_product_history", "All product versions (SCD2); is_current marks the latest")
def dim_product_history():
    return (spark.read.table(f"{SILVER}.products_history")
            .withColumn("unit_margin", F.col("product_retail_price") - F.col("product_cost"))
            .withColumn("is_current", F.col("__END_AT").isNull()))


@gold_table("dim_customer_current", "One row per customer (current version): use this for joins on customer_id")
def dim_customer_current():
    return (spark.read.table(f"{SILVER}.customers").where("__END_AT IS NULL")
            .withColumn("full_name", F.concat_ws(" ", "first_name", "last_name")))


@gold_table("dim_customer", "Customers, ALL SCD2 versions (history). For joins use dim_customer_current")
def dim_customer():
    return (spark.read.table(f"{SILVER}.customers")
            .withColumn("full_name", F.concat_ws(" ", "first_name", "last_name"))
            .withColumn("is_current", F.col("__END_AT").isNull()))


# ---------- prices ----------
def original_prices():
    """Price and cost of each product's FIRST version in products_history = the prices in the source data.
    Historical (1997-98) sales and returns always use these, so a later price change in MongoDB never
    rewrites past revenue."""
    w = Window.partitionBy("product_id").orderBy(F.col("__START_AT").asc())
    return (spark.read.table(f"{SILVER}.products_history")
            .withColumn("rn", F.row_number().over(w)).where("rn = 1")
            .select("product_id", "product_retail_price", "product_cost"))


def current_prices():
    """Today's price and cost (SCD1 table), used for live Kafka orders, which happen now."""
    return spark.read.table(f"{SILVER}.products").select("product_id", "product_retail_price", "product_cost")


# ---------- facts ----------
@gold_table("fact_sales", "Historical + live sales with revenue, cost and profit")
@dp.expect("product_price_found", "product_retail_price IS NOT NULL")   # visible in the Data quality tab
def fact_sales():
    cols = ["transaction_date", "product_id", "customer_id", "store_id", "quantity"]
    hist = (spark.read.table(f"{SILVER}.transactions").select(*cols)
            .withColumn("order_id", F.lit(None).cast("string")).withColumn("sales_source", F.lit("historical"))
            .join(original_prices(), "product_id", "left"))
    live = (spark.read.table(f"{SILVER}.orders").select(*cols, "order_id")
            .withColumn("sales_source", F.lit("kafka"))
            .join(current_prices(), "product_id", "left"))
    return (hist.unionByName(live)
            .join(store_regions(), "store_id", "left")
            .withColumn("date_key", date_key("transaction_date"))
            .withColumn("revenue", F.col("quantity") * F.col("product_retail_price"))
            .withColumn("cost", F.col("quantity") * F.col("product_cost"))
            .withColumn("profit", F.col("revenue") - F.col("cost")))


@gold_table("fact_returns", "Returns (1997-98) valued at the original price")
@dp.expect("product_price_found", "product_retail_price IS NOT NULL")
def fact_returns():
    p = original_prices().select("product_id", "product_retail_price")
    return (spark.read.table(f"{SILVER}.returns").join(p, "product_id", "left")
            .join(store_regions(), "store_id", "left")
            .withColumn("date_key", date_key("return_date"))
            .withColumn("return_amount", F.col("quantity") * F.col("product_retail_price")))


@gold_table("inventory_current", "Latest stock level per store and product")
def inventory_current():
    w = (Window.partitionBy("store_id", "product_id")
         .orderBy(F.col("event_time").desc_nulls_last(), F.col("_offset").desc()))
    return (spark.read.table(f"{SILVER}.inventory_events")
            .withColumn("rn", F.row_number().over(w)).where("rn = 1")
            .select("store_id", "product_id", "stock_after", "reorder_point", "stock_status",
                    F.col("event_time").alias("last_event_time"))
            .join(store_regions(), "store_id", "left"))


# ---------- aggregates for dashboards ----------
@gold_table("agg_sales_region_month", "Revenue and profit by region and month")
def agg_sales_region_month():
    f = spark.read.table(f"{GOLD}.fact_sales")
    s = spark.read.table(f"{GOLD}.dim_store").select("store_id", "store_country")   # fact_sales has sales_region
    return (f.join(s, "store_id", "left")
            .groupBy(F.year("transaction_date").alias("year"), F.month("transaction_date").alias("month"),
                     "store_country", "sales_region")
            .agg(F.sum("revenue").alias("revenue"), F.sum("profit").alias("profit"),
                 F.sum("quantity").alias("units"), F.count(F.lit(1)).alias("transactions")))


@gold_table("agg_product_performance",
            "Units, revenue, profit and return rate per product (returns vs historical sales)")
def agg_product_performance():
    sales = (spark.read.table(f"{GOLD}.fact_sales").groupBy("product_id")
             .agg(F.sum("quantity").alias("units_sold"),
                  F.sum(F.when(F.col("sales_source") == "historical", F.col("quantity")))
                  .alias("units_sold_historical"),
                  F.sum(F.when(F.col("sales_source") == "kafka", F.col("quantity"))).alias("units_sold_live"),
                  F.sum("revenue").alias("revenue"), F.sum("profit").alias("profit")))
    rets = (spark.read.table(f"{GOLD}.fact_returns").groupBy("product_id")
            .agg(F.sum("quantity").alias("units_returned")))
    prod = spark.read.table(f"{GOLD}.dim_product").select("product_id", "product_name", "product_brand")
    # returns only exist for 1997-98, so the return rate compares them with 1997-98 sales only
    return (sales.join(rets, "product_id", "left").join(prod, "product_id", "left")
            .fillna({"units_returned": 0, "units_sold_historical": 0, "units_sold_live": 0})
            .withColumn("return_rate_pct",
                        F.round(F.col("units_returned") * 100
                                / F.when(F.col("units_sold_historical") > 0, F.col("units_sold_historical")), 2)))
