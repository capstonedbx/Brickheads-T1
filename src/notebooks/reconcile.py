# Databricks notebook source
# MAGIC %pip install "pymongo>=4.6,<5" "dnspython>=2.4"

# COMMAND ----------

# RECONCILIATION: proves the pipeline loaded the sources completely and correctly.
#   1. source -> bronze : every CSV row and every Mongo document arrived unchanged; every Kafka offset arrived once
#   2. bronze -> silver : rows are only lost through data-quality rules (Kafka: silver + quarantine = bronze)
#   3. silver -> gold   : control totals (units, revenue, cost, profit, returns) match the original data
# Run on the shared cluster AFTER a pipeline update. Stop the Kafka producer before the last update for exact
# Kafka numbers. Results are shown and appended to <catalog>.audit.reconciliation_results.
import sys
import uuid

from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
dbutils.widgets.text("bundle_root", "")
env = dbutils.widgets.get("env")
root = dbutils.widgets.get("bundle_root") or (
    "/Workspace" + dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    .rsplit("/src/", 1)[0])
sys.path.insert(0, f"{root}/src")

from mavenmarket.config import load_config  # noqa: E402
from mavenmarket.ingest.mongo import all_columns, fetch_docs, normalize_docs  # noqa: E402
from mavenmarket.ingest.kafka import kafka_options  # noqa: E402
from mavenmarket.pipeline.recon import (  # noqa: E402
    COLUMN_SUMS, CONDITION_COUNTS, DATE_RANGES, DISTINCT_KEYS, EXPECTED as E, FILE_COUNTS, FOREIGN_KEYS,
    MONEY_TOLERANCE, SPOT_CHECKS, check, silver_filter, summary)
from mavenmarket.pipeline.specs import CUSTOMER_HISTORY_COLUMNS, PRODUCT_HISTORY_COLUMNS, SPECS  # noqa: E402

cfg = load_config(env, f"{root}/config")
C = cfg.catalog
B, S, G = (f"{C}.{cfg.require('schemas', x)}" for x in ("bronze", "silver", "gold"))
SCOPE = cfg.require("secrets", "scope")
results = []


def count(table, where="true"):
    return spark.read.table(table).where(where).count()


def one(sql):
    return spark.sql(sql).first()[0]


def as_float(v):
    return None if v is None else round(float(v), 2)


# COMMAND ----------

# 1a. ADLS CSV -> bronze: same row count and no row missing or changed (exceptAll both ways)
for name, src in cfg.require("sources").items():
    s = cfg.source(name)
    source_df = spark.read.option("header", "true").csv(s["full_path"])
    bronze_df = spark.read.table(f"{B}.{src['table']}").select(*source_df.columns)
    results.append(check("source->bronze", f"{name}: rows in ADLS vs bronze", source_df.count(), bronze_df.count()))
    results.append(check("source->bronze", f"{name}: rows missing from bronze", 0,
                         source_df.exceptAll(bronze_df).count()))
    results.append(check("source->bronze", f"{name}: extra/duplicate rows in bronze", 0,
                         bronze_df.exceptAll(source_df).count()))
    results.append(check("source->bronze", f"{name}: matches original data", E[name], bronze_df.count()))

# COMMAND ----------

# 1b. MongoDB -> bronze: fresh read of each collection compared document by document
uri = dbutils.secrets.get(SCOPE, cfg.require("mongo", "uri_secret_key"))
db = cfg.require("mongo", "database")
for coll, c in cfg.require("mongo", "collections").items():
    rows = normalize_docs(fetch_docs(uri, db, coll))
    cols = all_columns(rows)
    ddl = ", ".join(f"`{k}` STRING" for k in cols)
    mongo_df = spark.createDataFrame([tuple(r.get(k) for k in cols) for r in rows], ddl)
    bronze_df = spark.read.table(f"{B}.{c['table']}").select(*cols)
    key = c["key"]
    results.append(check("source->bronze", f"mongo {coll}: documents vs bronze rows", len(rows), bronze_df.count()))
    results.append(check("source->bronze", f"mongo {coll}: matches original data", E[coll], len(rows)))
    results.append(check("source->bronze", f"mongo {coll}: duplicate {key}", 0,
                         bronze_df.groupBy(key).count().where("count > 1").count()))
    results.append(check("source->bronze", f"mongo {coll}: rows differing from Mongo", 0,
                         mongo_df.exceptAll(bronze_df).count() + bronze_df.exceptAll(mongo_df).count()))

# COMMAND ----------

# 1c. Kafka -> bronze: every message still in the topic is in bronze, and no offset is loaded twice.
# Kafka deletes messages after its retention (7 days), so bronze may hold MORE than the topic: that is expected.
ks = {k: dbutils.secrets.get(SCOPE, cfg.require("kafka", f"{k}_secret_key"))
      for k in ("bootstrap", "api_key", "api_secret")}
for key, t in cfg.require("kafka", "topics").items():
    opts = kafka_options(ks["bootstrap"], ks["api_key"], ks["api_secret"], t["topic"], "earliest")
    topic = (spark.read.format("kafka").options(**opts).option("endingOffsets", "latest").load()
             .select("partition", "offset"))
    bronze = spark.read.table(f"{B}.{t['table']}").select(F.col("_partition").alias("partition"),
                                                          F.col("_offset").alias("offset"))
    loaded_up_to = bronze.groupBy("partition").agg(F.max("offset").alias("max_off"))
    in_scope = topic.join(loaded_up_to, "partition", "left").where("max_off IS NOT NULL AND offset <= max_off")
    newer = topic.join(loaded_up_to, "partition", "left").where("max_off IS NULL OR offset > max_off").count()
    results.append(check("source->bronze", f"kafka {key}: topic messages missing from bronze", 0,
                         in_scope.select("partition", "offset").join(bronze, ["partition", "offset"], "left_anti")
                         .count()))
    results.append(check("source->bronze", f"kafka {key}: duplicate offsets in bronze", 0,
                         bronze.count() - bronze.distinct().count()))
    results.append(check("source->bronze", f"kafka {key}: messages sent after the last pipeline run", 0, newer,
                         warn_only=True))   # WARN only: stop the producer before the last update to get 0

# COMMAND ----------

# 2. bronze -> silver
for name in ("transactions", "returns", "stores", "regions", "calendar"):
    results.append(check("bronze->silver", f"{name}: silver rows (no rule should drop any)", E[name],
                         count(f"{S}.{name}")))
results.append(check("bronze->silver", "customers: current rows (SCD2 __END_AT IS NULL)", E["customers"],
                     count(f"{S}.customers", "__END_AT IS NULL")))
results.append(check("bronze->silver", "customers: one current row per customer_id", 0,
                     one(f"SELECT count(*) FROM (SELECT customer_id FROM {S}.customers WHERE __END_AT IS NULL "
                         f"GROUP BY customer_id HAVING count(*) > 1)")))
results.append(check("bronze->silver", "products: rows", E["products"], count(f"{S}.products")))
for country in ("USA", "Canada", "Mexico"):
    results.append(check("bronze->silver", f"customers in {country}", E[f"customers_{country}"],
                         count(f"{S}.customers", f"__END_AT IS NULL AND customer_country = '{country}'")))
# typing must not silently turn values into NULL
for table, cols in {"transactions": ["transaction_date", "stock_date", "product_id", "customer_id", "store_id",
                                     "quantity"],
                    "customers": ["customer_id", "birthdate", "acct_open_date", "total_children"],
                    "products": ["product_id", "product_retail_price", "product_cost", "product_weight"],
                    "stores": ["store_id", "region_id", "first_opened_date", "total_sqft"],
                    "returns": ["return_date", "product_id", "store_id", "quantity"]}.items():
    for col in cols:
        results.append(check("bronze->silver", f"{table}.{col}: NULLs after typing", 0,
                             count(f"{S}.{table}", f"`{col}` IS NULL")))
# Kafka: every message id in bronze is in silver or in quarantine (never lost); silver holds each id once
q = cfg.require("kafka", "quarantine_table")
for key, silver_table, id_col in (("orders", "orders", "order_id"), ("inventory", "inventory_events", "event_id")):
    t = cfg.require("kafka", "topics", key, "table")
    jid = F.get_json_object("raw_value", f"$.{id_col}").alias(id_col)
    bronze_ids = spark.read.table(f"{B}.{t}").select(jid)
    quarantine_ids = spark.read.table(f"{S}.{q}").where(f"stream = '{key}'").select(jid)
    silver_ids = spark.read.table(f"{S}.{silver_table}").select(id_col)
    kept = silver_ids.union(quarantine_ids).where(f"{id_col} IS NOT NULL").distinct()
    results.append(check("bronze->silver", f"kafka {key}: ids lost between bronze and silver/quarantine", 0,
                         bronze_ids.where(f"{id_col} IS NOT NULL").distinct().join(kept, id_col, "left_anti")
                         .count()))
    results.append(check("bronze->silver", f"kafka {key}: duplicate {id_col} in silver", 0,
                         silver_ids.count() - silver_ids.distinct().count()))
    results.append(check("bronze->silver", f"kafka {key}: unreadable messages not in quarantine", 0,
                         bronze_ids.where(f"{id_col} IS NULL").count()
                         - quarantine_ids.where(f"{id_col} IS NULL").count()))
    if key == "orders":
        b, qn = bronze_ids.count(), quarantine_ids.count()
        if b:
            results.append(check("bronze->silver", "kafka orders: % quarantined (about 2% by design)", "1-4%",
                                 "1-4%" if 1 <= qn * 100 / b <= 4 else f"{qn * 100 / b:.1f}%", warn_only=True))
for col, dim, key in (("product_id", "products", "product_id"), ("customer_id", "customers", "customer_id"),
                      ("store_id", "stores", "store_id")):
    results.append(check("bronze->silver", f"orders: {col} not found in {dim}", 0,
                         one(f"SELECT count(*) FROM {S}.orders o LEFT ANTI JOIN {S}.{dim} d ON o.{col} = d.{key}")))
# stream-static join: every live order is in orders_enriched once, with its product and its store
results.append(check("bronze->silver", "orders_enriched: rows = silver.orders", count(f"{S}.orders"),
                     count(f"{S}.orders_enriched")))
results.append(check("bronze->silver", "orders_enriched: orders without a product or a store", 0,
                     count(f"{S}.orders_enriched", "product_name IS NULL OR store_name IS NULL")))

# COMMAND ----------

# 3. silver -> gold control totals (historical sales must match the original CSVs exactly)
h = spark.sql(f"""
  SELECT count(*) n, sum(quantity) units, sum(revenue) revenue, sum(cost) cost, sum(profit) profit,
         count(DISTINCT customer_id) customers, count(DISTINCT product_id) products,
         CAST(min(transaction_date) AS STRING) first_d, CAST(max(transaction_date) AS STRING) last_d,
         sum(CASE WHEN product_retail_price IS NULL THEN 1 ELSE 0 END) no_price,
         sum(CASE WHEN year(transaction_date) = 1997 THEN revenue END) rev97,
         sum(CASE WHEN year(transaction_date) = 1998 THEN revenue END) rev98,
         sum(CASE WHEN year(transaction_date) = 1997 THEN 1 ELSE 0 END) n97,
         sum(CASE WHEN year(transaction_date) = 1998 THEN 1 ELSE 0 END) n98
  FROM {G}.fact_sales WHERE sales_source = 'historical'""").first()
g = "silver->gold"
results += [
    check(g, "fact_sales historical rows", E["transactions"], h.n),
    check(g, "fact_sales rows 1997", E["transactions_1997"], h.n97),
    check(g, "fact_sales rows 1998", E["transactions_1998"], h.n98),
    check(g, "units sold", E["units_sold"], h.units),
    check(g, "revenue", E["revenue"], as_float(h.revenue), MONEY_TOLERANCE),
    check(g, "cost", E["cost"], as_float(h.cost), MONEY_TOLERANCE),
    check(g, "profit", E["profit"], as_float(h.profit), MONEY_TOLERANCE),
    check(g, "revenue 1997", E["revenue_1997"], as_float(h.rev97), MONEY_TOLERANCE),
    check(g, "revenue 1998", E["revenue_1998"], as_float(h.rev98), MONEY_TOLERANCE),
    check(g, "distinct customers with sales", E["distinct_customers_in_sales"], h.customers),
    check(g, "distinct products sold", E["distinct_products_in_sales"], h.products),
    check(g, "first sale date", E["first_sale_date"], h.first_d),
    check(g, "last sale date", E["last_sale_date"], h.last_d),
    check(g, "sales rows without a product price", 0, h.no_price),
]
for row in spark.sql(f"""SELECT d.store_country, sum(f.revenue) rev FROM {G}.fact_sales f
                         JOIN {G}.dim_store d USING (store_id) WHERE f.sales_source = 'historical'
                         GROUP BY d.store_country""").collect():
    results.append(check(g, f"revenue {row.store_country}", E.get(f"revenue_{row.store_country}"),
                         as_float(row.rev), MONEY_TOLERANCE))
r = spark.sql(f"SELECT count(*) n, sum(quantity) u, sum(return_amount) a FROM {G}.fact_returns").first()
results += [
    check(g, "fact_returns rows", E["returns"], r.n),
    check(g, "units returned", E["units_returned"], r.u),
    check(g, "return amount", E["return_amount"], as_float(r.a), MONEY_TOLERANCE),
    check(g, "dim_store rows", E["stores"], count(f"{G}.dim_store")),
    check(g, "dim_store rows without a region", 0, count(f"{G}.dim_store", "sales_region IS NULL")),
    check(g, "dim_date rows 1997-98", E["calendar"], count(f"{G}.dim_date", "year <= 1998")),
    check(g, "dim_date repeated dates", 0,
          one(f"SELECT count(*) - count(DISTINCT date_key) FROM {G}.dim_date")),
    check(g, "sales without a row in dim_date", 0,
          one(f"SELECT count(*) FROM {G}.fact_sales f LEFT ANTI JOIN {G}.dim_date d ON f.date_key = d.date_key")),
    check(g, "dim_product rows", E["products"], count(f"{G}.dim_product")),
    check(g, "dim_customer current rows", E["customers"], count(f"{G}.dim_customer", "is_current")),
    check(g, "agg_sales_region_month revenue = fact_sales revenue",
          as_float(one(f"SELECT sum(revenue) FROM {G}.fact_sales")),
          as_float(one(f"SELECT sum(revenue) FROM {G}.agg_sales_region_month")), MONEY_TOLERANCE),
]

# COMMAND ----------

# 4. Field-by-field spot checks on one real customer and one real product
cust = spark.sql(f"SELECT * FROM {S}.customers WHERE customer_id = 1 AND __END_AT IS NULL").first()
prod = spark.sql(f"SELECT * FROM {S}.products WHERE product_id = 1").first()
for label, rec in (("customer_1", cust), ("product_1", prod)):
    for field, want in SPOT_CHECKS[label].items():
        got = None if rec is None else rec[field]
        results.append(check("spot check", f"{label}.{field}", want, None if got is None else str(got)))

# COMMAND ----------

# 5. DEEP CHECKS: every column, every key, every total
d = "deep"


def silver(table):
    return spark.read.table(f"{S}.{table}").where(silver_filter(table))


# 5a. rows per source file in bronze
for name, years in FILE_COUNTS.items():
    raw = spark.read.table(f"{B}.{cfg.require('sources', name, 'table')}")
    for year, n in years.items():
        results.append(check(d, f"bronze {name}: rows from the {year} file", n,
                             raw.where(F.col("_source_file").contains(year)).count()))

# 5b. no value lost while typing: for EVERY column, non-blank values in bronze = non-null values in silver
BRONZE_OF = {**{n: cfg.require("sources", n, "table") for n in cfg.require("sources")},
             **{n: c["table"] for n, c in cfg.require("mongo", "collections").items()}}
for table, cols in SPECS.items():
    if table not in BRONZE_OF:
        continue   # Kafka tables are checked by id above
    raw = spark.read.table(f"{B}.{BRONZE_OF[table]}")
    typed = silver(table)
    for target, kind, src in cols:
        if kind == "flag":
            continue   # flags are never NULL by design (blank -> false)
        raw_n = raw.where(f"nullif(trim(`{src}`), '') IS NOT NULL").count()
        results.append(check(d, f"{table}.{target}: values in bronze vs silver", raw_n,
                             typed.where(f"`{target}` IS NOT NULL").count()))

# 5c. column totals, counts, date ranges and distinct keys against the original CSV files
for (table, col), want in COLUMN_SUMS.items():
    got = silver(table).agg(F.sum(col)).first()[0]
    tol = MONEY_TOLERANCE if isinstance(want, float) else 0
    results.append(check(d, f"sum {table}.{col}", want, as_float(got) if tol else got, tol))
for (table, cond), want in CONDITION_COUNTS.items():
    results.append(check(d, f"{table} rows where {cond}", want, silver(table).where(cond).count()))
for (table, col), (lo, hi) in DATE_RANGES.items():
    r = silver(table).agg(F.min(col).cast("string"), F.max(col).cast("string")).first()
    results.append(check(d, f"{table}.{col} range", f"{lo} to {hi}", f"{r[0]} to {r[1]}"))
for (table, key), want in DISTINCT_KEYS.items():
    results.append(check(d, f"distinct {table}.{key}", want, silver(table).select(key).distinct().count()))

# 5d. referential integrity: no orphan keys
for (ct, cc), (pt, pc) in FOREIGN_KEYS:
    orphans = silver(ct).select(cc).join(silver(pt).select(F.col(pc).alias(cc)), cc, "left_anti").count()
    results.append(check(d, f"{ct}.{cc} missing from {pt}", 0, orphans))

# 5e. SCD integrity (customers SCD2, products SCD1 + products_history SCD2)
for table, key, cols in (("customers", "customer_id", CUSTOMER_HISTORY_COLUMNS),
                         ("products_history", "product_id", PRODUCT_HISTORY_COLUMNS)):
    full = spark.read.table(f"{S}.{table}")
    results.append(check(d, f"{table}: keys with more than one current version", 0,
                         full.where("__END_AT IS NULL").groupBy(key).count().where("count > 1").count()))
    results.append(check(d, f"{table}: keys with no current version", 0,
                         full.select(key).distinct()
                         .join(full.where("__END_AT IS NULL").select(key), key, "left_anti").count()))
    results.append(check(d, f"{table}: versions ending before they start", 0,
                         full.where("__END_AT IS NOT NULL AND __END_AT <= __START_AT").count()))
    results.append(check(d, f"{table}: current versions = latest snapshot rows",
                         count(f"{S}.{table.replace('_history', '')}_snapshot"),
                         full.where("__END_AT IS NULL").count()))
p_cols = ["product_id"] + PRODUCT_HISTORY_COLUMNS
results.append(check(d, "products (SCD1) = current products_history (SCD2)", 0,
                     spark.read.table(f"{S}.products").select(*p_cols)
                     .exceptAll(silver("products_history").select(*p_cols)).count()))

# 5f. gold recomputed independently from silver (revenue per store and year must match exactly).
# Historical sales are valued at each product's FIRST version price (the source price).
first = (spark.read.table(f"{S}.products_history").groupBy("product_id").agg(F.min("__START_AT").alias("__START_AT")))
p = (spark.read.table(f"{S}.products_history").join(first, ["product_id", "__START_AT"])
     .select("product_id", "product_retail_price"))
expected_rev = (silver("transactions").join(p, "product_id")
                .groupBy("store_id", F.year("transaction_date").alias("y"))
                .agg(F.sum(F.col("quantity") * F.col("product_retail_price")).alias("want")))
gold_rev = (spark.read.table(f"{G}.fact_sales").where("sales_source = 'historical'")
            .groupBy("store_id", F.year("transaction_date").alias("y")).agg(F.sum("revenue").alias("got")))
results.append(check(d, "fact_sales revenue per store and year = recomputed from silver (groups differing)", 0,
                     expected_rev.join(gold_rev, ["store_id", "y"], "full_outer")
                     .where("got IS NULL OR want IS NULL OR abs(got - want) > 0.01").count()))
results.append(check(d, "fact_sales rows = silver transactions + silver orders",
                     count(f"{S}.transactions") + count(f"{S}.orders"), count(f"{G}.fact_sales")))
results.append(check(d, "agg_sales_region_month units = fact_sales units",
                     one(f"SELECT sum(quantity) FROM {G}.fact_sales"),
                     one(f"SELECT sum(units) FROM {G}.agg_sales_region_month")))
results.append(check(d, "agg_product_performance units = fact_sales units",
                     one(f"SELECT sum(quantity) FROM {G}.fact_sales"),
                     one(f"SELECT sum(units_sold) FROM {G}.agg_product_performance")))
results.append(check(d, "dim_customer rows = silver customers rows (all versions)",
                     count(f"{S}.customers"), count(f"{G}.dim_customer")))
results.append(check(d, "dim_customer_current rows (one per customer)", E["customers"],
                     count(f"{G}.dim_customer_current")))
results.append(check(d, "fact_sales: historical revenue unchanged by later price changes", E["revenue"],
                     as_float(one(f"SELECT sum(revenue) FROM {G}.fact_sales WHERE sales_source = 'historical'")),
                     MONEY_TOLERANCE))
results.append(check(d, "dim_product_history rows = silver products_history rows",
                     count(f"{S}.products_history"), count(f"{G}.dim_product_history")))
results.append(check(d, "inventory_current rows = distinct store/product in inventory_events",
                     one(f"SELECT count(DISTINCT store_id, product_id) FROM {S}.inventory_events"),
                     count(f"{G}.inventory_current")))

# 5g. Kafka business rules
inv, orders = f"{S}.inventory_events", f"{S}.orders"
results += [
    check(d, "inventory: SALE events with quantity_change >= 0", 0,
          count(inv, "event_type = 'SALE' AND quantity_change >= 0")),
    check(d, "inventory: RESTOCK events with quantity_change <= 0", 0,
          count(inv, "event_type = 'RESTOCK' AND quantity_change <= 0")),
    check(d, "inventory: negative stock_after", 0, count(inv, "stock_after < 0"), warn_only=True),
    check(d, "inventory: SALE events whose order is not in silver.orders", 0,
          one(f"SELECT count(*) FROM {inv} i LEFT ANTI JOIN {orders} o ON i.order_id = o.order_id "
              f"WHERE i.event_type = 'SALE'")),
    check(d, "orders: valid orders without a SALE event", 0,
          one(f"SELECT count(*) FROM {orders} o LEFT ANTI JOIN {inv} i ON o.order_id = i.order_id"),
          warn_only=True),
    check(d, "orders: event_time in the future", 0, count(orders, "event_time > current_timestamp()")),
    check(d, "orders: transaction_date differs from event_time date", 0,
          count(orders, "transaction_date <> to_date(event_time)"), warn_only=True),
]

# 5h. audit log: the latest pipeline update was logged with no failed table
last = spark.sql(f"""SELECT count(*) n, sum(CASE WHEN status <> 'SUCCESS' THEN 1 ELSE 0 END) failed
                     FROM {cfg.audit_table} WHERE job = 'mm_medallion' AND run_id =
                     (SELECT max_by(run_id, start_ts) FROM {cfg.audit_table} WHERE job = 'mm_medallion')""").first()
results.append(check(d, "audit_logs: latest pipeline run logged", True, bool(last.n), warn_only=True))
results.append(check(d, "audit_logs: failed tables in latest pipeline run", 0, last.failed or 0))

# COMMAND ----------

# Results: shown here and kept in audit.reconciliation_results as evidence
run_id = str(uuid.uuid4())
out = (spark.createDataFrame(results, "layer STRING, check STRING, expected STRING, actual STRING, status STRING")
       .withColumn("run_id", F.lit(run_id)).withColumn("env", F.lit(env))
       .withColumn("checked_at", F.current_timestamp()))
RESULTS_TABLE = f"{C}.{cfg.require('schemas', 'audit')}.reconciliation_results"
out.write.mode("append").option("mergeSchema", "true").saveAsTable(RESULTS_TABLE)
print(summary(results))
display(out.orderBy(F.expr("CASE status WHEN 'FAIL' THEN 0 WHEN 'WARN' THEN 1 ELSE 2 END"), "layer", "check"))
