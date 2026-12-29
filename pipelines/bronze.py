# Databricks notebook source
# MAGIC %pip install "pymongo>=4.6,<5" "dnspython>=2.4"

# COMMAND ----------

# BRONZE: raw data from ADLS (Auto Loader), MongoDB Atlas (snapshot) and Kafka (stream).
# Every value stays as text; metadata columns record where and when each row arrived.
import sys

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

ROOT = spark.conf.get("mm.bundle_root")
sys.path.insert(0, f"{ROOT}/src")

from mavenmarket.config import load_config  # noqa: E402
from mavenmarket.ingest.kafka import kafka_options  # noqa: E402
from mavenmarket.ingest.mongo import all_columns, fetch_docs, normalize_docs  # noqa: E402

cfg = load_config(spark.conf.get("mm.env"), f"{ROOT}/config")
BRONZE = f"{cfg.catalog}.{cfg.require('schemas', 'bronze')}"
SCOPE = cfg.require("secrets", "scope")


# ---------- ADLS CSV files -> streaming tables (Auto Loader, incremental) ----------
def files_table(name):
    src = cfg.source(name)

    @dp.table(name=f"{BRONZE}.{src['table']}", comment=f"Raw {name} CSV rows from ADLS ({src['path']}/)")
    def _table():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.inferColumnTypes", "false")
            .load(src["full_path"])
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source_system", F.lit("adls_raw"))
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_file_mod_time", F.col("_metadata.file_modification_time"))
        )


for _name in cfg.require("sources"):
    files_table(_name)


# ---------- MongoDB Atlas collections -> materialized views (full snapshot each update) ----------
MONGO_URI = dbutils.secrets.get(SCOPE, cfg.require("mongo", "uri_secret_key"))
MONGO_DB = cfg.require("mongo", "database")


def mongo_table(collection):
    c = cfg.require("mongo", "collections", collection)

    @dp.materialized_view(name=f"{BRONZE}.{c['table']}",
                          comment=f"Snapshot of MongoDB {MONGO_DB}.{collection}")
    def _table():
        rows = normalize_docs(fetch_docs(MONGO_URI, MONGO_DB, collection))
        cols = all_columns(rows)
        schema = StructType([StructField(col, StringType(), True) for col in cols])
        return (
            spark.createDataFrame([tuple(r.get(col) for col in cols) for r in rows], schema)
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source_system", F.lit("mongodb_atlas"))
            .withColumn("_source_db", F.lit(MONGO_DB))
            .withColumn("_source_collection", F.lit(collection))
        )


for _coll in cfg.require("mongo", "collections"):
    mongo_table(_coll)


# ---------- Kafka topics -> streaming tables (raw JSON kept as text) ----------
KAFKA_SECRETS = {
    k: dbutils.secrets.get(SCOPE, cfg.require("kafka", f"{k}_secret_key"))
    for k in ("bootstrap", "api_key", "api_secret")
}


def kafka_table(key):
    t = cfg.require("kafka", "topics", key)
    opts = kafka_options(KAFKA_SECRETS["bootstrap"], KAFKA_SECRETS["api_key"], KAFKA_SECRETS["api_secret"],
                         t["topic"], cfg.get("kafka", "starting_offsets", default="earliest"))

    @dp.table(name=f"{BRONZE}.{t['table']}", comment=f"Raw messages from Kafka topic{t['topic']}",
              table_properties={"pipelines.reset.allowed": "false"})
    def _table():
        return (
            spark.readStream.format("kafka").options(**opts).load()
            .select(
                F.col("key").cast("string").alias("message_key"),
                F.col("value").cast("string").alias("raw_value"),
                F.col("topic").alias("_source_topic"),
                F.col("partition").alias("_partition"),
                F.col("offset").alias("_offset"),
                F.col("timestamp").alias("_kafka_ts"),
            )
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source_system", F.lit("confluent_kafka"))
        )


for _key in cfg.require("kafka", "topics"):
    kafka_table(_key)
