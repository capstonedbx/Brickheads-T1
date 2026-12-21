# Databricks notebook source
catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
user = spark.sql("SELECT current_user()").first()[0]
print(f"env={env} catalog={catalog} run by={user}")

schemas = {
    "bronze": "Raw, append-only data as ingested",
    "silver": "Cleansed, conformed, SCD2",
    "gold": "Star schema for BI",
    "audit": "Logs, mappings, checkpoints",
}

for name, comment in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{name} COMMENT '{comment}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.audit.checkpoints COMMENT 'Streaming checkpoints'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.schemas COMMENT 'Auto Loader schema tracking'")

display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
