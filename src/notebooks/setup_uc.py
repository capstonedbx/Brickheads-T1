# Databricks notebook source
# Creates schemas + volumes for the target env and records the run in audit_logs.
import sys

env = dbutils.widgets.get("env")
bundle_root = dbutils.widgets.get("bundle_root")
force_fail = dbutils.widgets.get("force_fail").lower() == "true"
sys.path.insert(0, f"{bundle_root}/src")

from mavenmarket.config import load_config  # noqa: E402
from mavenmarket.logging import AuditLogger, delta_sink  # noqa: E402

cfg = load_config(env, f"{bundle_root}/config")
catalog = cfg.catalog
user = spark.sql("SELECT current_user()").first()[0]
print(f"env={env} catalog={catalog} run by={user}")

# audit schema must exist before the audit table can be created
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{cfg.require('schemas', 'audit')}")
audit = AuditLogger(job="setup_uc", env=env, user=user, sink=delta_sink(spark, cfg.audit_table))

with audit.step("create_schemas", source="config") as s:
    names = list(cfg.require("schemas").values())
    for name in names:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{name}")
    s.rows_in = s.rows_out = len(names)

with audit.step("create_volumes", source="config") as s:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.audit.checkpoints COMMENT 'Streaming checkpoints'")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.schemas COMMENT 'Auto Loader schema tracking'")
    s.rows_in = s.rows_out = 2

if force_fail:
    # Proof for requirement F2: a failure is logged with its traceback, then the job continues.
    with audit.step("forced_failure_demo", source="test", reraise=False):
        raise RuntimeError("Intentional failure to prove traceback logging")

display(spark.sql(f"SELECT step, status, rows_out, duration_s, error_message "
                  f"FROM {cfg.audit_table} WHERE run_id = '{audit.run_id}' ORDER BY start_ts"))
