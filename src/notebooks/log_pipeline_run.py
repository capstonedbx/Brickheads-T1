# Databricks notebook source
# Copies per-table metrics of the latest pipeline update (rows written, rows dropped by expectations,
# status) from the DLT event log into audit.audit_logs, so pipeline runs are logged like every other job.
import sys
import time

env = dbutils.widgets.get("env")
bundle_root = dbutils.widgets.get("bundle_root")
event_log_table = dbutils.widgets.get("event_log_table")
sys.path.insert(0, f"{bundle_root}/src")

from mavenmarket.config import load_config  # noqa: E402
from mavenmarket.logging import AuditLogger, delta_sink  # noqa: E402
from mavenmarket.logging.audit import AUDIT_COLUMNS, AUDIT_DDL  # noqa: E402
from mavenmarket.logging.pipeline_events import (TERMINAL_STATES, build_rows, flow_metrics_sql,  # noqa: E402
                                                 latest_update_sql, update_state_sql)

cfg = load_config(env, f"{bundle_root}/config")
user = spark.sql("SELECT current_user()").first()[0]
audit = AuditLogger(job="log_pipeline_run", env=env, user=user, sink=delta_sink(spark, cfg.audit_table))

with audit.step("copy_dlt_metrics", source=event_log_table) as s:
    update_id = spark.sql(latest_update_sql(event_log_table)).first()["update_id"]
    # the event log table can lag a little behind the pipeline: wait (max 5 min) until the
    # update's final state is visible, so every table's COMPLETED/FAILED event is there too
    for _ in range(30):
        state_row = spark.sql(update_state_sql(event_log_table, update_id)).first()
        if state_row and state_row["state"] in TERMINAL_STATES:
            break
        time.sleep(10)
    print(f"update {update_id}: {state_row['state'] if state_row else 'no state yet'}")
    records = [r.asDict() for r in spark.sql(flow_metrics_sql(event_log_table, update_id)).collect()]
    rows = build_rows(records, audit.run_id, "mm_medallion", env, user, update_id)
    if rows:
        (spark.createDataFrame([tuple(r[c] for c in AUDIT_COLUMNS) for r in rows], AUDIT_DDL)
         .write.mode("append").saveAsTable(cfg.audit_table))
    s.rows_in = s.rows_out = len(rows)

display(spark.sql(f"SELECT step, status, rows_in, rows_out, rows_dropped, duration_s FROM {cfg.audit_table} "
                  f"WHERE run_id = '{audit.run_id}' ORDER BY step"))
