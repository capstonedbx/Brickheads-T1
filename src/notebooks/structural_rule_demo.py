# Databricks notebook source
# STRUCTURAL RULE DEMO: a gold table needs owner_team and data_sensitivity tags.
#   action=create : the approved helper refuses an untagged table; a table made with plain SQL is created,
#                   but nobody except its exempt owner can read a row from it (block_untagged_gold policy)
#   action=tag    : adds the tags, so the rows appear for readers
#   action=cleanup: drops the demo table
import sys

env = dbutils.widgets.get("env")
bundle_root = dbutils.widgets.get("bundle_root")
action = dbutils.widgets.get("action")
sys.path.insert(0, f"{bundle_root}/src")

from mavenmarket.config import load_config  # noqa: E402
from mavenmarket.governance import GovernanceError, load_governance  # noqa: E402
from mavenmarket.governance.rules import create_gold_table, set_table_tags_sql  # noqa: E402
from mavenmarket.logging import AuditLogger, delta_sink  # noqa: E402

cfg = load_config(env, f"{bundle_root}/config")
gov = load_governance(f"{bundle_root}/config")
gold = f"{cfg.catalog}.{cfg.require('schemas', 'gold')}"
user = spark.sql("SELECT session_user()").first()[0]
audit = AuditLogger(job="structural_rule_demo", env=env, user=user, sink=delta_sink(spark, cfg.audit_table))
DEMO, ROWS = "zz_untagged_demo", "SELECT id, 'demo' AS note FROM range(3)"

if action == "create":
    # expected to be refused: the FAILED row in audit_logs is the proof
    with audit.step("create_untagged_gold_table", source=DEMO, reraise=False):
        create_gold_table(spark.sql, gov, gold, DEMO, ROWS, tags={})
    if spark.catalog.tableExists(f"{gold}.{DEMO}"):
        raise GovernanceError("demo table already exists: run action=cleanup first")
    print("1. Helper refused the untagged table, nothing was created.")
    spark.sql(f"CREATE TABLE {gold}.{DEMO} AS {ROWS}")
    print("2. Plain SQL created it. Now run sql/tests/abac_validation.sql as analyst1: it must show 0 rows.")
elif action == "tag":
    spark.sql(set_table_tags_sql(f"{gold}.{DEMO}", "MANAGED",
                                 {"owner_team": "analytics", "data_sensitivity": "internal"}))
    print("Tags added. Wait 2 minutes, then analyst1 sees 3 rows.")
elif action == "cleanup":
    spark.sql(f"DROP TABLE IF EXISTS {gold}.{DEMO}")
    print("Demo table dropped.")
else:
    raise ValueError(f"unknown action {action!r}: use create, tag or cleanup")

display(spark.sql(f"SELECT start_ts, step, status, error_message FROM {cfg.audit_table} "
                  "WHERE job = 'structural_rule_demo' ORDER BY start_ts DESC LIMIT 5"))
