# Databricks notebook source
# GOVERNANCE: applies config/governance.yml to the catalog. Safe to rerun at any time (it only changes what differs).
# Order matters: grants -> mapping table -> functions -> tags -> policies -> verify.
# Run by a user who owns the catalog (or has MANAGE on it) and has ASSIGN on the governed tags.
import sys

env = dbutils.widgets.get("env")
bundle_root = dbutils.widgets.get("bundle_root")
sys.path.insert(0, f"{bundle_root}/src")

from databricks.sdk import WorkspaceClient  # noqa: E402

from mavenmarket.config import load_config  # noqa: E402
from mavenmarket.governance import GovernanceError, load_governance  # noqa: E402
from mavenmarket.governance import rules as g  # noqa: E402
from mavenmarket.logging import AuditLogger, delta_sink  # noqa: E402

cfg = load_config(env, f"{bundle_root}/config")
gov = load_governance(f"{bundle_root}/config")
catalog = cfg.catalog
schemas = {k: cfg.require("schemas", k) for k in ("bronze", "silver", "gold", "audit")}
gold, audit_schema = f"{catalog}.{schemas['gold']}", f"{catalog}.{schemas['audit']}"
user = spark.sql("SELECT session_user()").first()[0]
audit = AuditLogger(job="apply_governance", env=env, user=user, sink=delta_sink(spark, cfg.audit_table))
schema_list = ", ".join(g.lit(schemas[s]) for s in ("bronze", "silver", "gold"))
INFO = f"{catalog}.information_schema"


def run_all(statements, step):
    for sql in statements:
        print(" ".join(sql.split())[:160])
        spark.sql(sql)
    step.rows_in = step.rows_out = len(statements)


# COMMAND ----------

# 1. PREFLIGHT: stop early with a clear message instead of half-applying the rules
with audit.step("preflight", source="config/governance.yml") as s:
    g.check_emails(gov)
    api = WorkspaceClient().api_client
    problems = []
    for tag, values in gov["governed_tags"].items():
        try:
            found = {v["name"] for v in api.do("GET", f"/api/2.1/tag-policies/{tag}").get("values", [])}
            if not set(values) <= found:
                problems.append(f"governed tag {tag}: add the values {sorted(set(values) - found)}")
        except Exception as exc:  # noqa: BLE001 - reported below
            problems.append(f"governed tag {tag}: not found or not readable ({exc})")
    if problems:
        raise GovernanceError("Fix in Catalog -> Govern -> Governed Tags: " + "; ".join(problems))

    tables = {(r.table_schema, r.table_name): r for r in spark.sql(
        f"SELECT table_schema, table_name, table_type, table_owner FROM {INFO}.tables "
        f"WHERE table_schema IN ({schema_list}) AND table_name NOT LIKE '\\\\_\\\\_%' "
        "AND table_name NOT LIKE 'event_log%'").collect()}
    missing = [t for t in gov["gold_tables"] if (schemas["gold"], t) not in tables]
    if missing:
        raise GovernanceError(f"gold tables in config but not in the catalog: {missing}. Run the medallion job first")
    if "sales_region" not in spark.table(f"{gold}.fact_sales").columns:
        raise GovernanceError("fact_sales has no sales_region yet: deploy the new pipelines/gold.py and run medallion")
    # The identity that refreshes the pipeline tables. It must be exempt from every policy.
    owners = sorted({r.table_owner for r in tables.values()
                     if r.table_type in ("MATERIALIZED_VIEW", "STREAMING_TABLE")})
    print("pipeline owner(s), exempt from all policies:", owners)
    s.rows_in = s.rows_out = len(tables)

# COMMAND ----------

# 2. GRANTS, MAPPING TABLE, FUNCTIONS
with audit.step("grants", source="config/governance.yml") as s:
    run_all(g.grant_sql(gov, catalog, gold), s)

with audit.step("user_region_mapping", source="config/governance.yml") as s:
    run_all(g.mapping_sql(gov, audit_schema), s)

with audit.step("policy_functions", source="mavenmarket.governance") as s:
    run_all(g.function_sql(audit_schema), s)

# COMMAND ----------


# 3. TAGS: read what is already set, change only the differences
def current_column_tags():
    return {(r.schema_name, r.table_name, r.column_name, r.tag_name): r.tag_value
            for r in spark.sql(f"SELECT * FROM {INFO}.column_tags").collect()}


def current_table_tags():
    return {(r.schema_name, r.table_name, r.tag_name): r.tag_value
            for r in spark.sql(f"SELECT * FROM {INFO}.table_tags").collect()}


with audit.step("tags_catalog_and_schemas", source="config/governance.yml") as s:
    run_all([f"ALTER CATALOG {catalog} SET TAGS {g.tag_list(gov['catalog_tags'])}"]
            + [f"ALTER SCHEMA {catalog}.{schemas[name]} SET TAGS {g.tag_list(tags)}"
               for name, tags in gov["schema_tags"].items()], s)

with audit.step("tags_gold_tables", source="config/governance.yml") as s:
    have, todo = current_table_tags(), []
    for table, tags in gov["gold_tables"].items():
        g.require_gold_tags(gov, table)
        if any(have.get((schemas["gold"], table, k)) != v for k, v in tags.items()):
            todo.append(g.set_table_tags_sql(f"{gold}.{table}", tables[(schemas["gold"], table)].table_type, tags))
    run_all(todo, s)

with audit.step("tags_columns", source="config/governance.yml") as s:
    columns = [(r.table_schema, r.table_name, r.column_name) for r in spark.sql(
        f"SELECT table_schema, table_name, column_name FROM {INFO}.columns "
        f"WHERE table_schema IN ({schema_list})").collect() if (r.table_schema, r.table_name) in tables]
    wanted, have = g.wanted_column_tags(gov, columns), current_column_tags()
    run_all([g.set_column_tag_sql(f"{catalog}.{sc}.{t}", tables[(sc, t)].table_type, c, tag, value)
             for (sc, t, c, tag), value in wanted.items() if have.get((sc, t, c, tag)) != value], s)

# COMMAND ----------

# 4. POLICIES
with audit.step("policies", source="mavenmarket.governance") as s:
    run_all(g.policy_sql(gov, catalog, gold, audit_schema, owners), s)

# COMMAND ----------

# 5. VERIFY: every tag and policy is in place, and no masked value was ever written into a table
with audit.step("verify", source=catalog) as s:
    have_cols, have_tabs = current_column_tags(), current_table_tags()
    policies = {value for scope in (f"CATALOG {catalog}", f"SCHEMA {gold}")
                for row in spark.sql(f"SHOW POLICIES ON {scope}").collect() for value in row.asDict().values()}
    results = [
        ("column tags missing or different", 0, sum(have_cols.get(k) != v for k, v in wanted.items())),
        ("gold tables without a required tag", 0,
         sum(any((schemas["gold"], t, k) not in have_tabs for k in gov["required_gold_tags"])
             for sc, t in tables if sc == schemas["gold"])),
        ("policies missing", 0, len(set(g.POLICY_NAMES) - policies)),
    ]
    if user in owners:   # the exempt identity must see real values; *** here means masked data was saved
        results.append(("*** stored in gold.dim_customer_current", 0, spark.sql(
            f"SELECT count(*) FROM {gold}.dim_customer_current WHERE first_name = '***'").first()[0]))
        results.append(("customers without a birthdate (as pipeline owner)", 0, spark.sql(
            f"SELECT count(*) FROM {gold}.dim_customer_current WHERE birthdate IS NULL").first()[0]))
    rows = [(name, str(exp), str(act), "PASS" if exp == act else "FAIL") for name, exp, act in results]
    display(spark.createDataFrame(rows, "check STRING, expected STRING, actual STRING, result STRING"))
    failed = [r for r in rows if r[3] == "FAIL"]
    s.rows_in, s.rows_out = len(rows), len(rows) - len(failed)
    if failed:
        raise GovernanceError(f"verification failed: {failed}")

# COMMAND ----------

display(spark.sql(f"SHOW POLICIES ON CATALOG {catalog}"))
display(spark.sql(f"SHOW POLICIES ON SCHEMA {gold}"))
display(spark.sql(f"SELECT * FROM {audit_schema}.{g.MAPPING_TABLE} ORDER BY ALL"))
