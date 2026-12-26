"""Governance rules as plain Python: load config/governance.yml, check it, and build the SQL to apply it.

Nothing here talks to Spark, so every rule is unit tested. src/notebooks/apply_governance.py runs the SQL.
"""
import os

import yaml

MASK_FN = "mask_pii"
REGION_FN = "region_filter"
BLOCK_FN = "deny_all_rows"
MAPPING_TABLE = "user_region_mapping"
ALL_USERS = "account users"
ALTER_KEYWORD = {"MATERIALIZED_VIEW": "MATERIALIZED VIEW", "STREAMING_TABLE": "STREAMING TABLE", "VIEW": "VIEW"}


class GovernanceError(ValueError):
    """Raised when a governance rule is broken."""


def load_governance(config_dir):
    with open(os.path.join(config_dir, "governance.yml"), encoding="utf-8") as fh:
        gov = yaml.safe_load(fh)
    check_tag_values(gov)
    return gov


# ---------- checks ----------
def check_tag_values(gov):
    """Every tag used in the file must be a governed tag with an allowed value."""
    allowed = gov["governed_tags"]
    used = list(gov["catalog_tags"].items())
    for tags in [*gov["schema_tags"].values(), *gov["gold_tables"].values()]:
        used += list((tags or {}).items())
    used += [(r["tag"], r["value"]) for r in gov["column_tags"]]
    used += [("data_region", m["data_region"]) for m in gov["region_mapping"]]
    bad = [f"{k}={v}" for k, v in used if v not in allowed.get(k, [])]
    if bad:
        raise GovernanceError(f"tag values not in governed_tags: {bad}")


def check_emails(gov):
    todo = [m["user_email"] for m in gov["region_mapping"] if "<" in m["user_email"]]
    if todo:
        raise GovernanceError(f"fill in the real login emails in config/governance.yml: {todo}")


def require_gold_tags(gov, table, tags=None):
    """Structural rule: refuse a gold table without the required tags. Call BEFORE creating the table."""
    tags = tags if tags is not None else gov["gold_tables"].get(table)
    missing = [t for t in gov["required_gold_tags"] if not (tags or {}).get(t)]
    if missing:
        raise GovernanceError(f"gold.{table} blocked: missing required tags {missing}. "
                              "Declare them under gold_tables in config/governance.yml")
    bad = [f"{k}={v}" for k, v in tags.items() if v not in gov["governed_tags"].get(k, [])]
    if bad:
        raise GovernanceError(f"gold.{table} blocked: tag values not allowed {bad}")
    return tags


# ---------- SQL builders ----------
def lit(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def ident(name):
    return "`" + str(name).replace("`", "``") + "`"


def principals(names):
    return ", ".join(ident(n) for n in dict.fromkeys(names))


def tag_list(tags):
    return "(" + ", ".join(f"{lit(k)} = {lit(v)}" for k, v in tags.items()) + ")"


def grant_sql(gov, catalog, gold):
    out = []
    for group, g in gov["grants"].items():
        if g.get("catalog"):
            out.append(f"GRANT {', '.join(g['catalog'])} ON CATALOG {catalog} TO {ident(group)}")
        for schema, privileges in (g.get("schemas") or {}).items():
            out.append(f"GRANT {', '.join(privileges)} ON SCHEMA {catalog}.{schema} TO {ident(group)}")
        for table in g.get("gold_tables") or []:
            out.append(f"GRANT SELECT ON TABLE {gold}.{table} TO {ident(group)}")
    return out


def mapping_rows(gov):
    return [(m["user_email"].strip().lower(), m["data_region"], r)
            for m in gov["region_mapping"] for r in m["sales_regions"]]


def mapping_sql(gov, audit):
    table = f"{audit}.{MAPPING_TABLE}"
    values = ", ".join("(" + ", ".join(lit(v) for v in row) + ")" for row in mapping_rows(gov))
    return [
        f"CREATE TABLE IF NOT EXISTS {table} (user_email STRING, data_region STRING, sales_region STRING) "
        "COMMENT 'Which sales regions each regional manager may see (read by the row filter)'",
        f"INSERT OVERWRITE {table} VALUES {values}",
    ]


def function_sql(audit):
    return [
        # One mask for every column type: a VARIANT in and out, so text becomes *** and dates become NULL.
        f"""CREATE OR REPLACE FUNCTION {audit}.{MASK_FN}(val VARIANT) RETURNS VARIANT
            COMMENT 'Masks any PII column: text becomes ***, other types become NULL'
            RETURN CASE WHEN schema_of_variant(val) = 'STRING' THEN CAST('***' AS VARIANT)
                        ELSE CAST(NULL AS VARIANT) END""",
        # Parameter names differ from the column names: inside the subquery a same-named column would win.
        f"""CREATE OR REPLACE FUNCTION {audit}.{REGION_FN}(row_region STRING, table_region STRING) RETURNS BOOLEAN
            COMMENT 'TRUE when the logged-in user is mapped to this row region and to the table data_region tag'
            RETURN EXISTS (SELECT 1 FROM {audit}.{MAPPING_TABLE} m
                           WHERE m.user_email = lower(session_user())
                             AND m.data_region = table_region
                             AND (m.sales_region = row_region OR m.sales_region = '*'))""",
        f"""CREATE OR REPLACE FUNCTION {audit}.{BLOCK_FN}() RETURNS BOOLEAN
            COMMENT 'Hides every row (used for gold tables without the required tags)'
            RETURN FALSE""",
    ]


def policy_sql(gov, catalog, gold, audit, owners):
    """owners = the pipeline's run-as identity. It must be exempt, otherwise the next refresh would write
    masked or filtered data into the tables permanently."""
    if not owners:
        raise GovernanceError("no pipeline table owner found: refusing to create policies without exempting it")
    required = gov["required_gold_tags"]
    has_all = " AND ".join(f"has_tag({lit(t)})" for t in required)
    lacks_one = " OR ".join(f"NOT has_tag({lit(t)})" for t in required)
    everyone = ident(ALL_USERS)
    out = [
        f"""CREATE OR REPLACE POLICY mask_pii ON CATALOG {catalog}
            COMMENT 'Masks every column tagged classification=PII'
            COLUMN MASK {audit}.{MASK_FN}
            TO {everyone} EXCEPT {principals([*gov['pii_exempt_groups'], *owners])}
            FOR TABLES
            MATCH COLUMNS has_tag_value('classification', 'PII') AS pii_col
            ON COLUMN pii_col""",
        f"""CREATE OR REPLACE POLICY block_untagged_gold ON SCHEMA {gold}
            COMMENT 'Structural rule: gold tables without the required tags return no rows'
            ROW FILTER {audit}.{BLOCK_FN}
            TO {everyone} EXCEPT {principals([*gov['structural_exempt_groups'], *owners])}
            FOR TABLES
            WHEN {lacks_one}""",
    ]
    for region in gov["governed_tags"]["data_region"]:
        out.append(
            f"""CREATE OR REPLACE POLICY region_filter_{region.lower()} ON SCHEMA {gold}
            COMMENT 'Regional managers see only their mapped regions in tables tagged data_region={region}'
            ROW FILTER {audit}.{REGION_FN}
            TO {everyone} EXCEPT {principals([*gov['region_exempt_groups'], *owners])}
            FOR TABLES
            WHEN has_tag_value('data_region', {lit(region)}) AND {has_all}
            MATCH COLUMNS has_tag('data_region') AS region_col
            USING COLUMNS (region_col, {lit(region)})""")
    return out


POLICY_NAMES = ("mask_pii", "block_untagged_gold", "region_filter_eu", "region_filter_na", "region_filter_apac")


def wanted_column_tags(gov, columns):
    """columns: (schema, table, column) rows that exist -> {(schema, table, column, tag): value}."""
    wanted = {}
    for schema, table, column in columns:
        for rule in gov["column_tags"]:
            if schema in rule["schemas"] and column in rule["columns"]:
                wanted[(schema, table, column, rule["tag"])] = rule["value"]
    return wanted


def set_table_tags_sql(full_name, table_type, tags):
    return f"ALTER {ALTER_KEYWORD.get(table_type, 'TABLE')} {full_name} SET TAGS {tag_list(tags)}"


def set_column_tag_sql(full_name, table_type, column, tag, value):
    return (f"ALTER {ALTER_KEYWORD.get(table_type, 'TABLE')} {full_name} "
            f"ALTER COLUMN {ident(column)} SET TAGS {tag_list({tag: value})}")


def create_gold_table(run_sql, gov, gold, table, select_sql, tags):
    """The only approved way to create a gold table outside the pipeline: no tags, no table."""
    require_gold_tags(gov, table, tags)
    run_sql(f"CREATE OR REPLACE TABLE {gold}.{table} AS {select_sql}")
    run_sql(set_table_tags_sql(f"{gold}.{table}", "MANAGED", tags))
