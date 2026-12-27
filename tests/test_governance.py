import copy
import os
import re

import pytest

from mavenmarket.governance import GovernanceError, load_governance, require_gold_tags
from mavenmarket.governance import rules as g

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CAT, GOLD, AUDIT = "c", "c.gold", "c.audit"


@pytest.fixture(scope="module")
def gov():
    return load_governance(os.path.join(ROOT, "config"))


def pipeline_gold_tables():
    with open(os.path.join(ROOT, "pipelines", "gold.py"), encoding="utf-8") as fh:
        src = fh.read()
    # every gold table must go through gold_table(), which enforces the structural rule
    assert src.count("dp.materialized_view(") == 1 and "dp.table(" not in src
    return set(re.findall(r'@gold_table\("(\w+)"', src))


# ---------- structural rule ----------
def test_every_gold_table_in_the_pipeline_declares_its_tags(gov):
    assert pipeline_gold_tables() == set(gov["gold_tables"])
    for table in pipeline_gold_tables():
        require_gold_tags(gov, table)


@pytest.mark.parametrize("tags", [None, {}, {"owner_team": "analytics"}, {"data_sensitivity": "internal"},
                                  {"owner_team": "analytics", "data_sensitivity": "top-secret"}])
def test_untagged_gold_table_is_refused(gov, tags):
    with pytest.raises(GovernanceError):
        require_gold_tags(gov, "new_table", tags)


def test_refused_table_is_never_created(gov):
    ran = []
    with pytest.raises(GovernanceError):
        g.create_gold_table(ran.append, gov, GOLD, "t", "SELECT 1", {})
    assert ran == []
    g.create_gold_table(ran.append, gov, GOLD, "t", "SELECT 1",
                        {"owner_team": "analytics", "data_sensitivity": "internal"})
    assert ran[0].startswith("CREATE OR REPLACE TABLE") and "SET TAGS" in ran[1]


def test_required_tags_are_not_inherited_by_gold(gov):
    inherited = {**gov["catalog_tags"], **(gov["schema_tags"].get("gold") or {})}
    assert not set(gov["required_gold_tags"]) & set(inherited)


# ---------- tags ----------
def test_wrong_tag_value_is_rejected(gov):
    bad = copy.deepcopy(gov)
    bad["catalog_tags"]["data_region"] = "MARS"
    with pytest.raises(GovernanceError):
        g.check_tag_values(bad)


def test_column_tags(gov):
    cols = [("bronze", "customers_raw", "first_name"), ("silver", "customers", "birthdate"),
            ("gold", "fact_sales", "sales_region"), ("gold", "fact_sales", "revenue"),
            ("gold", "fact_sales", "store_id"), ("silver", "regions", "sales_region")]
    assert g.wanted_column_tags(gov, cols) == {
        ("bronze", "customers_raw", "first_name", "classification"): "PII",
        ("silver", "customers", "birthdate", "classification"): "PII",
        ("gold", "fact_sales", "sales_region", "data_region"): "NA",
        ("gold", "fact_sales", "revenue", "classification"): "Financial"}


def test_pipeline_objects_use_their_own_alter_keyword():
    assert g.set_column_tag_sql("c.g.t", "MATERIALIZED_VIEW", "a", "k", "v") == \
        "ALTER MATERIALIZED VIEW c.g.t ALTER COLUMN `a` SET TAGS ('k' = 'v')"
    assert g.set_table_tags_sql("c.g.t", "MANAGED", {"k": "v"}) == "ALTER TABLE c.g.t SET TAGS ('k' = 'v')"


# ---------- grants, mapping, policies ----------
def test_least_privilege(gov):
    grants = g.grant_sql(gov, CAT, GOLD)
    managers = " ".join(s for s in grants if "`regional_managers`" in s)
    assert "agg_product_performance" not in managers and "GRANT SELECT ON TABLE c.gold.fact_sales" in managers
    assert not any("`analysts`" in s and ("silver" in s or "bronze" in s) for s in grants)


def test_placeholder_emails_are_caught(gov):
    todo = copy.deepcopy(gov)
    todo["region_mapping"][0]["user_email"] = "rm_central@<your-domain>"
    with pytest.raises(GovernanceError):
        g.check_emails(todo)


def test_pipeline_owner_is_exempt_from_every_policy(gov):
    policies = g.policy_sql(gov, CAT, GOLD, AUDIT, ["owner@x.com"])
    assert len(policies) == len(g.POLICY_NAMES)
    for name, sql in zip(g.POLICY_NAMES, policies):
        assert f"POLICY {name} " in sql
        assert "`owner@x.com`" in sql.split("EXCEPT")[1]
    with pytest.raises(GovernanceError):
        g.policy_sql(gov, CAT, GOLD, AUDIT, [])


def test_pii_is_hidden_from_engineers_and_managers_are_filtered(gov):
    mask, _, region = g.policy_sql(gov, CAT, GOLD, AUDIT, ["o"])[:3]
    assert "mm_engineers" not in mask and "analysts" not in mask
    assert "regional_managers" not in region
