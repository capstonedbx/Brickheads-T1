import os

import pytest

from mavenmarket.config.loader import Config, ConfigError, load_config

CONFIG_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config")


@pytest.mark.parametrize("env,catalog", [("dev", "maven_market_uc_dev"), ("prod", "maven_market_uc")])
def test_each_env_points_to_its_own_catalog(env, catalog):
    cfg = load_config(env, CONFIG_DIR)
    assert cfg.env == env
    assert cfg.catalog == catalog
    assert cfg.audit_table == f"{catalog}.audit.audit_logs"


def test_placeholders_are_filled_with_catalog():
    cfg = load_config("dev", CONFIG_DIR)
    assert cfg.get("volumes", "checkpoints") == "/Volumes/maven_market_uc_dev/audit/checkpoints"


def test_dev_and_prod_have_same_keys():
    dev = load_config("dev", CONFIG_DIR).as_dict()
    prod = load_config("prod", CONFIG_DIR).as_dict()
    assert dev.keys() == prod.keys()
    assert dev["sources"].keys() == prod["sources"].keys()


def test_source_builds_full_path():
    cfg = Config({"env": "dev", "catalog": "c", "schemas": {"bronze": "bronze"}, "audit": {"table": "t"},
                  "landing": {"base_path": "abfss://landing@acct.dfs.core.windows.net/"},
                  "sources": {"customers": {"path": "/customers/", "table": "customers_raw"}}})
    assert cfg.source("customers")["full_path"] == "abfss://landing@acct.dfs.core.windows.net/customers"
    assert cfg.table("bronze", "customers_raw") == "c.bronze.customers_raw"


def test_missing_key_raises():
    with pytest.raises(ConfigError):
        Config({"env": "dev"})
    cfg = load_config("dev", CONFIG_DIR)
    with pytest.raises(ConfigError):
        cfg.require("does", "not_exist")


def test_wrong_env_file_raises(tmp_path):
    (tmp_path / "dev.yml").write_text("env: prod\ncatalog: x\nschemas: {}\naudit: {}\n")
    with pytest.raises(ConfigError):
        load_config("dev", str(tmp_path))
