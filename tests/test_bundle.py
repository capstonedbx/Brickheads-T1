import glob
import os

import yaml

from mavenmarket.config import load_config

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def test_bundle_targets_match_the_config_files():
    for env, target in load("databricks.yml")["targets"].items():
        cfg = load_config(env, os.path.join(ROOT, "config"))
        assert target["variables"] == {"env": cfg.env, "catalog": cfg.catalog}


def test_prod_belongs_to_the_service_principal_and_not_to_a_person():
    prod = load("databricks.yml")["targets"]["prod"]
    assert prod["mode"] == "production"
    assert prod["run_as"] == {"service_principal_name": "${var.deploy_sp}"}
    assert "${var.deploy_sp}" in prod["workspace"]["root_path"]
    assert not any("user_name" in p for p in prod["permissions"])


def test_every_dashboard_is_deployed_with_the_viewers_own_permissions():
    dashboards = load("resources", "dashboards.yml")["targets"]["prod"]["resources"]["dashboards"]
    files = {os.path.basename(p) for p in glob.glob(os.path.join(ROOT, "dashboards", "*.lvdash.json"))}
    assert {os.path.basename(d["file_path"]) for d in dashboards.values()} == files
    assert all(d["embed_credentials"] is False for d in dashboards.values())


def test_prod_is_deployed_only_from_main_and_only_after_the_tests():
    workflow = load(".github", "workflows", "deploy.yml")
    assert workflow[True] == {"push": {"branches": ["main"]}}      # YAML reads the key "on" as True
    deploy = workflow["jobs"]["deploy"]
    assert deploy["needs"] == "test" and deploy["environment"] == "prod"
    commands = [s["run"] for s in deploy["steps"] if "run" in s]
    assert "databricks bundle deploy -t prod" in commands
    assert not any("bundle run" in c for c in commands)
