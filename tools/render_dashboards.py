"""Write import-ready dashboards for one environment (Dashboards -> Import dashboard from file).

The files in dashboards/ name tables as schema.table. This adds the catalog from config/<env>.yml:
  python tools/render_dashboards.py dev      -> dashboards/import/dev/*.lvdash.json
"""
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from mavenmarket.config import load_config  # noqa: E402

SOURCE = os.path.join(ROOT, "dashboards")


def add_catalog(sql, cfg):
    schemas = "|".join(cfg.require("schemas").values())
    return re.sub(rf"\b(FROM|JOIN)\s+({schemas})\.", rf"\1 {cfg.catalog}.\2.", sql)


def render(dashboard, cfg):
    for dataset in dashboard["datasets"]:
        dataset["queryLines"] = [add_catalog(line, cfg) for line in dataset["queryLines"]]
    return dashboard


def main(env):
    cfg = load_config(env, os.path.join(ROOT, "config"))
    target = os.path.join(SOURCE, "import", env)
    os.makedirs(target, exist_ok=True)
    for name in sorted(n for n in os.listdir(SOURCE) if n.endswith(".lvdash.json")):
        with open(os.path.join(SOURCE, name), encoding="utf-8") as fh:
            dashboard = render(json.load(fh), cfg)
        with open(os.path.join(target, name), "w", encoding="utf-8") as fh:
            json.dump(dashboard, fh, indent=2)
        print(os.path.join(target, name))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "dev")
