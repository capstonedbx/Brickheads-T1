"""Load environment YAML config and expose helpers for table names and paths."""
import os

import yaml

REQUIRED_KEYS = ("env", "catalog", "schemas", "audit")


class ConfigError(ValueError):
    """Raised when a config file is missing or incomplete."""


class Config:
    """Read-only view over one environment's config dictionary."""

    def __init__(self, data):
        missing = [k for k in REQUIRED_KEYS if k not in data]
        if missing:
            raise ConfigError(f"config is missing keys: {missing}")
        self._data = _fill_placeholders(data, {"catalog": data["catalog"]})

    @property
    def env(self):
        return self._data["env"]

    @property
    def catalog(self):
        return self._data["catalog"]

    def get(self, *keys, default=None):
        """Nested lookup: cfg.get('mongo', 'database')."""
        node = self._data
        for key in keys:
            if not isinstance(node, dict) or key not in node:
                return default
            node = node[key]
        return node

    def require(self, *keys):
        """Like get(), but raises ConfigError when the key is absent."""
        value = self.get(*keys)
        if value is None:
            raise ConfigError(f"missing config key: {'.'.join(keys)}")
        return value

    def table(self, layer, name):
        """Fully qualified table name, e.g. table('bronze', 'customers_raw')."""
        schema = self.require("schemas", layer)
        return f"{self.catalog}.{schema}.{name}"

    @property
    def audit_table(self):
        return self.table("audit", self.require("audit", "table"))

    def source(self, name):
        """Source settings plus its full landing path."""
        src = dict(self.require("sources", name))
        base = self.require("landing", "base_path").rstrip("/")
        src["full_path"] = f"{base}/{src['path'].strip('/')}"
        return src

    def as_dict(self):
        return dict(self._data)


def _fill_placeholders(node, values):
    if isinstance(node, dict):
        return {k: _fill_placeholders(v, values) for k, v in node.items()}
    if isinstance(node, list):
        return [_fill_placeholders(v, values) for v in node]
    if isinstance(node, str):
        for key, val in values.items():
            node = node.replace("{" + key + "}", str(val))
        return node
    return node


def load_config(env, config_dir):
    """Load config/<env>.yml from config_dir."""
    path = os.path.join(config_dir, f"{env}.yml")
    if not os.path.exists(path):
        raise ConfigError(f"config file not found: {path}")
    with open(path, encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    if data.get("env") != env:
        raise ConfigError(f"{path} has env={data.get('env')!r}, expected {env!r}")
    return Config(data)
