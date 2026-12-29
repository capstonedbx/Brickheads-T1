"""Expectations from config and the matching quarantine condition."""

LEVELS = ("drop", "warn", "fail")


def expectations(cfg, table):
    """Returns {"drop": {...}, "warn": {...}, "fail": {...}} for one silver table (empty dicts if none)."""
    rules = cfg.get("expectations", table, default={}) or {}
    unknown = set(rules) - set(LEVELS)
    if unknown:
        raise ValueError(f"expectations.{table} has unknown levels {sorted(unknown)}; use {LEVELS}")
    return {level: dict(rules.get(level) or {}) for level in LEVELS}


def quarantine_condition(rules):
    """SQL condition that is TRUE for rows a drop rule would remove."""
    if not rules:
        return "false"
    return " OR ".join(f"NOT coalesce(({r}), false)" for r in rules.values())
