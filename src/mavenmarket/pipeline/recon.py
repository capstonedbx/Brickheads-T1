"""Reconciliation helpers: expected control totals and PASS/FAIL logic (pure Python, unit tested).

EXPECTED values were computed from the original Maven Market CSV files (the same data the teammate
loaded into ADLS and MongoDB). They do not depend on the environment.
"""

EXPECTED = {
    # source / bronze / silver row counts
    "transactions": 269_720, "transactions_1997": 86_837, "transactions_1998": 182_883,
    "returns": 7_087, "stores": 24, "regions": 109, "calendar": 730,
    "customers": 10_281, "products": 1_560,
    # gold control totals (historical sales only)
    "units_sold": 833_489,
    "revenue": 1_764_546.44, "cost": 711_727.66, "profit": 1_052_818.78,
    "revenue_1997": 565_238.13, "revenue_1998": 1_199_308.31,
    "revenue_USA": 1_177_956.44, "revenue_Mexico": 478_915.66, "revenue_Canada": 107_674.34,
    "units_returned": 8_289, "return_amount": 17_432.40,
    "distinct_customers_in_sales": 8_842, "distinct_products_in_sales": 1_559,
    "first_sale_date": "1997-01-01", "last_sale_date": "1998-12-30",
    "customers_USA": 7_359, "customers_Canada": 1_717, "customers_Mexico": 1_205,
}

# One real record per master table, field by field (customer 1 and product 1 from the source CSVs).
SPOT_CHECKS = {
    "customer_1": {"first_name": "Sheri", "last_name": "Nowmer", "customer_city": "Tlaxiaco",
                   "customer_country": "Mexico", "birthdate": "1961-08-26", "member_card": "Bronze"},
    "product_1": {"product_brand": "Washington", "product_name": "Washington Berry Juice",
                  "product_retail_price": "2.85", "product_cost": "0.94"},
}

MONEY_TOLERANCE = 0.05   # rounding differences between pandas floats and Spark decimals


def check(layer, name, expected, actual, tolerance=0.0, warn_only=False):
    """One reconciliation result row. Numbers compare within tolerance; anything else must be equal."""
    if expected is None or actual is None:
        ok = expected == actual
    elif isinstance(expected, (int, float)) and isinstance(actual, (int, float)):
        ok = abs(float(expected) - float(actual)) <= tolerance
    else:
        ok = str(expected) == str(actual)
    status = "PASS" if ok else ("WARN" if warn_only else "FAIL")
    return {"layer": layer, "check": name, "expected": str(expected), "actual": str(actual), "status": status}


def summary(rows):
    """Counts per status, e.g. {'PASS': 40, 'WARN': 1, 'FAIL': 0}."""
    out = {"PASS": 0, "WARN": 0, "FAIL": 0}
    for r in rows:
        out[r["status"]] += 1
    return out


# ---------- deep checks (all values computed from the original CSV files) ----------
# rows per source file in bronze (matched by the year in the file name)
FILE_COUNTS = {"transactions": {"1997": 86_837, "1998": 182_883}}
# exact column totals in silver: (table, column) -> expected sum
COLUMN_SUMS = {
    ("transactions", "quantity"): 833_489, ("returns", "quantity"): 8_289,
    ("customers", "total_children"): 25_730, ("customers", "num_children_at_home"): 8_375,
    ("products", "product_retail_price"): 3_302.96, ("products", "product_cost"): 1_332.19,
    ("products", "product_weight"): 21_535.52,
    ("stores", "total_sqft"): 696_785, ("stores", "grocery_sqft"): 486_234,
}

# number of silver rows matching a condition: (table, SQL condition) -> expected count
CONDITION_COUNTS = {
    ("products", "recyclable"): 873, ("products", "low_fat"): 552,
    ("customers", "last_name IS NULL"): 0,   # the surname of customer 5140 is really the text "None"
    ("customers", "member_card = 'Bronze'"): 5_703, ("customers", "member_card = 'Normal'"): 2_420,
    ("customers", "member_card = 'Golden'"): 1_198, ("customers", "member_card = 'Silver'"): 960,
    ("stores", "store_country = 'USA'"): 13, ("stores", "store_country = 'Mexico'"): 9,
    ("stores", "store_country = 'Canada'"): 2,
    ("transactions", "stock_date > transaction_date"): 0,
}

# (table, column) -> (min, max)
DATE_RANGES = {
    ("transactions", "transaction_date"): ("1997-01-01", "1998-12-30"),
    ("returns", "return_date"): ("1997-01-01", "1998-12-30"),
    ("calendar", "date"): ("1997-01-01", "1998-12-31"),
    ("customers", "birthdate"): ("1910-01-06", "1980-12-24"),
    ("customers", "acct_open_date"): ("1990-01-01", "1994-12-27"),
}

# (table, key) -> distinct values expected in silver
DISTINCT_KEYS = {
    ("customers", "customer_id"): 10_281, ("products", "product_id"): 1_560, ("stores", "store_id"): 24,
    ("regions", "region_id"): 109, ("calendar", "date"): 730,
}

# child (table, column) -> parent (table, column): every value must exist in the parent
FOREIGN_KEYS = [
    (("transactions", "customer_id"), ("customers", "customer_id")),
    (("transactions", "product_id"), ("products", "product_id")),
    (("transactions", "store_id"), ("stores", "store_id")),
    (("returns", "product_id"), ("products", "product_id")),
    (("returns", "store_id"), ("stores", "store_id")),
    (("stores", "region_id"), ("regions", "region_id")),
]


def silver_filter(table):
    """Row filter so SCD2 tables are compared on their current version only."""
    return "__END_AT IS NULL" if table in ("customers", "products_history") else "true"
