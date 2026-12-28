"""Silver column specs: bronze text -> typed columns, as SQL expressions (safe under ANSI mode).

Each spec is a list of (target_column, type, source_column). Types:
  str   -> trimmed text, blank -> NULL
  int   -> try_cast to INT
  money -> try_cast to DECIMAL(10,2)
  date  -> accepts M/d/yyyy (CSV) and yyyy-MM-dd (Mongo / Kafka)
  ts    -> try_to_timestamp
  flag  -> TRUE when the value is 1 / true / Y, else FALSE
  upper -> trimmed upper-case text
"""

ORDER_JSON_SCHEMA = (
    "order_id STRING, event_time STRING, transaction_date STRING, stock_date STRING, "
    "product_id STRING, customer_id STRING, store_id STRING, quantity STRING"
)
INVENTORY_JSON_SCHEMA = (
    "event_id STRING, event_time STRING, order_id STRING, inventory_id STRING, store_id STRING, "
    "product_id STRING, event_type STRING, quantity_change STRING, stock_after STRING, "
    "reorder_point STRING, stock_status STRING"
)


def _same(names_types):
    return [(n, t, n) for n, t in names_types]


SPECS = {
    "transactions": _same([("transaction_date", "date"), ("stock_date", "date"), ("product_id", "int"),
                           ("customer_id", "int"), ("store_id", "int"), ("quantity", "int")]),
    "returns": _same([("return_date", "date"), ("product_id", "int"), ("store_id", "int"), ("quantity", "int")]),
    "stores": _same([("store_id", "int"), ("region_id", "int"), ("store_type", "str"), ("store_name", "str"),
                     ("store_street_address", "str"), ("store_city", "str"), ("store_state", "str"),
                     ("store_country", "str"), ("store_phone", "str"), ("first_opened_date", "date"),
                     ("last_remodel_date", "date"), ("total_sqft", "int"), ("grocery_sqft", "int")]),
    "regions": _same([("region_id", "int"), ("sales_district", "str"), ("sales_region", "str")]),
    "calendar": _same([("date", "date")]),
    "customers": _same([("customer_id", "int"), ("customer_acct_num", "str"), ("first_name", "str"),
                        ("last_name", "str"), ("customer_address", "str"), ("customer_city", "str"),
                        ("customer_state_province", "str"), ("customer_postal_code", "str"),
                        ("customer_country", "str"), ("birthdate", "date"), ("marital_status", "str"),
                        ("yearly_income", "str"), ("gender", "str"), ("total_children", "int"),
                        ("num_children_at_home", "int"), ("education", "str"), ("acct_open_date", "date"),
                        ("member_card", "str"), ("occupation", "str"), ("homeowner", "str")]),
    "products": _same([("product_id", "int"), ("product_brand", "str"), ("product_name", "str"),
                       ("product_sku", "str"), ("product_retail_price", "money"), ("product_cost", "money"),
                       ("product_weight", "money"), ("recyclable", "flag"), ("low_fat", "flag")]),
    "orders": [("order_id", "str", "data.order_id"), ("event_time", "ts", "data.event_time"),
               ("transaction_date", "date", "data.transaction_date"), ("stock_date", "date", "data.stock_date"),
               ("product_id", "int", "data.product_id"), ("customer_id", "int", "data.customer_id"),
               ("store_id", "int", "data.store_id"), ("quantity", "int", "data.quantity")],
    "inventory": [("event_id", "str", "data.event_id"), ("event_time", "ts", "data.event_time"),
                  ("order_id", "str", "data.order_id"), ("inventory_id", "str", "data.inventory_id"),
                  ("store_id", "int", "data.store_id"), ("product_id", "int", "data.product_id"),
                  ("event_type", "upper", "data.event_type"), ("quantity_change", "int", "data.quantity_change"),
                  ("stock_after", "int", "data.stock_after"), ("reorder_point", "int", "data.reorder_point"),
                  ("stock_status", "upper", "data.stock_status")],
}

# silver.orders_enriched: columns the orders stream takes from each static table (the join key comes first)
ORDER_LOOKUPS = {
    "products": ["product_id", "product_brand", "product_name", "product_retail_price", "product_cost"],
    "stores": ["store_id", "store_name", "store_city", "store_country", "region_id"],
}

# Date parts of silver.calendar, also used for the live dates in gold.dim_date
DATE_PARTS = [
    "year(date) AS year", "quarter(date) AS quarter", "month(date) AS month",
    "date_format(date, 'MMMM') AS month_name", "date_format(date, 'EEEE') AS day_of_week",
    "dayofweek(date) IN (1, 7) AS is_weekend",
]

# Columns whose change creates a new SCD2 version of a customer
CUSTOMER_HISTORY_COLUMNS = ["customer_address", "customer_city", "customer_state_province",
                            "customer_postal_code", "customer_country", "marital_status", "yearly_income",
                            "member_card", "occupation", "homeowner"]

# Columns whose change creates a new SCD2 version of a product (price/cost changes are the main reason)
PRODUCT_HISTORY_COLUMNS = ["product_brand", "product_name", "product_sku", "product_retail_price",
                           "product_cost", "product_weight", "recyclable", "low_fat"]


def to_expr(target, kind, source):
    s = f"`{source}`" if "." not in source else source
    if kind == "str":
        e = f"nullif(trim({s}), '')"
    elif kind == "upper":
        e = f"upper(nullif(trim({s}), ''))"
    elif kind == "int":
        e = f"try_cast({s} AS INT)"
    elif kind == "money":
        e = f"try_cast({s} AS DECIMAL(10,2))"
    elif kind == "date":
        e = (f"coalesce(try_to_date({s}, 'M/d/yyyy'), "
             f"try_to_date(substr({s}, 1, 10), 'yyyy-MM-dd'))")
    elif kind == "ts":
        e = f"try_to_timestamp({s})"
    elif kind == "flag":
        e = f"coalesce(lower(trim({s})) IN ('1', '1.0', 'true', 'y', 'yes'), false)"
    else:
        raise ValueError(f"unknown type {kind!r} for column {target}")
    return f"{e} AS `{target}`"


def typed_exprs(table):
    """selectExpr() list that turns a bronze table into typed silver columns."""
    return [to_expr(t, k, s) for t, k, s in SPECS[table]]
