"""What every raw file and every clean table must look like."""

from typing import NamedTuple

# --- raw files

EVENTS_OLD_PLATFORM = {
    "event_id": "string", "session_id": "string", "customer_id": "int64", "product_id": "int32",
    "event_type": "string", "event_ts": "timestamp[us]", "price_ghs": "double",
    "device": "string", "city": "string", "referrer": "string", "order_id": "string",
}
EVENTS_NEW_PLATFORM = {
    "event_id": "string", "session_id": "string", "customer_id": "int64", "product_id": "int32",
    "event_type": "string", "event_ts": "timestamp[us, tz=UTC]", "price_pesewas": "int64",
    "device": "string", "city": "string", "referrer": "string", "order_id": "string",
    "app_version": "string",
}
ORDERS_NUMBER_IDS = {
    "order_id": "string", "line_no": "int32", "customer_id": "int64", "product_id": "int32",
    "quantity": "int32", "unit_price_ghs": "decimal128(12, 2)",
    "discount_ghs": "decimal128(12, 2)", "promo_code": "string", "order_ts": "timestamp[us]",
    "channel": "string", "city": "string", "status": "string", "exported_at": "timestamp[us]",
}
ORDERS_TEXT_IDS = {**ORDERS_NUMBER_IDS, "customer_id": "string"}
PRODUCTS = {
    "product_id": "int32", "product_name": "string", "category": "string",
    "subcategory": "string", "brand": "string", "list_price_ghs": "decimal128(12, 2)",
    "launched_on": "date32[day]",
}
PROMOTIONS = {
    "promo_code": "string", "promo_name": "string", "category": "string",
    "hero_product_id": "int32", "discount_pct": "int32",
    "starts_at_local": "timestamp[us]", "ends_at_local": "timestamp[us]",
}
CORRECTIONS = {
    "order_id": "string", "line_no": "int32", "correct_discount_ghs": "decimal128(12, 2)",
    "reason": "string", "raised_on": "date32[day]",
}


class Source(NamedTuple):
    """One raw source: where its files are, the column with the time, and its known versions."""

    folder: str
    pattern: str
    time_column: str | None
    versions: dict


CLICKSTREAM = Source("clickstream", "*.parquet", "event_ts",
                     {"old platform": EVENTS_OLD_PLATFORM, "new platform": EVENTS_NEW_PLATFORM})
ORDERS = Source("orders", "*.parquet", "order_ts",
                {"number ids": ORDERS_NUMBER_IDS, "text ids": ORDERS_TEXT_IDS})

# What a Parquet file calls a type, and what Spark calls it.
SPARK_TYPES = {
    "string": "STRING", "int32": "INT", "int64": "BIGINT", "double": "DOUBLE",
    "timestamp[us]": "TIMESTAMP", "timestamp[us, tz=UTC]": "TIMESTAMP", "date32[day]": "DATE",
    "decimal128(12, 2)": "DECIMAL(12,2)",
}


def spark_schema(columns):
    return ", ".join(f"{name} {SPARK_TYPES[kind]}" for name, kind in columns.items())


# --- clean tables. Iceberg refuses a row that has no value in a NOT NULL column.

class Table(NamedTuple):
    columns: str
    partitioned_by: str | None = None
    sorted_by: str | None = None


TABLES = {
    "events": Table("""
        event_id STRING NOT NULL, event_ts TIMESTAMP NOT NULL, event_type STRING NOT NULL,
        session_id STRING NOT NULL, customer_id BIGINT, product_id INT, category STRING,
        price_ghs DECIMAL(12,2), order_id STRING, device STRING NOT NULL, city STRING NOT NULL,
        referrer STRING NOT NULL, app_version STRING""", "days(event_ts), category", "event_ts"),
    "order_lines": Table("""
        order_id STRING NOT NULL, line_no INT NOT NULL, ordered_at TIMESTAMP NOT NULL,
        customer_id BIGINT NOT NULL, product_id INT NOT NULL, category STRING NOT NULL,
        quantity INT NOT NULL, unit_price_ghs DECIMAL(12,2) NOT NULL,
        discount_ghs DECIMAL(12,2) NOT NULL, net_amount_ghs DECIMAL(12,2) NOT NULL,
        promo_code STRING, is_gift BOOLEAN NOT NULL, channel STRING NOT NULL,
        city STRING NOT NULL, status STRING NOT NULL, exported_at TIMESTAMP NOT NULL,
        correction_reason STRING""",
                         "months(ordered_at)", "ordered_at"),
    "products": Table("""
        product_id INT NOT NULL, product_name STRING NOT NULL, category STRING NOT NULL,
        subcategory STRING NOT NULL, brand STRING NOT NULL,
        list_price_ghs DECIMAL(12,2) NOT NULL, launched_on DATE NOT NULL"""),
    "promotions": Table("""
        promo_code STRING NOT NULL, promo_name STRING NOT NULL, category STRING NOT NULL,
        hero_product_id INT NOT NULL, discount_pct INT NOT NULL,
        starts_at TIMESTAMP NOT NULL, ends_at TIMESTAMP NOT NULL"""),
    "corrections": Table("""
        order_id STRING NOT NULL, line_no INT NOT NULL, raised_on DATE NOT NULL,
        old_discount_ghs DECIMAL(12,2) NOT NULL, correct_discount_ghs DECIMAL(12,2) NOT NULL,
        reason STRING NOT NULL"""),
    "promo_performance": Table("""
        promo_code STRING NOT NULL, scope STRING NOT NULL, comparable_days INT NOT NULL,
        views BIGINT NOT NULL, cart_adds BIGINT NOT NULL, purchases BIGINT NOT NULL,
        orders BIGINT NOT NULL, net_revenue_ghs DECIMAL(18,2) NOT NULL,
        ordinary_views DECIMAL(18,2) NOT NULL, ordinary_cart_adds DECIMAL(18,2) NOT NULL,
        ordinary_purchases DECIMAL(18,2) NOT NULL, ordinary_orders DECIMAL(18,2) NOT NULL,
        ordinary_net_revenue_ghs DECIMAL(18,2) NOT NULL, discount_ghs DECIMAL(18,2) NOT NULL,
        lines_without_code BIGINT NOT NULL, large_account_revenue_ghs DECIMAL(18,2) NOT NULL,
        ordinary_large_account_revenue_ghs DECIMAL(18,2) NOT NULL"""),
    "quarantine": Table("""
        source STRING NOT NULL, row_key STRING NOT NULL, reason STRING NOT NULL, month DATE,
        original_row STRING NOT NULL, raw_file STRING NOT NULL, run_id STRING NOT NULL""",
                        "month"),
    "run_log": Table("""
        run_id STRING NOT NULL, stage STRING NOT NULL, rule STRING NOT NULL, rows_in BIGINT,
        rows_out BIGINT, rows_changed BIGINT, rows_rejected BIGINT, passed BOOLEAN NOT NULL,
        message STRING, snapshot_id BIGINT, logged_at TIMESTAMP NOT NULL"""),
}
