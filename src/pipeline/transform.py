"""Stage 2: turn raw rows into clean rows, and give every row that is left out a reason.

Each repair is one `Fix`, so the same line of code changes the data and counts the change.
"""

from typing import NamedTuple

from pyspark.sql import DataFrame, Observation, Window
from pyspark.sql import functions as F

from pipeline.config import PERIOD_END, PERIOD_START

# The exports whose app orders are stamped an hour late (F-03). The last one was made on
# 2 May 2026, so a later export is not changed.
FIRST_LATE_EXPORT, LAST_LATE_EXPORT = "2025-04-02", "2026-05-02"
GIFT_CODE = "FREEGIFT"  # F-13
PESEWAS_PER_CEDI = 100

# Why a row can be left out. Any other problem stops the run (see checks.py).
RESENT_COPY, OLDER_COPY, OUTSIDE = "resent copy", "older copy", "outside the two years"
ROW_ID = ["raw_file", "row_in_file"]
# Rows left out are sent to every task, which is fast while they are few. Above this many,
# Spark sorts both sides instead: slower, but it cannot run out of memory.
MAX_ROWS_TO_BROADCAST = 2_000_000

NET_AMOUNT = "quantity * unit_price_ghs - discount_ghs"


class Fix(NamedTuple):
    """In the rows where `when` is true, `column` becomes `becomes`. Both are SQL."""

    name: str
    column: str
    when: str
    becomes: str


EVENT_FIXES = [
    Fix("F-02 translate old action names", "event_type",
        when="event_type IN ('page_view', 'cart_add')",
        becomes="CASE event_type WHEN 'page_view' THEN 'view' ELSE 'add_to_cart' END"),
    Fix("F-09 turn pesewas into cedis", "price_ghs",
        when="price_pesewas IS NOT NULL",
        becomes=f"CAST(CAST(price_pesewas AS DECIMAL(14,0)) / {PESEWAS_PER_CEDI} "
                "AS DECIMAL(12,2))"),
    Fix("F-10 empty guest number 0", "customer_id", when="customer_id = 0", becomes="NULL"),
]
ORDER_LINE_FIXES = [
    Fix("F-03 move late app orders back one hour", "ordered_at",
        when="channel = 'app' AND export_date BETWEEN "
             f"'{FIRST_LATE_EXPORT}' AND '{LAST_LATE_EXPORT}'",
        becomes="ordered_at - INTERVAL 1 HOUR"),
    Fix("F-13 remove the gift code", "promo_code", when="is_gift", becomes="NULL"),
    Fix("F-14 turn customer text into a number", "customer_id",
        when="customer_id LIKE 'C%'", becomes="substring(customer_id, 2)"),
]


class Cleaned(NamedTuple):
    """The rows to keep, the rows left out, and counts that are known once `kept` is written."""

    kept: DataFrame
    left_out: DataFrame
    counts: Observation


def clean_events(raw, products, scope, fixes=EVENT_FIXES):
    events = raw.select(
        F.struct("*").alias("raw"), *ROW_ID, "event_id", "event_ts", "event_type",
        "session_id", "customer_id", "product_id",
        F.expr("CAST(price_ghs AS DECIMAL(12,2))").alias("price_ghs"), "price_pesewas",
        "order_id", "device", "city", "referrer", "app_version")
    return clean(
        events, products, scope, fixes, source="clickstream", time_column="event_ts",
        key=["event_id"], best_copy_first=ROW_ID, copy_reason=RESENT_COPY)


def clean_order_lines(raw, products, scope, fixes=ORDER_LINE_FIXES):
    lines = raw.select(
        F.struct("*").alias("raw"), *ROW_ID,
        F.regexp_extract("raw_file", "export_date=([^/]+)", 1).alias("export_date"),
        "order_id", "line_no", F.col("order_ts").alias("ordered_at"), "customer_id",
        "product_id", "quantity", "unit_price_ghs", "discount_ghs", "promo_code",
        F.expr(f"coalesce(promo_code = '{GIFT_CODE}', false)").alias("is_gift"),
        "channel", "city", "status", "exported_at")
    cleaned = clean(
        lines, products, scope, fixes, source="orders", time_column="ordered_at",
        key=["order_id", "line_no"], copy_reason=OLDER_COPY,
        best_copy_first=[F.desc(column) for column in ("exported_at", *ROW_ID)])
    return cleaned._replace(kept=cleaned.kept.withColumns({
        "customer_id": F.expr("CAST(customer_id AS BIGINT)"),
        "net_amount_ghs": F.expr(f"CAST({NET_AMOUNT} AS DECIMAL(12,2))"),
        "correction_reason": F.lit(None).cast("string")}))  # stage 4 fills it in


def clean(rows, products, scope, fixes, source, time_column, key, best_copy_first, copy_reason):
    """Apply the fixes to the rows of the scope, and separate the rows that are left out."""
    for fix in fixes:
        rows = rows.withColumn(f"fixed {fix.name}", F.expr(f"coalesce({fix.when}, false)"))
        rows = rows.withColumn(fix.column, F.expr(
            f"CASE WHEN `fixed {fix.name}` THEN {fix.becomes} ELSE {fix.column} END"))
    in_scope = F.expr(scope.condition(time_column))

    left_out = find_rows_to_leave_out(
        rows.where(in_scope), time_column, key, best_copy_first, copy_reason)
    to_remove = left_out.select(*ROW_ID)
    if to_remove.count() <= MAX_ROWS_TO_BROADCAST:
        to_remove = F.broadcast(to_remove)

    counts = Observation()
    kept = (
        rows.observe(counts, F.count(F.lit(1)).alias("rows_read"),
                     F.count_if(~in_scope).alias("other_months"),
                     *[F.count_if(f"fixed {fix.name}").alias(fix.name) for fix in fixes])
        .where(in_scope)
        .join(to_remove, ROW_ID, "left_anti")
        .join(F.broadcast(products.select("product_id", "category")), "product_id", "left"))
    return Cleaned(kept, left_out.withColumn("source", F.lit(source)).drop("row_in_file"), counts)


def find_rows_to_leave_out(rows, time_column, key, best_copy_first, copy_reason):
    """Return the worse copies of repeated rows, and the rows outside the two years.

    Few rows are repeated, and they lie close together in time. So the keys are read alone
    first, as numbers, because those are faster to compare. Then only the rows of that time
    are read in full. Two different keys can give the same number. That does no harm, because
    the copies are counted per real key.
    """
    rows = rows.withColumn("key_number", F.xxhash64(*key))
    repeated = (rows.groupBy("key_number")
                .agg(F.count("*").alias("copies"), F.min(time_column).alias("first"),
                     F.max(time_column).alias("last"))
                .where("copies > 1").localCheckpoint())
    first, last = repeated.agg(F.min("first"), F.max("last")).first()
    repeated = F.broadcast(repeated.select("key_number"))
    outside = f"{time_column} < DATE'{PERIOD_START}' OR {time_column} >= DATE'{PERIOD_END}'"
    copies = Window.partitionBy(*key).orderBy(*best_copy_first)
    return (
        rows.where(F.col(time_column).between(first, last)).join(repeated, "key_number")
        .withColumn("copy", F.row_number().over(copies))
        .unionByName(rows.where(outside).join(repeated, "key_number", "left_anti")
                     .withColumn("copy", F.lit(1)))
        .withColumn("reason", F.expr(f"CASE WHEN copy > 1 THEN '{copy_reason}' "
                                     f"WHEN {outside} THEN '{OUTSIDE}' END"))
        .where("reason IS NOT NULL")
        .select(F.concat_ws("/", *key).alias("row_key"), "reason",
                F.expr(f"CAST(trunc({time_column}, 'MM') AS DATE)").alias("month"),
                F.to_json("raw").alias("original_row"), *ROW_ID)
        .localCheckpoint())  # used twice: to fill the quarantine, and to remove these rows
