"""Check the finished tables again, without using the pipeline's own calculations.

Run through `python run.py check`. The pipeline already checks itself, but a mistake in its
own code could hide there. So this script counts the raw files with Spark instead of reading
their footers, and works out the promotion results in a second way, with hourly totals in
Pandas instead of one large join in Spark. The rules of ADR-005 are written here a second time,
so their numbers are not imported from the pipeline either.
"""

import argparse
import sys
from datetime import timedelta

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.config import NAMESPACES, RAW_FOLDER

KEYS = {
    "events": ["event_id"], "order_lines": ["order_id", "line_no"], "products": ["product_id"],
    "promotions": ["promo_code"], "corrections": ["order_id", "line_no", "raised_on"],
    "promo_performance": ["promo_code", "scope"],
}  # `quarantine` and `run_log` are lists of what happened, so they have no key
RAW_SOURCES = {"clickstream": "events", "orders": "order_lines"}
FIRST_DAY, LAST_DAY = pd.Timestamp("2024-10-01"), pd.Timestamp("2026-09-30")
SILENT_DAYS = [pd.Timestamp("2025-07-12"), pd.Timestamp("2025-07-13")]
LARGE_QUANTITY = 20  # only the large account buys this many units on one line (F-04)
DAYS_IN_WEEK, MAX_WEEKS_AWAY, COMPARABLE_DAYS, DECEMBER = 7, 8, 4, 12
CENT = 0.01  # results are stored with two decimals, so a difference of one cent is rounding


class Report:
    def __init__(self):
        self.failures = 0

    def show(self, name, passed, details=""):
        self.failures += not passed
        print(f"{'ok  ' if passed else 'FAIL'}  {name:<58} {details}", flush=True)


def check_last_run(spark, namespace, report):
    last = spark.sql(f"""SELECT run_id, max_by(rule, logged_at) AS ending
                         FROM {namespace}.run_log WHERE stage = 'run' GROUP BY run_id
                         ORDER BY run_id DESC LIMIT 1""").first()
    report.show("the last run is complete", last.ending == "complete", f"run {last.run_id}")


def check_rows(spark, namespace, raw_folder, report):
    """Every raw row must be in a clean table or in the quarantine."""
    quarantined = {row.source: row["count"] for row in
                   spark.table(f"{namespace}.quarantine").groupBy("source").count().collect()}
    for source, table in RAW_SOURCES.items():
        raw = (spark.read.option("recursiveFileLookup", "true").schema("city STRING")
               .parquet(f"file://{raw_folder}/{source}").count())
        clean = spark.table(f"{namespace}.{table}").count()
        left_out = quarantined.get(source, 0)
        report.show(f"{source}: raw = {table} + quarantine", raw == clean + left_out,
                    f"{raw:,} = {clean:,} + {left_out:,}")
    # The table also keeps corrections of earlier lists, so each row of the list is looked up.
    listed = pd.read_csv(f"{raw_folder}/corrections/finance_corrections.csv", dtype=str)
    key = ["order_id", "line_no", "raised_on"]
    stored = spark.table(f"{namespace}.corrections").select(*key).toPandas().astype(str)
    matched = listed[key].drop_duplicates().merge(stored, on=key)
    found = len(matched)
    left_out = quarantined.get("corrections", 0)
    report.show("corrections: listed = corrections + quarantine",
                len(listed) == found + left_out, f"{len(listed):,} = {found:,} + {left_out:,}")
    # The reasons on the order lines, compared with Finance's own file. An earlier list may
    # have corrected more lines, so only the lines of this list are compared.
    latest = listed.sort_values("raised_on").drop_duplicates(key[:2], keep="last")
    marked = (spark.table(f"{namespace}.order_lines").where("correction_reason IS NOT NULL")
              .select(*key[:2], "correction_reason").toPandas().astype({"line_no": str}))
    both = latest.merge(marked, on=key[:2])
    corrected_lines = len(matched.drop_duplicates(key[:2]))  # a line can be corrected twice
    report.show("order_lines: every corrected line gives Finance's reason",
                len(both) == corrected_lines and both["reason"].equals(both["correction_reason"]),
                f"{len(both):,} lines")


def check_keys(spark, namespace, report):
    for table, key in KEYS.items():
        counts = spark.table(f"{namespace}.{table}").agg(
            F.count("*").alias("rows"), F.count_distinct(*key).alias("keys")).first()
        report.show(f"{table}: no key is empty or repeated", counts.rows == counts.keys,
                    f"{counts.rows:,} rows")


def hourly_totals(spark, namespace):
    """Return one row per hour and category, with the measures of both large tables."""
    buyers = spark.table(f"{namespace}.order_lines").where(f"quantity >= {LARGE_QUANTITY}")
    large = [row.customer_id for row in buyers.select("customer_id").distinct().collect()]
    is_large = F.coalesce(F.col("customer_id").isin(large), F.lit(False))
    per_hour = [F.date_trunc("hour", "at").alias("hour"), "category"]

    events = (spark.table(f"{namespace}.events").withColumnRenamed("event_ts", "at")
              .where("event_type <> 'search' AND price_ghs <> 0").where(~is_large))
    names = {"view": "views", "add_to_cart": "cart_adds", "purchase": "purchases"}
    actions = events.groupBy(*per_hour).agg(
        *[F.count_if(F.col("event_type") == kind).alias(name) for kind, name in names.items()])

    lines = (spark.table(f"{namespace}.order_lines").withColumnRenamed("ordered_at", "at")
             .where("status <> 'cancelled' AND NOT is_gift"))
    net = F.expr("quantity * unit_price_ghs - discount_ghs")
    sales = lines.groupBy(*per_hour).agg(
        F.sum(F.when(~is_large, net)).cast("double").alias("net_revenue_ghs"),
        F.sum(F.when(~is_large, F.col("discount_ghs"))).cast("double").alias("discount_ghs"),
        F.count_if(~is_large & F.col("promo_code").isNull()).alias("lines_without_code"),
        F.sum(F.when(is_large, net)).cast("double").alias("large_account_revenue_ghs"))
    # One order can hold several categories, so orders are counted apart for the whole shop.
    orders = (lines.where(~is_large).cube(*per_hour)
              .agg(F.count_distinct("order_id").alias("orders"))
              .where("hour IS NOT NULL").fillna("ALL", ["category"]))
    totals = actions.join(sales, ["hour", "category"], "full").toPandas()
    shop = totals.drop(columns="category").groupby("hour", as_index=False).sum()
    totals = pd.concat([totals, shop.assign(category="ALL")])
    totals = totals.merge(orders.toPandas(), on=["hour", "category"], how="outer").fillna(0)
    return totals.set_index(["category", "hour"]).sort_index()


def expected_results(totals, promotions):
    """Work out both results of every promotion, with ADR-005 written a second time."""
    touched = {promotion.promo_code: pd.date_range(
        promotion.starts_at.normalize(), promotion.ends_at - pd.Timedelta(seconds=1))
        for promotion in promotions.itertuples()}
    busy = set().union(*touched.values(), SILENT_DAYS)
    ordinary = {day for day in pd.date_range(FIRST_DAY, LAST_DAY) if day not in busy}
    rows = []
    for promotion in promotions.itertuples():
        day = promotion.starts_at.normalize()
        others = []
        for week in range(1, MAX_WEEKS_AWAY + 1):
            away = timedelta(days=week * DAYS_IN_WEEK)
            for other in (day - away, day + away):
                moved = touched[promotion.promo_code] + (other - day)
                if ordinary.issuperset(moved) and (
                        (other.month == DECEMBER) == (day.month == DECEMBER)):
                    others.append(other)
        others = others[:COMPARABLE_DAYS]
        hours = pd.date_range(promotion.starts_at, promotion.ends_at, freq="h", inclusive="left")
        for scope, category in (("category", promotion.category), ("shop", "ALL")):
            of_category = totals.loc[category]
            during = of_category.reindex(hours).fillna(0).sum()
            normal = sum(of_category.reindex(hours + (other - day)).fillna(0).sum()
                         for other in others) / len(others)
            normal = normal.drop(["discount_ghs", "lines_without_code"]).add_prefix("ordinary_")
            rows.append({"promo_code": promotion.promo_code, "scope": scope,
                         "comparable_days": len(others), **during, **normal})
    return pd.DataFrame(rows).set_index(["promo_code", "scope"]).sort_index()


def check_promotions(spark, namespace, report):
    promotions = spark.table(f"{namespace}.promotions").toPandas()
    stored = (spark.table(f"{namespace}.promo_performance").toPandas()
              .set_index(["promo_code", "scope"]).sort_index().astype(float))
    expected = expected_results(hourly_totals(spark, namespace), promotions)
    same_shape = stored.index.equals(expected.index) and set(stored) == set(expected)
    report.show("promo_performance: both ways give the same rows and columns", same_shape,
                f"{len(stored)} rows, {len(stored.columns)} measures")
    if same_shape:
        # Written this way around, a missing value counts as different too.
        different = ~((stored - expected[stored.columns]).abs() <= CENT)
        report.show("promo_performance: both ways give the same values",
                    not different.any(axis=None),
                    f"{stored.size:,} values, {different.sum().sum()} differ")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=NAMESPACES, required=True)
    dataset = parser.parse_args().dataset
    spark = (SparkSession.builder.appName(f"verify {dataset}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    report = Report()
    check_last_run(spark, NAMESPACES[dataset], report)
    check_rows(spark, NAMESPACES[dataset], RAW_FOLDER / dataset, report)
    check_keys(spark, NAMESPACES[dataset], report)
    check_promotions(spark, NAMESPACES[dataset], report)
    if report.failures:
        sys.exit(f"{report.failures} checks failed")
    print("All checks passed.")


if __name__ == "__main__":
    main()
