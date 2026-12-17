"""The analyst's promotion report, with the same logic, run by Spark.

Usage: spark-submit spark_promo_report.py --data <dataset folder> --out <report.csv>

This is a measurement, not the solution. It keeps every choice made in
environment/analyst_promo_report.py, including any mistakes, so that the engine is
the only thing that differs. checks/compare_reports.py confirms the numbers match.
"""

import argparse
import csv
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from experiments.stage_metrics import print_stage_metrics

# Only the columns the report uses. Each has the same name in every raw file.
EVENTS_SCHEMA = "product_id INT, event_type STRING, event_ts TIMESTAMP"
ORDERS_SCHEMA = (
    "order_id STRING, product_id INT, quantity INT, unit_price_ghs DECIMAL(12,2), "
    "discount_ghs DECIMAL(12,2), order_ts TIMESTAMP, status STRING"
)
PRODUCTS_SCHEMA = "product_id INT, category STRING"
PROMOTIONS_SCHEMA = (
    "promo_code STRING, promo_name STRING, category STRING, hero_product_id INT, "
    "discount_pct INT, starts_at_local TIMESTAMP, ends_at_local TIMESTAMP"
)
REPORT_COLUMNS = [
    "promo_code", "category", "starts_at", "views", "cart_adds",
    "purchases", "orders", "revenue_ghs", "view_to_buy",
]


def read_folder(spark, schema, path):
    # recursiveFileLookup reads every file below the folder and ignores folder names.
    # Without it Spark rejects clickstream/, which mixes two folder naming styles.
    # Spark fills a missing column with nulls instead of stopping. Comparing the result
    # with DuckDB, which does stop, is what covers that here.
    return spark.read.schema(schema).option("recursiveFileLookup", "true").parquet(path)


def in_promotion(time_column):
    """Join condition: inside the promotion's window, and in its category if it has one."""
    return (
        (F.col(time_column) >= F.col("starts_at_local"))
        & (F.col(time_column) < F.col("ends_at_local"))
        & ((F.col("promo_category") == "ALL") | (F.col("category") == F.col("promo_category")))
    )


def count_event_type(event_type):
    return F.count_if(F.col("event_type") == event_type)


def build_report(spark, data):
    products = F.broadcast(spark.read.schema(PRODUCTS_SCHEMA)
                           .parquet(f"{data}/reference/products.parquet"))
    promotions = F.broadcast(
        spark.read.schema(PROMOTIONS_SCHEMA)
        # enforceSchema=false makes Spark check the header against the schema.
        .csv(f"{data}/reference/promotions.csv", header=True, enforceSchema=False,
             timestampFormat="yyyy-MM-dd HH:mm", mode="FAILFAST")
        .select("promo_code", F.col("category").alias("promo_category"),
                "starts_at_local", "ends_at_local")
    )

    event_totals = (
        read_folder(spark, EVENTS_SCHEMA, f"{data}/clickstream")
        .join(products, "product_id", "left")
        .join(promotions, in_promotion("event_ts"))
        .groupBy("promo_code")
        .agg(
            count_event_type("page_view").alias("views"),
            count_event_type("cart_add").alias("cart_adds"),
            count_event_type("purchase").alias("purchases"),
        )
    )
    # Double, not decimal, because the analyst's script calculates in floating point.
    revenue = (F.col("quantity") * F.col("unit_price_ghs").cast("double")
               - F.col("discount_ghs").cast("double"))
    order_totals = (
        read_folder(spark, ORDERS_SCHEMA, f"{data}/orders")
        .where(~F.col("status").eqNullSafe("cancelled"))
        .join(products, "product_id", "left")
        .join(promotions, in_promotion("order_ts"))
        .groupBy("promo_code")
        .agg(
            F.count_distinct("order_id").alias("orders"),
            F.round(F.sum(revenue), 2).alias("revenue_ghs"),
        )
    )
    return (
        promotions.join(event_totals, "promo_code", "left")
        .join(order_totals, "promo_code", "left")
        .fillna(0, ["views", "cart_adds", "purchases", "orders", "revenue_ghs"])
        .withColumnsRenamed({"promo_category": "category", "starts_at_local": "starts_at"})
        .withColumn("view_to_buy",
                    F.when(F.col("views") > 0, F.round(F.col("purchases") / F.col("views"), 4)))
        .select(REPORT_COLUMNS)
        .orderBy("starts_at", "promo_code")
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", required=True)
    parser.add_argument("--out", required=True)
    arguments = parser.parse_args()

    spark = (
        SparkSession.builder.appName("spark_promo_report")
        # The analyst's script treats every timestamp as UTC.
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        start = time.monotonic()
        rows = build_report(spark, f"file://{arguments.data}").collect()
        seconds = time.monotonic() - start
        with open(arguments.out, "w", encoding="utf-8", newline="") as report:
            writer = csv.writer(report)
            writer.writerow(REPORT_COLUMNS)
            writer.writerows(rows)
        print(f"wrote {len(rows)} promotions to {arguments.out}")
        print(f"query time {seconds:,.1f} s, without starting Spark")
        print_stage_metrics(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
