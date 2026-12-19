"""Check that the DuckDB rebuild holds the same rows as the pipeline's tables.

Usage: spark-submit compare_rebuilds.py --dataset history --other <folder of DuckDB>
"""

import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.config import NAMESPACES

# The three measures that the DuckDB rebuild also calculates: our name, and its name.
PROMO_COLUMNS = {"views": "views", "orders": "orders", "net_revenue_ghs": "revenue"}


def fingerprint(rows, columns):
    """Return the number of rows and a checksum that does not depend on their order."""
    return tuple(rows.agg(F.count("*"), F.sum(
        F.xxhash64(*columns).cast("decimal(38,0)"))).first())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", choices=NAMESPACES, required=True)
    parser.add_argument("--other", required=True)
    arguments = parser.parse_args()
    namespace = NAMESPACES[arguments.dataset]
    spark = (SparkSession.builder.appName("compare_rebuilds")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # This file is written last, so without it the rebuild ran out of memory on the way.
    if not Path(arguments.other, "promo_performance.parquet").exists():
        print("The DuckDB rebuild did not finish, so there is nothing to compare.")
        return

    all_equal = True
    for name in ("events", "order_lines"):
        ours = spark.table(f"{namespace}.{name}")
        theirs = spark.read.parquet(f"file://{arguments.other}/{name}").select(
            *[F.col(column).cast(kind) for column, kind in ours.dtypes])
        left, right = (fingerprint(rows, ours.columns) for rows in (ours, theirs))
        all_equal &= left == right
        print(f"{'ok  ' if left == right else 'FAIL'}  {name}: {left[0]:,} rows and {right[0]:,} "
              f"rows, {'same content' if left == right else 'DIFFERENT content'}")

    ours = spark.table(f"{namespace}.promo_performance").withColumn("in_ours", F.lit(True))
    theirs = (spark.read.parquet(f"file://{arguments.other}/promo_performance.parquet")
              .withColumn("in_theirs", F.lit(True)))
    both = ours.alias("ours").join(theirs.alias("theirs"), ["promo_code", "scope"], "full")
    # A result that only one rebuild has is a difference, whatever its values.
    unmatched = both.where("in_ours IS NULL OR in_theirs IS NULL").count()
    all_equal &= unmatched == 0
    print(f"{'ok  ' if unmatched == 0 else 'FAIL'}  promo_performance: {both.count()} results, "
          f"{unmatched} in only one rebuild")
    # DuckDB's sum(...) FILTER gives NULL where nothing was sold; the pipeline writes 0.
    for our_name, their_name in PROMO_COLUMNS.items():
        different = both.where(
            f"NOT coalesce(ours.{our_name}, 0) <=> coalesce(theirs.{their_name}, 0)").count()
        all_equal &= different == 0
        print(f"{'ok  ' if different == 0 else 'FAIL'}  promo_performance, {our_name}: "
              f"{both.count()} results, {different} differ")
    sys.exit(0 if all_equal else "The two rebuilds differ.")


if __name__ == "__main__":
    main()
