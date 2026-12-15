"""The analyst's promotion report, with the same logic, run by DuckDB on one machine.

Usage: python duckdb_promo_report.py --data <dataset folder> --out <report.csv>

This is a measurement, not the solution. Like spark_promo_report.py, it keeps every
choice made in environment/analyst_promo_report.py, including any mistakes.
"""

import argparse
import time

import duckdb

# DuckDB reads only the columns named here, and stops if a file lacks one of them
# or holds a value that does not fit its type.
REPORT_SQL = """
WITH promotions AS (
    SELECT promo_code, category, starts_at_local, ends_at_local
    FROM read_csv($promotions, header = true, timestampformat = '%Y-%m-%d %H:%M', columns = {
        'promo_code': 'VARCHAR', 'promo_name': 'VARCHAR', 'category': 'VARCHAR',
        'hero_product_id': 'INTEGER', 'discount_pct': 'INTEGER',
        'starts_at_local': 'TIMESTAMP', 'ends_at_local': 'TIMESTAMP'})
),
products AS (
    SELECT product_id::INTEGER AS product_id, category::VARCHAR AS category
    FROM read_parquet($products)
),
events AS (
    SELECT product_id::INTEGER AS product_id, event_type::VARCHAR AS event_type,
           event_ts::TIMESTAMP AS event_ts
    FROM read_parquet($clickstream, hive_partitioning = false)
),
orders AS (
    SELECT order_id::VARCHAR AS order_id, product_id::INTEGER AS product_id,
           order_ts::TIMESTAMP AS order_ts, status::VARCHAR AS status,
           -- Double, not decimal, because the analyst's script calculates in floating point.
           quantity * unit_price_ghs::DOUBLE - discount_ghs::DOUBLE AS revenue
    FROM read_parquet($orders, hive_partitioning = false)
),
event_totals AS (
    SELECT promo.promo_code,
           count(*) FILTER (event_type = 'page_view') AS views,
           count(*) FILTER (event_type = 'cart_add') AS cart_adds,
           count(*) FILTER (event_type = 'purchase') AS purchases
    FROM events
    LEFT JOIN products USING (product_id)
    JOIN promotions AS promo
      ON event_ts >= promo.starts_at_local AND event_ts < promo.ends_at_local
     AND (promo.category = 'ALL' OR products.category = promo.category)
    GROUP BY promo.promo_code
),
order_totals AS (
    SELECT promo.promo_code,
           count(DISTINCT order_id) AS orders,
           round(sum(revenue), 2) AS revenue_ghs
    FROM orders
    LEFT JOIN products USING (product_id)
    JOIN promotions AS promo
      ON order_ts >= promo.starts_at_local AND order_ts < promo.ends_at_local
     AND (promo.category = 'ALL' OR products.category = promo.category)
    WHERE status IS DISTINCT FROM 'cancelled'
    GROUP BY promo.promo_code
)
SELECT promo_code, category, starts_at_local AS starts_at,
       coalesce(views, 0) AS views, coalesce(cart_adds, 0) AS cart_adds,
       coalesce(purchases, 0) AS purchases, coalesce(orders, 0) AS orders,
       coalesce(revenue_ghs, 0) AS revenue_ghs,
       round(purchases / nullif(views, 0), 4) AS view_to_buy
FROM promotions
LEFT JOIN event_totals USING (promo_code)
LEFT JOIN order_totals USING (promo_code)
ORDER BY starts_at, promo_code
"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", required=True)
    parser.add_argument("--out", required=True)
    arguments = parser.parse_args()

    connection = duckdb.connect()
    # The analyst's script treats every timestamp as UTC.
    connection.execute("SET TimeZone = 'UTC'")
    # fetchall, not fetchone: DuckDB 2 refuses a new query until the last one is fully read.
    [(threads, memory)] = connection.execute(
        "SELECT current_setting('threads'), current_setting('memory_limit')").fetchall()
    print(f"DuckDB {duckdb.__version__}, defaults: {threads} threads, {memory} memory")

    start = time.monotonic()
    report = connection.sql(REPORT_SQL, params={
        "promotions": f"{arguments.data}/reference/promotions.csv",
        "products": f"{arguments.data}/reference/products.parquet",
        "clickstream": f"{arguments.data}/clickstream/**/*.parquet",
        "orders": f"{arguments.data}/orders/**/*.parquet",
    })
    report.write_csv(arguments.out, header=True)
    with open(arguments.out, encoding="utf-8") as written:
        promotions = sum(1 for _ in written) - 1  # without the header
    print(f"wrote {promotions} promotions to {arguments.out}")
    print(f"query time {time.monotonic() - start:,.1f} s")


if __name__ == "__main__":
    main()
