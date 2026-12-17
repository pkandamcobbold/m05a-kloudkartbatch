"""Build the same clean tables with DuckDB, a single-machine engine, as Parquet files.

Usage: python duckdb_rebuild.py --data <dataset folder> --out <folder> [--threads N --memory 5GB]

This is the alternative in ADR-001, not the solution. It applies the same fixes, removes the
same repeats, applies Finance's corrections and measures the promotions. It has no branches,
no versions and no checks, because plain files cannot offer them. Afterwards
compare_rebuilds.py checks that the tables hold the same rows as the pipeline's.
"""

import argparse
import shutil
import time
from collections import namedtuple
from pathlib import Path

import duckdb

from pipeline.config import PERIOD_END, PERIOD_START
from pipeline.promotions import LARGE_QUANTITY, WINDOW_COLUMNS, Window, time_windows
from pipeline.transform import FIRST_LATE_EXPORT, GIFT_CODE, LAST_LATE_EXPORT, PESEWAS_PER_CEDI

Promotion = namedtuple("Promotion", "promo_code category starts_at ends_at")
IN_PERIOD = "{column} >= DATE '" + str(PERIOD_START) + "' AND {column} < DATE '" + str(
    PERIOD_END) + "'"

STEPS = {
    "products, promotions, corrections": """
        CREATE TABLE products AS FROM read_parquet('{data}/reference/products.parquet');
        CREATE TABLE promotions AS
            SELECT * RENAME (starts_at_local AS starts_at, ends_at_local AS ends_at)
            FROM read_csv('{data}/reference/promotions.csv', header = true,
                timestampformat = '%Y-%m-%d %H:%M', columns = {{'promo_code': 'VARCHAR',
                'promo_name': 'VARCHAR', 'category': 'VARCHAR', 'hero_product_id': 'INTEGER',
                'discount_pct': 'INTEGER', 'starts_at_local': 'TIMESTAMP',
                'ends_at_local': 'TIMESTAMP'}});
        CREATE TABLE raw_corrections AS
            FROM read_csv('{data}/corrections/finance_corrections.csv', header = true,
                columns = {{'order_id': 'VARCHAR', 'line_no': 'INTEGER',
                'correct_discount_ghs': 'DECIMAL(12,2)', 'reason': 'VARCHAR',
                'raised_on': 'DATE'}})""",
    "find repeated events": """
        CREATE VIEW raw_events AS
            SELECT event_id, event_ts::TIMESTAMP AS event_ts, event_type, session_id, customer_id,
                   product_id, CAST(price_ghs AS DECIMAL(12,2)) AS price_ghs, order_id, device,
                   city, referrer, NULL::VARCHAR AS app_version, filename, file_row_number
            FROM read_parquet('{data}/clickstream/year=*/**/*.parquet', filename = true,
                              file_row_number = true, hive_partitioning = false)
            UNION ALL BY NAME
            SELECT event_id, event_ts::TIMESTAMP AS event_ts, event_type, session_id, customer_id,
                   product_id,
                   CAST(CAST(price_pesewas AS DECIMAL(14,0)) / {pesewas} AS DECIMAL(12,2))
                       AS price_ghs,
                   order_id, device, city, referrer, app_version, filename, file_row_number
            FROM read_parquet('{data}/clickstream/ingest_date=*/*.parquet', filename = true,
                              file_row_number = true, hive_partitioning = false);
        CREATE TABLE repeated_events AS
            SELECT event_id FROM raw_events GROUP BY event_id HAVING count(*) > 1;
        CREATE TABLE events_left_out AS
            SELECT filename, file_row_number FROM raw_events SEMI JOIN repeated_events
                USING (event_id)
            QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY filename, file_row_number)
                    > 1""",
    "write events": """
        COPY (
            SELECT event_id, event_ts,
                   CASE event_type WHEN 'page_view' THEN 'view' WHEN 'cart_add' THEN 'add_to_cart'
                                   ELSE event_type END AS event_type,
                   session_id, nullif(customer_id, 0) AS customer_id, e.product_id, p.category,
                   price_ghs, order_id, device, city, referrer, app_version,
                   event_ts::DATE AS day
            FROM raw_events AS e
            ANTI JOIN events_left_out AS x
                ON e.filename = x.filename AND e.file_row_number = x.file_row_number
            LEFT JOIN products AS p ON e.product_id = p.product_id
            WHERE event_ts >= DATE '{month}' AND event_ts < DATE '{month}' + INTERVAL 1 MONTH
            ORDER BY event_ts
        ) TO '{out}/events' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (day), APPEND)""",
    "write order lines": """
        CREATE TABLE corrections AS
            SELECT order_id, line_no, max_by(correct_discount_ghs, raised_on) AS correct,
                   max_by(reason, raised_on) AS correction_reason
            FROM raw_corrections GROUP BY ALL;
        COPY (
            WITH raw_lines AS (
                SELECT order_id, line_no, order_ts::TIMESTAMP AS order_ts,
                       CAST(ltrim(customer_id::VARCHAR, 'C') AS BIGINT) AS customer_id, product_id,
                       quantity, unit_price_ghs, discount_ghs, promo_code, channel, city, status,
                       exported_at, filename
                FROM read_parquet('{data}/orders/**/*.parquet', filename = true,
                                  hive_partitioning = false, union_by_name = true)
                QUALIFY row_number() OVER (PARTITION BY order_id, line_no
                                           ORDER BY exported_at DESC) = 1),
            lines AS (
                SELECT *, CASE WHEN channel = 'app' AND exported_at::DATE BETWEEN
                                    '{first_late}' AND '{last_late}'
                               THEN order_ts - INTERVAL 1 HOUR ELSE order_ts END AS ordered_at,
                       coalesce(promo_code = '{gift}', false) AS is_gift
                FROM raw_lines)
            SELECT l.order_id, l.line_no, ordered_at, customer_id, l.product_id, p.category,
                   quantity, unit_price_ghs,
                   coalesce(c.correct, discount_ghs)::DECIMAL(12,2) AS discount_ghs,
                   CAST(quantity * unit_price_ghs - coalesce(c.correct, discount_ghs)
                        AS DECIMAL(12,2)) AS net_amount_ghs,
                   CASE WHEN NOT is_gift THEN promo_code END AS promo_code, is_gift, channel, city,
                   status, exported_at, c.correction_reason, strftime(ordered_at, '%Y-%m') AS month
            FROM lines AS l LEFT JOIN products AS p ON l.product_id = p.product_id
            LEFT JOIN corrections AS c ON l.order_id = c.order_id AND l.line_no = c.line_no
            WHERE {lines_in_period}
            ORDER BY ordered_at
        ) TO '{out}/order_lines' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (month))""",
    "measure the promotions": """
        COPY (
            WITH large AS (
                SELECT DISTINCT customer_id FROM read_parquet('{out}/order_lines/*/*.parquet')
                WHERE quantity >= {large}),
            actions AS (
                SELECT w.promo_code, w.scope,
                       count(*) FILTER (event_type = 'view' AND is_promotion) AS views,
                       count(*) FILTER (event_type = 'view' AND NOT is_promotion) AS other_views
                FROM read_parquet('{out}/events/*/*.parquet') AS e
                JOIN windows AS w ON e.day = w.day AND event_ts >= starts_at AND event_ts < ends_at
                    AND (w.category IS NULL OR w.category = e.category)
                WHERE price_ghs > 0
                    AND NOT EXISTS (FROM large WHERE large.customer_id = e.customer_id)
                GROUP BY ALL),
            sales AS (
                SELECT w.promo_code, w.scope,
                       count(DISTINCT order_id) FILTER (is_promotion) AS orders,
                       sum(net_amount_ghs) FILTER (is_promotion) AS revenue,
                       sum(net_amount_ghs) FILTER (NOT is_promotion) AS other_revenue
                FROM read_parquet('{out}/order_lines/*/*.parquet') AS l
                JOIN windows AS w ON l.ordered_at::DATE = w.day AND ordered_at >= starts_at
                    AND ordered_at < ends_at AND (w.category IS NULL OR w.category = l.category)
                WHERE status <> 'cancelled' AND NOT is_gift
                  AND NOT EXISTS (FROM large WHERE large.customer_id = l.customer_id)
                GROUP BY ALL)
            SELECT * FROM actions FULL JOIN sales USING (promo_code, scope)
        ) TO '{out}/promo_performance.parquet' (FORMAT parquet)""",
}


def run_steps(connection, values, months):
    start = time.monotonic()
    for name, sql in STEPS.items():
        step_start = time.monotonic()
        if name == "measure the promotions":
            promotions = connection.sql(
                f"SELECT {', '.join(Promotion._fields)} FROM promotions").fetchall()
            connection.execute(f"CREATE TABLE windows ({WINDOW_COLUMNS.replace('STRING', 'TEXT')})")
            places = ", ".join("?" * len(Window._fields))
            connection.executemany(f"INSERT INTO windows VALUES ({places})",
                                   time_windows([Promotion(*row) for row in promotions]))
        # One month at a time: sorting two years at once did not fit in memory.
        for month in months if "{month}" in sql else [None]:
            connection.execute(sql.format(**values, month=month)).fetchall()
        print(f"{name:<36}{time.monotonic() - step_start:>8.1f} s", flush=True)
    print(f"{'all steps':<36}{time.monotonic() - start:>8.1f} s")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory", default="5GB", help="DuckDB's own limit, for example 5GB")
    arguments = parser.parse_args()

    out = Path(arguments.out)
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    # The larger-than-memory steps use this file and folder on the same disk as the results.
    connection = duckdb.connect(str(out / "work.duckdb"))
    connection.execute(f"SET TimeZone = 'UTC'; SET threads = {arguments.threads}; "
                       f"SET memory_limit = '{arguments.memory}'; "
                       "SET preserve_insertion_order = false; "
                       f"SET temp_directory = '{out / 'spill'}'")
    print(f"DuckDB {duckdb.__version__}, {arguments.threads} threads, {arguments.memory} memory")
    values = {
        "data": arguments.data, "out": out, "pesewas": PESEWAS_PER_CEDI, "gift": GIFT_CODE,
        "first_late": FIRST_LATE_EXPORT, "last_late": LAST_LATE_EXPORT, "large": LARGE_QUANTITY,
        "lines_in_period": IN_PERIOD.format(column="ordered_at")}

    months = [f"{month:%Y-%m-%d}" for (month,) in connection.execute(
        "SELECT unnest(range(?::DATE, ?::DATE, INTERVAL 1 MONTH))",
        [PERIOD_START, PERIOD_END]).fetchall()]

    try:
        run_steps(connection, values, months)
    except duckdb.OutOfMemoryException as error:  # a result of this experiment, not a failure
        print(f"OUT OF MEMORY. {str(error).splitlines()[0]}")
    finally:
        connection.close()
        (out / "work.duckdb").unlink()
        shutil.rmtree(out / "spill", ignore_errors=True)


if __name__ == "__main__":
    main()
