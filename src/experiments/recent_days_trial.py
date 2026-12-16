"""Compare file layouts for questions about the last 90 days, by day and by category.

Run through `python run.py recent-days-trial`. It copies the last 90 days of the clean tables
into temporary Iceberg tables, one layout at a time, and removes them at the end. The layouts are
tried twice, the second time in the opposite order, because whatever runs first is often slower.
"""

import statistics

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from experiments.layout_trial import MIB, REPEATS, data_files, measure_query, seconds_to_run

NAMESPACE = "lake.recent_days_trial"
FIRST_DAY, DAY_AFTER_LAST = "2026-07-03", "2026-10-01"  # 90 days
TIME_COLUMNS = {"events": "event_ts", "order_lines": "ordered_at"}

# Table: {layout name: (partitioned by, sorted inside a file by)}. The first ones were in use
# before the trial. ADR-006 chose the split by day and category for events.
LAYOUTS = {
    "events": {
        "day": ("days(event_ts)", "event_ts"),
        "day, sorted by category": ("days(event_ts)", "category, event_ts"),
        "day and category": ("days(event_ts), category", "event_ts"),
    },
    "order_lines": {
        "month": ("months(ordered_at)", "ordered_at"),
        "month, sorted by category": ("months(ordered_at)", "category, ordered_at"),
        "day": ("days(ordered_at)", "ordered_at"),
        "day, sorted by category": ("days(ordered_at)", "category, ordered_at"),
        "day and category": ("days(ordered_at), category", "ordered_at"),
    },
}
MEASURES = {
    "events": "count_if(event_type = 'view'), count_if(event_type = 'purchase')",
    "order_lines": "count(DISTINCT order_id), sum(net_amount_ghs)",
}
# The first two are Adwoa's new questions. The third is what the promotion results need.
QUESTIONS = {
    "every category": "true",
    "one category": "category = 'Groceries'",
    "two hours": "{time} >= '2026-07-15 18:00:00' AND {time} < '2026-07-15 20:00:00'",
}


def try_layout(spark, source, name, rows, expected_answers):
    table, time = f"{NAMESPACE}.{source}", TIME_COLUMNS[source]
    partitioned_by, sorted_by = LAYOUTS[source][name]
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"CREATE TABLE {table} USING iceberg PARTITIONED BY ({partitioned_by}) "
              "TBLPROPERTIES ('write.parquet.compression-codec' = 'zstd') "
              f"AS SELECT * FROM lake.kk.{source} WHERE false")
    spark.sql(f"ALTER TABLE {table} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY {sorted_by}")
    write_seconds = seconds_to_run(rows.writeTo(table).append)
    sizes = [size / MIB for size in data_files(spark, table).values()]
    cells = (f"{name:<27}{write_seconds:>8.1f}{len(sizes):>7,}{statistics.median(sizes):>9.2f}"
             f"{sum(sizes):>8.1f}")
    for question, condition in QUESTIONS.items():
        answer, seconds, mib_read = measure_query(spark, f"""
            SELECT to_date({time}), category, {MEASURES[source]} FROM {table}
            WHERE {time} >= '{FIRST_DAY}' AND {time} < '{DAY_AFTER_LAST}'
              AND {condition.format(time=time)} GROUP BY 1, 2""")
        expected = expected_answers.setdefault((source, question), answer)
        assert answer and answer == expected, f"{source}, {name}: another answer for {question}"
        cells += f"{seconds:>9.2f}{mib_read:>8.1f}"
    print(cells, flush=True)


def main():
    spark = (SparkSession.builder.appName("recent_days_trial")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    print(f"The last 90 days, from {FIRST_DAY} until {DAY_AFTER_LAST} (not included). Seconds, and "
          f"sizes in MiB.\nEach question shows the middle of {REPEATS} warm runs, and the MiB "
          "that the last one read.")
    answers = {}
    try:
        for source, layouts in LAYOUTS.items():
            time = TIME_COLUMNS[source]
            rows = spark.table(f"lake.kk.{source}").where(
                (F.col(time) >= FIRST_DAY) & (F.col(time) < DAY_AFTER_LAST))
            print(f"\n{source}, {rows.count():,} rows")
            print(f"{'layout':<27}{'write s':>8}{'files':>7}{'middle':>9}{'total':>8}"
                  + "".join(f"{question:>17}" for question in QUESTIONS))
            for names in (list(layouts), list(reversed(layouts))):
                for name in names:
                    try_layout(spark, source, name, rows, answers)
    finally:
        for source in LAYOUTS:
            spark.sql(f"DROP TABLE IF EXISTS {NAMESPACE}.{source} PURGE")
        spark.sql(f"DROP NAMESPACE IF EXISTS {NAMESPACE}")
    print("\nAll layouts gave the same answers. The temporary tables are removed.")


if __name__ == "__main__":
    main()
