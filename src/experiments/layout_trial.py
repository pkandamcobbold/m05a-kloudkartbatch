"""Compare ways to split the events table into files, on three real months.

Run through `python run.py layout-trial`. Each layout gets the same rows in a temporary
Iceberg table, which is removed at the end. The layouts are tried twice, the second time in
the opposite order, because whatever runs first is often slower. The measurements are printed.

The rows are read from the new platform's exports, with only the changes needed to give
them the shape of the `events` table. This is not the pipeline: nothing is checked or cleaned.
"""

import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW = "/home/jovyan/data/history"
NAMESPACE = "lake.layout_trial"
RAW_COLUMNS = ("event_id STRING, session_id STRING, customer_id BIGINT, product_id INT, "
               "event_type STRING, event_ts TIMESTAMP, price_pesewas BIGINT, device STRING, "
               "city STRING, referrer STRING, order_id STRING, app_version STRING")
FIRST_DAY, DAY_AFTER_LAST = "2026-06-01", "2026-09-01"
REPLACED_MONTH = "2026-08"
PESEWAS_PER_CEDI = 100
IN_REPLACED_MONTH = "event_ts >= '2026-08-01' AND event_ts < '2026-09-01'"
# Events arrive up to 4 days late (data_findings.md, F-12), so read that many more folders.
LAST_FOLDER = "2026-09-04"

MIB = 1024**2
SMALL_BLOCK_BYTES = 8 * MIB
# Layout name: (partitioned by, extra table properties). Iceberg's default block is 128 MiB.
LAYOUTS = {
    "month": ("months(event_ts)", {}),
    "month, 8 MiB blocks": ("months(event_ts)",
                            {"write.parquet.row-group-size-bytes": str(SMALL_BLOCK_BYTES)}),
    "day": ("days(event_ts)", {}),
}
REPEATS = 5  # timed runs per query, after one untimed run to warm up

# A flash sale lasts two hours, so this is the question the promotion table asks.
QUERIES = {
    "two hours": """SELECT event_type, count(*), count(DISTINCT session_id) FROM {table}
        WHERE event_ts >= '2026-07-15 18:00:00' AND event_ts < '2026-07-15 20:00:00'
        GROUP BY event_type""",
    "one month by day": """SELECT to_date(event_ts), category, count(*) FROM {table}
        WHERE event_ts >= '2026-07-01' AND event_ts < '2026-08-01' GROUP BY 1, 2""",
    "three months": """SELECT category, event_type, count(*) FROM {table}
        GROUP BY category, event_type""",
}


def read_events(spark):
    folders = [f"file://{folder}" for folder in sorted(Path(RAW).glob("clickstream/ingest_date=*"))
               if FIRST_DAY <= folder.name.split("=")[1] <= LAST_FOLDER]
    products = (spark.read.schema("product_id INT, category STRING")
                .parquet(f"file://{RAW}/reference/products.parquet"))
    return (
        spark.read.schema(RAW_COLUMNS).parquet(*folders)
        .where((F.col("event_ts") >= FIRST_DAY) & (F.col("event_ts") < DAY_AFTER_LAST))
        .withColumn("price_ghs", (F.col("price_pesewas") / PESEWAS_PER_CEDI).cast("decimal(12,2)"))
        .drop("price_pesewas")
        .join(F.broadcast(products), "product_id", "left")
    )


def create_table(spark, table, partitioned_by, properties):
    columns = ", ".join(f"{name} {kind}" for name, kind in read_events(spark).dtypes)
    spark.sql(f"CREATE TABLE {table} ({columns}) USING iceberg PARTITIONED BY ({partitioned_by})")
    for name, value in {"write.parquet.compression-codec": "zstd", **properties}.items():
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{name}' = '{value}')")
    spark.sql(f"ALTER TABLE {table} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY event_ts")


def data_files(spark, table):
    """Return {file path: size in bytes} for the table's current version."""
    rows = spark.sql(f"SELECT file_path, file_size_in_bytes FROM {table}.files").collect()
    return {row.file_path: row.file_size_in_bytes for row in rows}


def seconds_to_run(action):
    start = time.monotonic()
    action()
    return time.monotonic() - start


def bytes_read_by_java(spark):
    """Everything Spark's Java process has read so far, from Linux's own counter."""
    process = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()
    for line in Path(f"/proc/{process}/io").read_text().splitlines():
        if line.startswith("rchar:"):
            return int(line.split()[1])
    raise RuntimeError("Linux reports no rchar counter for the Java process")


def measure_query(spark, query):
    """Return the query's rows, its middle time in seconds and the MiB read by its last run."""
    result = sorted(map(tuple, spark.sql(query).collect()), key=str)
    times = []
    for _ in range(REPEATS):
        read_before = bytes_read_by_java(spark)
        times.append(seconds_to_run(spark.sql(query).collect))
        mib_read = (bytes_read_by_java(spark) - read_before) / MIB
    return result, statistics.median(times), mib_read


def try_layout(spark, name, table, expected_answers):
    create_table(spark, table, *LAYOUTS[name])
    write_seconds = seconds_to_run(read_events(spark).writeTo(table).append)
    files = data_files(spark, table)
    rows = spark.table(table).count()
    sizes = [size / MIB for size in files.values()]
    print(f"\n{name}")
    print(f"  first write          {write_seconds:7.1f} s, {rows:,} rows")
    print(f"  files                {len(files):7,}, {sum(sizes):,.1f} MiB in total, "
          f"middle size {statistics.median(sizes):,.1f} MiB")

    one_month = read_events(spark).where(IN_REPLACED_MONTH)
    replace_seconds = seconds_to_run(
        lambda: one_month.writeTo(table).overwrite(F.expr(IN_REPLACED_MONTH)))
    kept = files.keys() & data_files(spark, table).keys()
    other_months = {row.file_path for row in spark.sql(
        f"SELECT DISTINCT _file AS file_path FROM {table} "
        f"WHERE date_format(event_ts, 'yyyy-MM') <> '{REPLACED_MONTH}'").collect()}
    assert kept == other_months, f"{name}: replacing one month changed the files of another"
    assert spark.table(table).count() == rows, f"{name}: replacing one month changed the row count"
    print(f"  replace one month    {replace_seconds:7.1f} s, "
          f"the other months kept all {len(kept)} files")

    for question, query in QUERIES.items():
        answer, seconds, mib_read = measure_query(spark, query.format(table=table))
        expected = expected_answers.setdefault(question, answer)
        assert answer and answer == expected, f"{name}: another answer for {question}"
        print(f"  query {question:<17}{seconds:5.2f} s, {mib_read:7.1f} MiB read")


def show_why_dates_are_used(spark, table):
    """Replace two days with new rows for only one of them, in the two ways Iceberg offers."""
    print("\n--- two days hold an old row each; the new version has a row for the first day only")
    old = spark.sql("SELECT explode(array(DATE'2026-07-14', DATE'2026-07-15')) AS day, "
                    "'old' AS version")
    new = spark.sql("SELECT DATE'2026-07-14' AS day, 'new' AS version")
    both_days = F.col("day").between("2026-07-14", "2026-07-15")
    for method, replace in {
        "replace the days that have new rows": lambda: new.writeTo(table).overwritePartitions(),
        "replace by date range": lambda: new.writeTo(table).overwrite(both_days),
    }.items():
        old.writeTo(table).using("iceberg").partitionedBy(F.col("day")).createOrReplace()
        replace()
        left = [f"{row.day} {row.version}" for row in spark.table(table).orderBy("day").collect()]
        print(f"  {method:<37}{', '.join(left)}")


def main():
    spark = (SparkSession.builder.appName("layout_trial")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    print(f"Events from {FIRST_DAY} until {DAY_AFTER_LAST} (not included), compressed with zstd, "
          "sorted by time.")
    print(f"Query times are the middle of {REPEATS} warm runs. MiB read is the last run's.")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    table = f"{NAMESPACE}.events"
    answers = {}
    try:
        for order, names in [("first order", list(LAYOUTS)),
                             ("opposite order", list(reversed(LAYOUTS)))]:
            print(f"\n--- {order}")
            for name in names:
                spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
                try_layout(spark, name, table, answers)
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        show_why_dates_are_used(spark, table)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        spark.sql(f"DROP NAMESPACE IF EXISTS {NAMESPACE}")
    print("\nAll layouts gave the same answers. The temporary table is removed.")


if __name__ == "__main__":
    main()
