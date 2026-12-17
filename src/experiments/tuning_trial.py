"""Change one setting at a time in the most expensive step, and measure what happens.

Run through `python run.py tuning-trial`. The step cleans all events of the full history and
writes them to a temporary table, with the pipeline's own code. Each variant differs from
"as built" in a single setting. Some run twice, because a difference smaller than the one
between two equal runs means nothing. Every variant gets a Spark of its own: in one shared
Spark, the memory that earlier variants left behind ended the trial after the fifth.
"""

import argparse
import statistics
import subprocess
import sys
import time
from typing import NamedTuple

from pyspark.sql import SparkSession

from experiments.layout_trial import bytes_read_by_java, data_files, seconds_to_run
from experiments.stage_metrics import read_json
from pipeline import extract, load, transform
from pipeline.config import RAW_FOLDER, Scope
from pipeline.contracts import CLICKSTREAM, TABLES

NAMESPACE = "lake.tuning_trial"
TABLE = f"{NAMESPACE}.events"
FINISHED_TABLE = "lake.kk.events"
MIB = 1024**2
REPEATS = 5  # timed runs per query, after one untimed run to warm up
SMALL_TASK = str(64 * MIB)


class Variant(NamedTuple):
    name: str
    settings: dict = {}
    partitioned_by: str = "days(event_ts)"  # as built then. ADR-006 later added the category
    properties: dict = {}


VARIANTS = {variant.name: variant for variant in [
    Variant("as built"),
    Variant("write tasks of 64 MiB", {"spark.sql.iceberg.advisory-partition-size": SMALL_TASK}),
    Variant("no adaptive execution", {"spark.sql.adaptive.enabled": "false"}),
    Variant("files by month", partitioned_by="months(event_ts)"),
    Variant("by month, 8 MiB blocks", partitioned_by="months(event_ts)",
            properties={"write.parquet.row-group-size-bytes": str(8 * MIB)}),
    Variant("snappy files", properties={"write.parquet.compression-codec": "snappy"}),
]}
# The first round ran all but the last one, in this order: evidence/tuning_trial_round_1.txt.
ROUND = ["write tasks of 64 MiB", "as built", "snappy files", "as built", "write tasks of 64 MiB"]
# A flash sale is two hours. Module 5B and Adwoa also ask for a month, and for everything.
QUERIES = {
    "two hours": "event_ts >= '2025-11-12 18:00:00' AND event_ts < '2025-11-12 20:00:00'",
    "one month": "event_ts >= '2025-11-01' AND event_ts < '2025-12-01'",
    "two years": "true",
}


def read_raw_events(spark):
    """Return the raw events of both platforms, and the products."""
    folder = RAW_FOLDER / "history"
    files = extract.find_files(folder, CLICKSTREAM)
    old, new = [extract.read_version(spark, files, CLICKSTREAM, version)
                for version in CLICKSTREAM.versions]
    products = extract.read_products(spark, folder).cache()
    raw = old.unionByName(new, allowMissingColumns=True)
    return raw, products


def create_table(spark, variant):
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"CREATE TABLE {TABLE} ({TABLES['events'].columns}) USING iceberg "
              f"PARTITIONED BY ({variant.partitioned_by})")
    properties = {"write.parquet.compression-codec": "zstd", **variant.properties}
    for name, value in properties.items():
        spark.sql(f"ALTER TABLE {TABLE} SET TBLPROPERTIES ('{name}' = '{value}')")
    spark.sql(f"ALTER TABLE {TABLE} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY event_ts")


def finished_stages(spark):
    context = spark.sparkContext
    base = f"{context.uiWebUrl}/api/v1/applications/{context.applicationId}/stages"
    return {stage["stageId"]: (stage, f"{base}/{stage['stageId']}/{stage['attemptId']}")
            for stage in read_json(f"{base}?status=complete")}


def last_heavy_stage(spark, known):
    """Return the figures of the stage that read the most from other tasks: the write."""
    stage, url = max((value for key, value in finished_stages(spark).items() if key not in known),
                     key=lambda value: value[0]["shuffleReadBytes"])
    median, longest = (milliseconds / 1000 for milliseconds in
                       read_json(f"{url}/taskSummary?quantiles=0.5,1.0")["duration"])
    return (stage["numCompleteTasks"], stage["shuffleReadBytes"] / MIB,
            stage["diskBytesSpilled"] / MIB, median, longest)


def measure_query(spark, condition):
    """Time one query, after checking that it gives the same answer as the finished table."""
    query = (f"SELECT category, event_type, count(*), sum(price_ghs) FROM {TABLE} "
             f"WHERE {condition} GROUP BY ALL")
    answer, expected = (sorted(map(tuple, spark.sql(text).collect()), key=str)
                        for text in (query, query.replace(TABLE, FINISHED_TABLE)))
    assert answer == expected, f"{condition}: the answer differs from {FINISHED_TABLE}"
    times = []
    for _ in range(REPEATS):
        read_before = bytes_read_by_java(spark)
        times.append(seconds_to_run(spark.sql(query).collect))
        mib_read = (bytes_read_by_java(spark) - read_before) / MIB
    return statistics.median(times), mib_read


def try_variant(spark, variant):
    raw, products = read_raw_events(spark)
    for name, value in variant.settings.items():
        spark.conf.set(name, value)
    create_table(spark, variant)
    known = finished_stages(spark)
    start = time.monotonic()
    # The rows left out are found beforehand, so only the cleaning and the write are timed.
    kept = transform.clean_events(raw, products, Scope.full()).kept
    found = time.monotonic()
    load.replace_rows(kept, TABLE, "true")
    write_seconds = time.monotonic() - found
    tasks, shuffled, spilled, median, longest = last_heavy_stage(spark, known)
    sizes = [size / MIB for size in data_files(spark, TABLE).values()]
    results = []
    for condition in QUERIES.values():
        results += measure_query(spark, condition)
    print(f"{variant.name:<24}{found - start:>7.0f}{write_seconds:>7.0f}{tasks:>6}"
          f"{shuffled:>9,.0f}{spilled:>8,.0f}{median:>8.1f}{longest:>8.1f}"
          f"{len(sizes):>7,}{statistics.median(sizes):>8.1f}{sum(sizes):>8,.0f}"
          + "".join(f"{seconds:>8.2f}{mib:>8.1f}"
                    for seconds, mib in zip(results[::2], results[1::2])), flush=True)


def run_one(name):
    """Run one variant in this Spark."""
    spark = (SparkSession.builder.appName(f"tuning_trial: {name}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    try:
        try_variant(spark, VARIANTS[name])
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
        spark.sql(f"DROP NAMESPACE IF EXISTS {NAMESPACE}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--only", choices=VARIANTS)
    arguments = parser.parse_args()
    if arguments.only:
        run_one(arguments.only)
        return
    print("Times in seconds, sizes in MiB. 'find' is the search for repeats, 'write' the rest.")
    print("'tasks' to 'longest' describe the writing tasks. Queries: median of "
          f"{REPEATS} runs, and the data read.\n")
    print(f"{'':<24}{'find':>7}{'write':>7}{'tasks':>6}{'shuffle':>9}{'spill':>8}{'median':>8}"
          f"{'longest':>8}{'files':>7}{'middle':>8}{'total':>8}"
          + "".join(f"{name:>16}" for name in QUERIES), flush=True)
    for name in ROUND:
        part = subprocess.run(["spark-submit", sys.argv[0], "--only", name],
                              capture_output=True, encoding="utf-8")
        if part.returncode != 0:
            sys.exit(f"'{name}' failed:\n{part.stderr}")
        print(part.stdout, end="", flush=True)
    print("\nAll variants gave the same answers as the finished table.")


if __name__ == "__main__":
    main()
