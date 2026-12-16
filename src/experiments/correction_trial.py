"""Try the planned way of applying Finance's corrections on a table of three rows.

Run through `python run.py correction-trial`. It checks every step with made-up rows in a
temporary table, which is removed at the end. Any surprise stops the script with an error.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

NAMESPACE = "trial_corrections"
TABLE = f"lake.{NAMESPACE}.order_lines"
BRANCH = f"{TABLE}.branch_work"  # how Iceberg names the branch `work` in a query
TAG = "before_corrections"
MARCH = "ordered_on >= DATE'2026-03-01' AND ordered_on < DATE'2026-04-01'"
COLUMNS = "line INT, ordered_on DATE, discount INT, net INT"

# Line: (day, discount, net amount). Line 2 is the one Finance corrects.
RAW_LINES = [(1, "2026-02-01", 0, 100), (2, "2026-03-01", 0, 100), (3, "2026-03-02", 0, 100)]
BEFORE = {1: (0, 100), 2: (0, 100), 3: (0, 100)}
AFTER = {1: (0, 100), 2: (25, 75), 3: (0, 100)}
CORRECTION = (2, 25)  # line 2 should have a discount of 25
UNKNOWN_LINE = (99, 10)
# The same line, corrected on two dates: (line, raised on, correct discount)
RAISED_TWICE = [(2, "2026-09-18", 25), (2, "2026-08-18", 20)]


def raw_lines(spark):
    rows = spark.createDataFrame(RAW_LINES, "line INT, day STRING, discount INT, net INT")
    return rows.selectExpr("line", "to_date(day) AS ordered_on", "discount", "net")


def read_lines(spark, table, version=""):
    rows = spark.sql(f"SELECT line, discount, net FROM {table} {version}").collect()
    return {row.line: (row.discount, row.net) for row in rows}


def files_outside_march(spark):
    return {row[0] for row in spark.sql(f"SELECT _file FROM {TABLE} WHERE NOT ({MARCH})").collect()}


def apply_corrections(spark, table, corrections):
    """Set the correct discount. A line that already has it is not touched again."""
    spark.createDataFrame(corrections, "line INT, correct_discount INT") \
        .createOrReplaceTempView("corrections")
    spark.sql(f"""
        MERGE INTO {table} AS lines USING corrections
        ON lines.line = corrections.line
        WHEN MATCHED AND lines.discount <> corrections.correct_discount THEN UPDATE SET
            discount = corrections.correct_discount,
            net = lines.net + lines.discount - corrections.correct_discount""")


def latest_per_line(spark, raised):
    """Keep the correction with the latest date for each line."""
    rows = (spark.createDataFrame(raised, "line INT, raised_on STRING, correct_discount INT")
            .groupBy("line").agg(F.max_by("correct_discount", "raised_on").alias("correct")))
    return [(row.line, row.correct) for row in rows.collect()]


def start_branch(spark):
    """Begin with a fresh copy, even if a failed run left its own branch behind."""
    spark.sql(f"ALTER TABLE {TABLE} DROP BRANCH IF EXISTS work")
    spark.sql(f"ALTER TABLE {TABLE} CREATE BRANCH work")


def publish(spark):
    """Show the branch's version to all readers in one step."""
    spark.sql(f"CALL lake.system.fast_forward('{NAMESPACE}.order_lines', 'main', 'work')")
    spark.sql(f"ALTER TABLE {TABLE} DROP BRANCH work")


def remove_old_versions(spark):
    spark.sql(f"CALL lake.system.expire_snapshots(table => '{NAMESPACE}.order_lines', "
              "older_than => TIMESTAMP'2100-01-01', retain_last => 1)")


def expect_error(action, text):
    try:
        action()
    except Exception as error:  # Spark raises several types, so the message is checked
        assert text in str(error), f"another error than expected: {error}"
        return
    raise AssertionError(f"expected an error with: {text}")


def report(step, result):
    print(f"{step:<58}{result}")


def try_corrections(spark):
    spark.sql(f"CREATE TABLE {TABLE} ({COLUMNS}) USING iceberg PARTITIONED BY (months(ordered_on))")

    start_branch(spark)
    raw_lines(spark).limit(1).writeTo(BRANCH).append()
    assert len(read_lines(spark, BRANCH)) == 1
    start_branch(spark)
    assert read_lines(spark, BRANCH) == {}
    report("1. start again after a load that stopped halfway", "the unfinished rows are gone")

    raw_lines(spark).writeTo(BRANCH).append()
    loaded = spark.table(f"{TABLE}.refs").where("name = 'work'").first().snapshot_id
    assert read_lines(spark, TABLE) == {}
    report("2. load on a branch", "readers see nothing yet")

    expect_error(lambda: apply_corrections(spark, BRANCH, [CORRECTION, CORRECTION]),
                 "MERGE_CARDINALITY_VIOLATION")
    assert read_lines(spark, BRANCH) == BEFORE
    report("3. apply a correction that is listed twice", "stops with an error, nothing changed")

    apply_corrections(spark, BRANCH, [CORRECTION, UNKNOWN_LINE])
    assert read_lines(spark, BRANCH) == AFTER
    report("4. apply it once, with one for an unknown line", "only the known line changed")

    apply_corrections(spark, BRANCH, latest_per_line(spark, RAISED_TWICE))
    assert read_lines(spark, BRANCH) == AFTER
    report("5. apply it again, with an older one for the line",
           "nothing changed, the latest counts")

    spark.sql(f"ALTER TABLE {TABLE} CREATE OR REPLACE TAG {TAG} AS OF VERSION {loaded}")
    publish(spark)
    assert read_lines(spark, TABLE) == AFTER
    assert read_lines(spark, TABLE, f"VERSION AS OF '{TAG}'") == BEFORE
    report("6. publish", "readers see the new figures, the tag the old ones")

    february = files_outside_march(spark)
    start_branch(spark)
    raw_lines(spark).where(MARCH).writeTo(BRANCH).overwrite(F.expr(MARCH))
    assert read_lines(spark, BRANCH) == BEFORE
    assert read_lines(spark, TABLE) == AFTER
    report("7. load March again on a branch", "readers still see the corrected figures")
    apply_corrections(spark, BRANCH, [CORRECTION])
    publish(spark)
    assert read_lines(spark, TABLE) == AFTER
    assert files_outside_march(spark) == february
    report("8. correct and publish March", "same figures, February's file untouched")

    remove_old_versions(spark)
    assert read_lines(spark, TABLE, f"VERSION AS OF '{TAG}'") == BEFORE
    report("9. remove old versions", "the tag still shows the old figures")
    spark.sql(f"ALTER TABLE {TABLE} DROP TAG {TAG}")
    remove_old_versions(spark)
    # Asked by its number, because the name would be unknown even if the version still existed.
    expect_error(lambda: read_lines(spark, TABLE, f"VERSION AS OF {loaded}"), "Cannot find")
    report("10. remove the tag, then old versions", "the old figures are gone")

    expect_error(lambda: spark.sql(f"CREATE VIEW lake.{NAMESPACE}.corrected AS SELECT 1 AS one"),
                 "not supported by catalog")
    report("11. create a view in the catalog", "not supported")


def main():
    spark = (SparkSession.builder.appName("correction_trial")
             .config("spark.eventLog.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("OFF")  # step 3 fails on purpose
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{NAMESPACE}")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")  # left over if a run was killed
        try_corrections(spark)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
        spark.sql(f"DROP NAMESPACE IF EXISTS lake.{NAMESPACE}")
    print("All steps behaved as expected. The temporary table is removed.")


if __name__ == "__main__":
    main()
