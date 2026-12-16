"""Bring existing tables up to the current layout, without building the history again.

Run through `python run.py upgrade DATASET`, once, after this code is updated. Running it again
changes nothing. ADR-006 explains the two changes:

1. every corrected order line says why it was corrected (column `correction_reason`);
2. events are split by day and category. This counts for new files, and for the last 90 days.
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline import corrections, load
from pipeline.config import NAMESPACES, PERIOD_END, PipelineError
from pipeline.contracts import TABLES
from pipeline.run_log import (COMPLETE, NEW_VERSION, PUBLISHING, STARTED, RunLog,
                              only_one_run)

RECENT = f"event_ts >= DATE'{PERIOD_END}' - INTERVAL 90 DAYS"  # most questions look at these
ACROSS = f"event_ts >= DATE'{PERIOD_END}' - INTERVAL 120 DAYS"  # 30 older days and the recent 90


def files_with(spark, table, condition):
    """Return the data files that hold rows which meet the condition."""
    return {row.path for row in spark.sql(
        f"SELECT DISTINCT _file AS path FROM {table} WHERE {condition}").collect()}


def content(spark, table, condition):
    """Return the number of rows and a checksum that does not depend on their order."""
    rows = spark.table(table).where(condition)
    return tuple(rows.agg(F.count("*"), F.sum(
        F.xxhash64(*rows.columns).cast("decimal(38,0)"))).first())


def views_by_day_and_category(spark, table):
    return spark.sql(f"""SELECT to_date(event_ts) AS day, category, count(*) AS views
        FROM {table} WHERE {ACROSS} AND event_type = 'view' GROUP BY ALL""")


def add_reasons(spark, namespace, log):
    """Fill in the reason of every corrected line, on the branch. Return how many changed."""
    visible, branch = f"{namespace}.order_lines", load.branch_of(namespace, "order_lines")
    known = spark.table(f"{namespace}.corrections").localCheckpoint()
    lines = corrections.lines_named_by(known, spark.table(branch))
    changed = corrections.apply_corrections(spark, known, lines, branch)
    files_before, files_after = (files_with(spark, table, "true") for table in (visible, branch))
    log.add("upgrade", "order_lines: say why a line was corrected", rows_changed=changed,
            message=f"{len(files_before & files_after)} of {len(files_before)} files kept")
    log.check("upgrade", "every correction is applied, with its reason",
              corrections.count_not_applied(known, spark.table(branch)))
    log.check("upgrade", "no other line has a reason",
              corrections.count_wrongly_marked(known, spark.table(branch)))
    return changed


def split_recent_days(spark, namespace, log):
    """Write the last 90 days again, split by category, on the branch. Return the rows written."""
    visible, branch = f"{namespace}.events", load.branch_of(namespace, "events")
    in_old_layout = (f"SELECT DISTINCT _file FROM {branch} WHERE {RECENT} "
                     "AND category IS DISTINCT FROM _partition.category")
    if spark.sql(in_old_layout).isEmpty():
        log.add("upgrade", "events: the last 90 days are split by category already")
        return 0
    load.replace_rows(spark.table(visible).where(RECENT), branch, RECENT)

    before, after = (content(spark, table, RECENT) for table in (visible, branch))
    log.add("upgrade", "events: write the last 90 days again, split by category",
            rows_in=before[0], rows_out=after[0], passed=before == after)
    files_before, files_after = (files_with(spark, table, f"NOT ({RECENT})")
                                 for table in (visible, branch))
    log.add("upgrade", "events: older days keep their files",
            message=f"{len(files_before & files_after)} of {len(files_before)} files kept",
            passed=files_before == files_after)
    log.check("upgrade", "events: every recent file holds one category",
              spark.sql(in_old_layout).count())
    old_answer, answer = (views_by_day_and_category(spark, table) for table in (visible, branch))
    log.check("upgrade", "events: a question across old and new files gives the same answer",
              answer.exceptAll(old_answer).count() + old_answer.exceptAll(answer).count())
    return after[0]


def describe_new_form(spark, namespace):
    """Tell Iceberg about the new column and the new split. No row and no file changes.

    Readers see the column at once, still empty, because a branch cannot have columns of its own.
    """
    order_lines, events = f"{namespace}.order_lines", f"{namespace}.events"
    if "correction_reason" not in spark.table(order_lines).columns:
        spark.sql(f"ALTER TABLE {order_lines} ADD COLUMN correction_reason STRING")
        spark.catalog.refreshTable(order_lines)
    if not load.is_split_by(spark, events, TABLES["events"].partitioned_by):
        spark.sql(f"ALTER TABLE {events} ADD PARTITION FIELD category")
        spark.catalog.refreshTable(events)


def upgrade(spark, namespace):
    """Change the branches, check them, and only then show them to readers."""
    if not spark.catalog.tableExists(f"{namespace}.run_log"):
        raise PipelineError("There are no tables yet. Run `rebuild` first.")
    log = RunLog(spark, namespace)
    last = log.last_published()
    if not last or not last.is_complete and last.scope != "upgrade":
        raise PipelineError("The last run did not finish publishing. Run that one again first.")
    log.add("run", STARTED, message="upgrade")
    log.end_stage()
    try:
        describe_new_form(spark, namespace)
        load.start_branches(spark, namespace)
        changed = add_reasons(spark, namespace, log) + split_recent_days(spark, namespace, log)
        log.end_stage()
        if changed or not last.is_complete:
            log.add("publish", PUBLISHING)
            log.end_stage()
            load.publish_branches(spark, namespace)
            for name in TABLES.keys() - {"run_log"}:
                log.add("publish", f"{NEW_VERSION}{name}",
                        snapshot_id=load.version_of(spark, namespace, name, "main"))
        else:
            load.drop_branches(spark, namespace)
        log.add("run", COMPLETE)
        log.end_stage()
    except BaseException as error:  # also Ctrl+C, so that the log says why it ended
        log.fail(error)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=NAMESPACES, required=True)
    dataset = parser.parse_args().dataset
    try:
        with only_one_run():
            spark = (SparkSession.builder.appName(f"upgrade {dataset}")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            upgrade(spark, NAMESPACES[dataset])
    except PipelineError as problem:
        sys.exit(f"The upgrade stopped. {problem}")


if __name__ == "__main__":
    main()
