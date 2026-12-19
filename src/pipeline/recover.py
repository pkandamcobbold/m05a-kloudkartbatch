"""Show the latest runs or table versions, or return every table to an earlier run.

Run through `python run.py runs DATASET`, `python run.py versions DATASET` and
`python run.py rollback RUN_ID DATASET`. When to use them is in runbooks/recovery.md.
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline import load
from pipeline.config import NAMESPACES, PipelineError
from pipeline.contracts import TABLES
from pipeline.run_log import (COMPLETE, NEW_VERSION, PUBLISHING, STARTED, RunLog,
                              only_one_run)

RUNS_SHOWN = 10
VERSIONS_SHOWN = 4


def show_runs(spark, namespace):
    """Print one line for each of the latest runs, with the newest one first."""
    def happened(rule):
        return F.max(F.col("rule") == rule)

    runs = (spark.table(f"{namespace}.run_log").groupBy("run_id").agg(
                F.date_format(F.min("logged_at"), "yyyy-MM-dd HH:mm").alias("started"),
                F.round((F.max("logged_at").cast("double") - F.min("logged_at").cast("double"))
                        / 60).cast("int").alias("minutes"),
                F.max(F.when(F.col("rule") == STARTED, F.col("message"))).alias("what"),
                happened(COMPLETE).alias("complete"), happened(PUBLISHING).alias("published"),
                F.max_by("stage", F.when(F.col("stage") != "run", F.col("logged_at")))
                .alias("last_stage"),
                F.concat_ws("; ", F.collect_set(F.when(~F.col("passed"), F.coalesce(
                    "message", "rule")))).alias("problems"))
            .orderBy(F.desc("started"), F.desc("run_id")).limit(RUNS_SHOWN).collect())
    print(f"{'run':<24}{'started (GMT)':<18}{'minutes':>7}  {'what':<42}result")
    for run in runs:
        if run.complete:
            result = "complete"
        elif run.last_stage == "reconcile":
            result = "PUBLISHED, BUT THE LAST COUNT FAILED: do not rely on the tables"
        elif run.published:
            result = "STOPPED WHILE PUBLISHING: tables may not match"
        elif run.problems:  # it wrote down why: a failed check, or an error such as a bad file
            result = f"stopped in {run.last_stage or 'run'}, readers saw no change"
        else:  # killed: the stage it died in never saved its lines (postmortems/, 2026-12-19)
            result = (f"stopped without a message after {run.last_stage or 'the start'}, "
                      "readers saw no change")
        print(f"{run.run_id:<24}{run.started:<18}{run.minutes:>7}  {run.what or '':<42}{result}")
        if run.problems:
            print(f"{'':<24}{run.problems}")


def show_versions(spark, namespace):
    """Print the newest versions of every table, from Iceberg's own records, not from our log.

    A version that readers saw was once the current one. A run that dies before it publishes
    only leaves versions on a hidden branch.
    """
    print(f"{'made (GMT)':<21}{'version':<21}{'change':<11}{'files added':>12}"
          f"{'removed':>9}{'rows':>13}  seen by readers")
    for name in TABLES:
        print(name)
        table = f"{namespace}.{name}"
        for row in spark.sql(f"""
                WITH shown AS (SELECT snapshot_id, min(made_current_at) AS since
                               FROM {table}.history GROUP BY snapshot_id),
                     named AS (SELECT snapshot_id, collect_set(name) AS names
                               FROM {table}.refs GROUP BY snapshot_id)
                SELECT date_format(committed_at, 'yyyy-MM-dd HH:mm:ss') AS made, snapshot_id,
                       operation, coalesce(summary['added-data-files'], '0') AS added,
                       coalesce(summary['deleted-data-files'], '0') AS removed,
                       CAST(summary['total-records'] AS BIGINT) AS rows,
                       CASE WHEN array_contains(names, 'main') THEN 'yes, now'
                            WHEN since IS NOT NULL
                                THEN 'earlier, from ' || date_format(since, 'yyyy-MM-dd HH:mm:ss')
                            ELSE 'never' END AS seen,
                       array_join(array_remove(names, 'main'), ', ') AS other_names
                FROM {table}.snapshots LEFT JOIN shown USING (snapshot_id)
                     LEFT JOIN named USING (snapshot_id)
                ORDER BY committed_at DESC LIMIT {VERSIONS_SHOWN}""").collect():
            note = f" ({row.other_names})" if row.other_names else ""
            print(f"{row.made:<21}{row.snapshot_id:<21}{row.operation:<11}{row.added:>12}"
                  f"{row.removed:>9}{row['rows']:>13,}  {row.seen}{note}")


def versions_left_by(spark, namespace, run_id):
    """Return {table: version} of a complete run, and the version its tag showed.

    Stops if maintenance has removed one of them.
    """
    rows = spark.table(f"{namespace}.run_log").where(F.col("run_id") == run_id).collect()
    versions = {row.rule.removeprefix(NEW_VERSION): row.snapshot_id
                for row in rows if row.rule.startswith(NEW_VERSION)}
    if not versions or COMPLETE not in {row.rule for row in rows}:
        raise PipelineError(f"{run_id} is not a complete run that wrote tables. `runs` lists them.")
    before_corrections = load.before_corrections_after(spark, namespace, run_id)
    needed = [(name, name, version) for name, version in versions.items()]
    needed.append(("order_lines before the corrections", "order_lines", before_corrections))
    gone = [what for what, name, version in needed
            if spark.table(f"{namespace}.{name}.snapshots")
            .where(F.col("snapshot_id") == version).isEmpty()]
    if gone:
        raise PipelineError(f"The versions of {run_id} were removed by maintenance "
                            f"({', '.join(gone)}). Do a full rebuild instead.")
    return versions, before_corrections


def roll_back(spark, namespace, run_id):
    """Point every table, and the tag before the corrections, at its older version.

    No data is read or removed. If this stops halfway, `runs` shows that tables may not match,
    and the same command run again finishes the job.
    """
    versions, before_corrections = versions_left_by(spark, namespace, run_id)
    log = RunLog(spark, namespace)
    log.add("run", STARTED, message=f"roll back to {run_id}")
    log.add("publish", PUBLISHING)
    log.end_stage()
    try:
        load.tag_before_corrections(spark, namespace, log, before_corrections)
        for name, version in versions.items():
            spark.sql("CALL lake.system.set_current_snapshot("
                      f"'{namespace.removeprefix('lake.')}.{name}', {version})")
            log.add("publish", f"{NEW_VERSION}{name}", snapshot_id=version)
        log.add("run", COMPLETE)
        log.end_stage()
    except BaseException as error:  # also Ctrl+C, so that the log says why it ended
        log.fail(error)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=NAMESPACES, required=True)
    parser.add_argument("--roll-back-to", metavar="RUN_ID")
    parser.add_argument("--versions", action="store_true")
    arguments = parser.parse_args()
    namespace = NAMESPACES[arguments.dataset]
    spark = (SparkSession.builder.appName(f"recover {arguments.dataset}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        load.require_tables(spark, namespace)
        if arguments.roll_back_to:
            with only_one_run():
                roll_back(spark, namespace, arguments.roll_back_to)
        if arguments.versions:
            show_versions(spark, namespace)
        else:
            show_runs(spark, namespace)
    except PipelineError as problem:
        sys.exit(f"Nothing was changed. {problem}")


if __name__ == "__main__":
    main()
