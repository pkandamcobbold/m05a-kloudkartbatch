"""Show the latest runs, or return every table to the version an earlier run left.

Run through `python run.py runs DATASET` and `python run.py rollback RUN_ID DATASET`. When to
use them is in runbooks/recovery.md.
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.config import NAMESPACES, PipelineError
from pipeline.run_log import (COMPLETE, NEW_VERSION, PUBLISHING, STARTED, RunLog,
                              only_one_run)

RUNS_SHOWN = 10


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
        elif run.published:
            result = "STOPPED WHILE PUBLISHING: tables may not match"
        else:
            result = f"stopped in {run.last_stage or 'run'}, readers saw no change"
        print(f"{run.run_id:<24}{run.started:<18}{run.minutes:>7}  {run.what or '':<42}{result}")
        if run.problems:
            print(f"{'':<24}{run.problems}")


def versions_left_by(spark, namespace, run_id):
    """Return {table: version} of a complete run, after checking that all still exist."""
    rows = spark.table(f"{namespace}.run_log").where(F.col("run_id") == run_id).collect()
    versions = {row.rule.removeprefix(NEW_VERSION): row.snapshot_id
                for row in rows if row.rule.startswith(NEW_VERSION)}
    if not versions or COMPLETE not in {row.rule for row in rows}:
        raise PipelineError(f"{run_id} is not a complete run that wrote tables. `runs` lists them.")
    gone = [name for name, version in versions.items()
            if spark.table(f"{namespace}.{name}.snapshots")
            .where(F.col("snapshot_id") == version).isEmpty()]
    if gone:
        raise PipelineError(f"The versions of {run_id} were removed by maintenance "
                            f"({', '.join(gone)}). Do a full rebuild instead.")
    return versions


def roll_back(spark, namespace, run_id):
    """Point every table at its older version. No data is read or removed."""
    versions = versions_left_by(spark, namespace, run_id)
    log = RunLog(spark, namespace)
    log.add("run", STARTED, message=f"roll back to {run_id}")
    log.add("publish", PUBLISHING)
    log.end_stage()
    for name, version in versions.items():
        spark.sql("CALL lake.system.set_current_snapshot("
                  f"'{namespace.removeprefix('lake.')}.{name}', {version})")
        log.add("publish", f"{NEW_VERSION}{name}", snapshot_id=version)
    log.add("run", COMPLETE)
    log.end_stage()


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=NAMESPACES, required=True)
    parser.add_argument("--roll-back-to", metavar="RUN_ID")
    arguments = parser.parse_args()
    namespace = NAMESPACES[arguments.dataset]
    spark = (SparkSession.builder.appName(f"recover {arguments.dataset}")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if arguments.roll_back_to:
            with only_one_run():
                roll_back(spark, namespace, arguments.roll_back_to)
        show_runs(spark, namespace)
    except PipelineError as problem:
        sys.exit(f"Nothing was changed. {problem}")


if __name__ == "__main__":
    main()
