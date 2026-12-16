"""Tidy the clean tables: join small files, remove old versions, and delete lost files.

Started by `python run.py maintain`. The rows that readers see do not change. Run it after a
few runs of the pipeline, because every run leaves the files of the version before it.
"""

import argparse
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import NamedTuple

from pyspark.sql import SparkSession

from pipeline.config import NAMESPACES, PipelineError
from pipeline.contracts import TABLES
from pipeline.run_log import COMPLETE, NEW_VERSION, STARTED, RunLog, only_one_run

WAREHOUSE = Path("/home/jovyan/lake/warehouse")
KEEP_RUNS = 2  # `rollback` can return to the latest run, and to the one before it
# A killed run leaves files that belong to no version. Iceberg only deletes such files when
# they are more than a day old, so that it never touches a file that is being written.
LOST_FILE_AGE = timedelta(days=1, minutes=1)
MIB = 1024**2


class Size(NamedTuple):
    files: int
    versions: int
    mib_on_disk: float

    def __str__(self):
        return (f"{self.files:,} files, {self.versions} versions, "
                f"{self.mib_on_disk:,.1f} MiB on disk")


def measure(spark, namespace, name):
    table = f"{namespace}.{name}"
    folder = WAREHOUSE / namespace.removeprefix("lake.") / name
    return Size(spark.table(f"{table}.files").count(), spark.table(f"{table}.snapshots").count(),
                sum(file.stat().st_size for file in folder.rglob("*") if file.is_file()) / MIB)


def oldest_version_to_keep(spark, namespace, name, now):
    """Return when the oldest version was made that one of the last complete runs left."""
    versions = spark.sql(f"""
        SELECT new.snapshot_id FROM {namespace}.run_log AS new
        LEFT SEMI JOIN {namespace}.run_log AS ended
            ON new.run_id = ended.run_id AND ended.rule = '{COMPLETE}'
        WHERE new.rule = '{NEW_VERSION}{name}'
        ORDER BY new.logged_at DESC LIMIT {KEEP_RUNS}""")
    made = (spark.table(f"{namespace}.{name}.snapshots").join(versions, "snapshot_id", "left_semi")
            .agg({"committed_at": "min"}).first()[0])
    return made or now  # nobody returns the run log itself to an older version


def tidy(spark, namespace, name):
    """Run Iceberg's three clean-up jobs on one table. Return what each of them did."""
    table = f"{namespace.removeprefix('lake.')}.{name}"
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    joined = spark.sql(f"CALL lake.system.rewrite_data_files(table => '{table}')").first()
    spark.sql(f"CALL lake.system.expire_snapshots(table => '{table}', "
              f"older_than => TIMESTAMP'{oldest_version_to_keep(spark, namespace, name, now)}')"
              ).collect()
    lost = spark.sql(f"CALL lake.system.remove_orphan_files(table => '{table}', "
                     f"older_than => TIMESTAMP'{now - LOST_FILE_AGE}')").count()
    return (f"joined {joined.rewritten_data_files_count} files into "
            f"{joined.added_data_files_count}, deleted {lost} lost files")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=NAMESPACES, required=True)
    dataset = parser.parse_args().dataset
    namespace = NAMESPACES[dataset]
    try:
        with only_one_run():
            spark = (SparkSession.builder.appName(f"maintain {dataset}")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            if not spark.catalog.tableExists(f"{namespace}.run_log"):
                raise PipelineError("There are no tables yet. Run `rebuild` first.")
            log = RunLog(spark, namespace)
            log.add("run", STARTED, message="maintenance")
            log.end_stage()
            try:
                for name in TABLES:
                    before = measure(spark, namespace, name)
                    done = tidy(spark, namespace, name)
                    after = measure(spark, namespace, name)
                    log.add("maintain", name, message=f"before: {before}; after: {after}; {done}")
                log.add("run", COMPLETE)
                log.end_stage()
            except BaseException as error:  # also Ctrl+C, so that the log says why it ended
                log.fail(error)
                raise
    except PipelineError as problem:
        sys.exit(f"Maintenance stopped. {problem}")


if __name__ == "__main__":
    main()
