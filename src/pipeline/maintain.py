"""Tidy the clean tables: join small files, remove old versions, and delete lost files.

Started by `python run.py maintain`. The rows that readers see do not change. Run it after a
few runs of the pipeline, because every run leaves the files of the version before it.

`python run.py clean-up` starts it with --after-failure. It then only removes what a killed run
left behind, and it does not wait a day.
"""

import argparse
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import NamedTuple

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.config import NAMESPACES, PipelineError
from pipeline.contracts import TABLES
from pipeline.load import (BRANCH, before_corrections_after, require_tables,
                           tagged_before_corrections)
from pipeline.run_log import COMPLETE, NEW_VERSION, STARTED, RunLog, only_one_run

WAREHOUSE = Path("/home/jovyan/lake/warehouse")
KEEP_RUNS = 2  # `rollback` can return to the latest run, and to the one before it
# A killed run leaves files that belong to no version. Iceberg's own command only deletes such
# files when they are more than a day old, so that it never touches a file that is being written.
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
    """Return when the oldest version was made that a rollback to the last runs needs."""
    runs = spark.sql(f"""
        SELECT new.run_id, new.snapshot_id FROM {namespace}.run_log AS new
        LEFT SEMI JOIN {namespace}.run_log AS ended
            ON new.run_id = ended.run_id AND ended.rule = '{COMPLETE}'
        WHERE new.rule = '{NEW_VERSION}{name}'
        ORDER BY new.logged_at DESC LIMIT {KEEP_RUNS}""").collect()
    versions = {run.snapshot_id for run in runs}
    if name == "order_lines":
        # The tag protects the version it shows now, but not the one it showed a run earlier.
        versions |= ({before_corrections_after(spark, namespace, run.run_id) for run in runs}
                     - {tagged_before_corrections(spark, namespace)})
    made = (spark.table(f"{namespace}.{name}.snapshots").where(F.col("snapshot_id").isin(versions))
            .agg({"committed_at": "min"}).first()[0])
    return made or now  # nobody returns the run log itself to an older version


def join_small_files(spark, table):
    """Join the files of a table, unless it holds files in two layouts.

    Iceberg would then also rewrite every file in the older layout. After an upgrade, that is
    21 months of events (ADR-006).
    """
    if spark.sql(f"SELECT DISTINCT spec_id FROM lake.{table}.files").count() > 1:
        return "two layouts, so no files were joined"
    joined = spark.sql(f"CALL lake.system.rewrite_data_files(table => '{table}')").first()
    return (f"joined {joined.rewritten_data_files_count} files into "
            f"{joined.added_data_files_count}")


def tidy(spark, namespace, name):
    """Run Iceberg's three clean-up jobs on one table. Return what each of them did."""
    table = f"{namespace.removeprefix('lake.')}.{name}"
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    joined = join_small_files(spark, table)
    spark.sql(f"CALL lake.system.expire_snapshots(table => '{table}', "
              f"older_than => TIMESTAMP'{oldest_version_to_keep(spark, namespace, name, now)}')"
              ).collect()
    lost = spark.sql(f"CALL lake.system.remove_orphan_files(table => '{table}', "
                     f"older_than => TIMESTAMP'{now - LOST_FILE_AGE}')").count()
    return f"{joined}, deleted {lost} lost files"


def remove_unseen_versions(spark, namespace, name):
    """Remove the hidden branch of a dead run, and the versions that readers never saw."""
    table = f"{namespace}.{name}"
    spark.sql(f"ALTER TABLE {table} DROP BRANCH IF EXISTS {BRANCH}")
    parents = {row.snapshot_id: row.parent_id for row in
               spark.sql(f"SELECT snapshot_id, parent_id FROM {table}.snapshots").collect()}
    wanted = [row.snapshot_id for row in spark.sql(
        f"SELECT snapshot_id FROM {table}.history "
        f"UNION SELECT snapshot_id FROM {table}.refs").collect()]
    seen = set()
    for version in wanted:  # a seen version, and every version it was built on
        while version in parents and version not in seen:
            seen.add(version)
            version = parents[version]
    unseen = [str(version) for version in parents.keys() - seen]
    if unseen:  # the early date keeps all other versions
        spark.sql(f"CALL lake.system.expire_snapshots(table => '{table.removeprefix('lake.')}', "
                  f"older_than => TIMESTAMP'1970-01-01', "
                  f"snapshot_ids => array({', '.join(unseen)}))").collect()
    return len(unseen)


def delete_lost_files(spark, table):
    """Delete every file that belongs to no version, whatever its age.

    Iceberg refuses this within a day, because another program could still be writing. Here the
    lock proves that no run is active, and nothing else writes to these tables. A second
    pipeline that writes to them would need the same lock.
    """
    iceberg = spark._jvm.org.apache.iceberg.spark  # the SQL command has no switch for this
    stored = iceberg.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    now = int(datetime.now(timezone.utc).timestamp() * 1000)
    result = (iceberg.actions.SparkActions.get(spark._jsparkSession)
              .deleteOrphanFiles(stored).olderThan(now).execute())
    return sum(1 for _ in result.orphanFileLocations())


def clean_up_after_failure(spark, namespace, name):
    versions = remove_unseen_versions(spark, namespace, name)
    files = delete_lost_files(spark, f"{namespace}.{name}")
    return f"removed {versions} versions nobody saw, deleted {files} lost files"


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=NAMESPACES, required=True)
    parser.add_argument("--after-failure", action="store_true")
    arguments = parser.parse_args()
    dataset = arguments.dataset
    what, job = (("clean up after a failed run", clean_up_after_failure)
                 if arguments.after_failure else ("maintenance", tidy))
    namespace = NAMESPACES[dataset]
    try:
        with only_one_run():
            spark = (SparkSession.builder.appName(f"maintain {dataset}")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            require_tables(spark, namespace)
            log = RunLog(spark, namespace)
            log.add("run", STARTED, message=what)
            log.end_stage()
            try:
                for name in TABLES:
                    before = measure(spark, namespace, name)
                    done = job(spark, namespace, name)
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
