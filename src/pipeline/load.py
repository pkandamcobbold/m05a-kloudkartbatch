"""Stages 3 and 6: write new rows to a hidden branch, and later show them to readers."""

from pyspark.sql import functions as F

from pipeline.config import PipelineError
from pipeline.contracts import TABLES

BRANCH = "work"
BRANCHED = ("events", "order_lines", "quarantine")
BEFORE_CORRECTIONS = "before_corrections"
# The run log's rule for the version that the tag above showed until it was moved.
REPLACED = "replace the version before the corrections"


def create_tables(spark, namespace):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    for name, table in TABLES.items():
        if spark.catalog.tableExists(f"{namespace}.{name}"):
            require_current_form(spark, f"{namespace}.{name}", table)
            continue
        partitioned_by = f"PARTITIONED BY ({table.partitioned_by})" if table.partitioned_by else ""
        spark.sql(f"CREATE TABLE {namespace}.{name} ({table.columns}) USING iceberg "
                  f"{partitioned_by} TBLPROPERTIES ('write.parquet.compression-codec' = 'zstd')")
        if table.sorted_by:
            spark.sql(f"ALTER TABLE {namespace}.{name} "
                      f"WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY {table.sorted_by}")


def require_tables(spark, namespace):
    if not spark.catalog.tableExists(f"{namespace}.run_log"):
        raise PipelineError("There are no tables yet. Run `rebuild` first.")


def columns_of(spark, table):
    """Return {column: type} that the contract asks for."""
    return dict(spark.createDataFrame([], table.columns).dtypes)


def is_split_by(spark, stored, partitioned_by):
    """Tell how new files are split. The table's `partitions` also lists splits of the past."""
    description = spark.sql(f"SHOW CREATE TABLE {stored}").first()[0]
    return f"PARTITIONED BY ({partitioned_by})" in description


def require_current_form(spark, stored, table):
    """Stop before any work if the table was made by an older version of this code."""
    missing = columns_of(spark, table).keys() - set(spark.table(stored).columns)
    if missing:
        raise PipelineError(f"{stored} has no column {', '.join(sorted(missing))} yet. "
                            "Run `upgrade` first.")
    if table.partitioned_by and not is_split_by(spark, stored, table.partitioned_by):
        raise PipelineError(f"{stored} is not split by {table.partitioned_by} yet. "
                            "Run `upgrade` first.")


def start_branches(spark, namespace):
    """Begin with fresh copies, even if a failed run left its own branches behind."""
    drop_branches(spark, namespace)
    for name in BRANCHED:
        spark.sql(f"ALTER TABLE {namespace}.{name} CREATE BRANCH {BRANCH}")


def drop_branches(spark, namespace):
    for name in BRANCHED:
        spark.sql(f"ALTER TABLE {namespace}.{name} DROP BRANCH IF EXISTS {BRANCH}")


def branch_of(namespace, name):
    return f"{namespace}.{name}.branch_{BRANCH}"


def replace_rows(rows, table, condition):
    """Replace the rows that meet the condition, in one step.

    The condition names the months, because Iceberg's "replace the partitions that have new
    rows" would keep the old rows of a day that has no new ones (ADR-002).
    """
    columns = rows.sparkSession.table(table).columns
    rows.select(*columns).writeTo(table).overwrite(F.expr(condition))


def version_of(spark, namespace, name, reference):
    return spark.sql(f"SELECT snapshot_id FROM {namespace}.{name}.refs "
                     f"WHERE name = '{reference}'").first().snapshot_id


def files_outside(spark, table, reference, scope, time_column):
    """Return the files of a version that hold a row of another month.

    Iceberg notes the first and last time in each file, so no data is read.
    """
    first, last = (f"readable_metrics.{time_column}.{bound}_bound" for bound in ("lower", "upper"))
    return {row.file_path for row in spark.sql(
        f"SELECT file_path FROM {table}.files VERSION AS OF '{reference}' "
        f"WHERE NOT ({scope.condition(first)}) OR NOT ({scope.condition(last)})").collect()}


def tagged_before_corrections(spark, namespace):
    """Return the version that the tag shows now, or None before the first full rebuild."""
    tag = spark.sql(f"SELECT snapshot_id FROM {namespace}.order_lines.refs "
                    f"WHERE name = '{BEFORE_CORRECTIONS}'").first()
    return tag.snapshot_id if tag else None


def before_corrections_after(spark, namespace, run_id):
    """Return the version that the tag showed when a run ended.

    That is the version which the first later move replaced. Without a later move, it is the
    one that the tag still shows.
    """
    log = f"{namespace}.run_log"
    replaced = spark.sql(f"""
        SELECT snapshot_id FROM {log} WHERE rule = '{REPLACED}' AND logged_at >
            (SELECT max(logged_at) FROM {log} WHERE run_id = '{run_id}')
        ORDER BY logged_at LIMIT 1""").first()
    return replaced.snapshot_id if replaced else tagged_before_corrections(spark, namespace)


def tag_before_corrections(spark, namespace, log, version):
    """Move the tag. The log first notes the version it showed, so a rollback can return it."""
    shown = tagged_before_corrections(spark, namespace)
    if shown == version:
        return
    if shown:
        log.add("publish", REPLACED, snapshot_id=shown)
        log.end_stage()
    spark.sql(f"ALTER TABLE {namespace}.order_lines CREATE OR REPLACE TAG "
              f"{BEFORE_CORRECTIONS} AS OF VERSION {version}")


def publish_branches(spark, namespace):
    """Show the new version of each large table. Each one changes in a single step."""
    for name in BRANCHED:
        spark.sql("CALL lake.system.fast_forward("
                  f"'{namespace.removeprefix('lake.')}.{name}', 'main', '{BRANCH}')")
        spark.sql(f"ALTER TABLE {namespace}.{name} DROP BRANCH {BRANCH}")
