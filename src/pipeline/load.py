"""Stages 3 and 6: write new rows to a hidden branch, and later show them to readers."""

from pyspark.sql import functions as F

from pipeline.contracts import TABLES

BRANCH = "work"
BRANCHED = ("events", "order_lines", "quarantine")
BEFORE_CORRECTIONS = "before_corrections"


def create_tables(spark, namespace):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    for name, table in TABLES.items():
        if spark.catalog.tableExists(f"{namespace}.{name}"):
            continue
        partitioned_by = f"PARTITIONED BY ({table.partitioned_by})" if table.partitioned_by else ""
        spark.sql(f"CREATE TABLE {namespace}.{name} ({table.columns}) USING iceberg "
                  f"{partitioned_by} TBLPROPERTIES ('write.parquet.compression-codec' = 'zstd')")
        if table.sorted_by:
            spark.sql(f"ALTER TABLE {namespace}.{name} "
                      f"WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY {table.sorted_by}")


def start_branches(spark, namespace):
    """Begin with fresh copies, even if a failed run left its own branches behind."""
    for name in BRANCHED:
        spark.sql(f"ALTER TABLE {namespace}.{name} DROP BRANCH IF EXISTS {BRANCH}")
        spark.sql(f"ALTER TABLE {namespace}.{name} CREATE BRANCH {BRANCH}")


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


def tag_before_corrections(spark, namespace, version):
    spark.sql(f"ALTER TABLE {namespace}.order_lines CREATE OR REPLACE TAG "
              f"{BEFORE_CORRECTIONS} AS OF VERSION {version}")


def publish_branches(spark, namespace):
    """Show the new version of each large table. Each one changes in a single step."""
    for name in BRANCHED:
        spark.sql("CALL lake.system.fast_forward("
                  f"'{namespace.removeprefix('lake.')}.{name}', 'main', '{BRANCH}')")
        spark.sql(f"ALTER TABLE {namespace}.{name} DROP BRANCH {BRANCH}")
