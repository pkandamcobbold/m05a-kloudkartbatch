"""Stage 1: check every raw file against its contract, then read the ones a run needs."""

import csv
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import NamedTuple

import pyarrow.parquet as pq
from py4j.protocol import Py4JJavaError
from pyspark.sql import functions as F

from pipeline.config import PipelineError
from pipeline.contracts import (CLICKSTREAM, CORRECTIONS, ORDERS, PRODUCTS, PROMOTIONS,
                                spark_schema)

MAX_PROBLEMS_SHOWN = 5
# App orders can be stamped an hour late (F-03), so an order export may start up to an hour
# after the orders it holds. Reading a file too many is harmless: its rows are counted.
CLOCK_MARGIN = timedelta(hours=1)

PRODUCTS_FILE = Path("reference", "products.parquet")
PROMOTIONS_FILE = Path("reference", "promotions.csv")
CORRECTIONS_FILE = Path("corrections", "finance_corrections.csv")


class RawFile(NamedTuple):
    path: str
    version: str
    rows: int
    first_time: datetime
    last_time: datetime


def require_known_places(raw_folder):
    """Stop if a file lies where no stage would read it, so that no export is missed."""
    files = {path.relative_to(raw_folder) for path in raw_folder.rglob("*") if path.is_file()}
    ignored = sorted(path for path in files - {PRODUCTS_FILE, PROMOTIONS_FILE, CORRECTIONS_FILE}
                     if path.parts[0] not in (CLICKSTREAM.folder, ORDERS.folder))
    if ignored:
        raise PipelineError(
            f"{len(ignored)} files would be ignored, first {raw_folder / ignored[0]}. Events "
            f"belong in {CLICKSTREAM.folder}/, orders in {ORDERS.folder}/, and Finance's "
            f"newest list replaces {CORRECTIONS_FILE.as_posix()}.")


def find_files(raw_folder, source):
    """Return every file of a source, after checking its columns. Only file footers are read."""
    folder = raw_folder / source.folder
    paths = sorted(path for path in folder.rglob("*") if path.is_file())
    strangers = [path for path in paths if not path.match(source.pattern)]
    if not paths or strangers:
        found = f"unexpected file {strangers[0]}" if strangers else "no files"
        raise PipelineError(f"{source.folder}: {found} in {folder}")
    # One after the other: with 8 threads this took twice as long, because they share one Python.
    results = [inspect_file(path, source) for path in paths]
    problems = [result for result in results if isinstance(result, str)]
    if problems:
        raise PipelineError(f"{len(problems)} of {len(paths)} files in {source.folder} cannot "
                            "be used: " + "; ".join(problems[:MAX_PROBLEMS_SHOWN]))
    return results


def inspect_file(path, source):
    """Return what the footer says about a file, or a text that says what is wrong with it."""
    try:
        parquet = pq.ParquetFile(path)
    except (OSError, ValueError) as error:
        return f"{path} cannot be read ({error})"
    columns = {field.name: str(field.type) for field in parquet.schema_arrow}
    for version, expected in source.versions.items():
        if columns == expected:
            return RawFile(str(path), version, parquet.metadata.num_rows,
                           *time_range(parquet.metadata, source.time_column))
    closest = min(source.versions.values(),
                  key=lambda expected: len(columns.items() ^ expected.items()))
    return f"{path} {differences(columns, closest)}"


def differences(columns, expected):
    parts = [f"has no column '{name}'" for name in expected if name not in columns]
    parts += [f"has an unknown column '{name}'" for name in columns if name not in expected]
    parts += [f"has '{name}' as {columns[name]} instead of {kind}"
              for name, kind in expected.items() if columns.get(name, kind) != kind]
    return " and ".join(parts)


def time_range(metadata, time_column):
    """Return the earliest and latest time in a file, in UTC and without a time zone."""
    position = metadata.schema.names.index(time_column)
    statistics = [metadata.row_group(group).column(position).statistics
                  for group in range(metadata.num_row_groups)]
    if not statistics or not all(part and part.has_min_max for part in statistics):
        return datetime.min, datetime.max  # unknown, so every run reads this file
    return (min(without_zone(part.min) for part in statistics),
            max(without_zone(part.max) for part in statistics))


def without_zone(moment):
    return moment.astimezone(timezone.utc).replace(tzinfo=None) if moment.tzinfo else moment


def files_for(files, scope):
    """Return the files that can hold a row of the months this run replaces."""
    if scope.is_full:
        return files
    start = datetime.combine(scope.first_day, time())
    end = datetime.combine(scope.day_after_last, time()) + CLOCK_MARGIN
    return [file for file in files if file.last_time >= start and file.first_time < end]


def read_version(spark, files, source, version):
    """Read the files of one version, and remember the file and position of every row."""
    paths = [f"file://{file.path}" for file in files if file.version == version]
    schema = spark_schema(source.versions[version])
    frame = (spark.read.schema(schema).parquet(*paths) if paths
             else spark.createDataFrame([], schema).withColumn("_metadata", F.expr(
                 "named_struct('file_path', '', 'row_index', 0L)")))
    in_folder = F.expr("substring(_metadata.file_path, "
                       f"locate('{source.folder}/', _metadata.file_path))")
    return frame.select("*", in_folder.alias("raw_file"),
                        F.col("_metadata.row_index").alias("row_in_file"))


def read_products(spark, raw_folder):
    path = raw_folder / PRODUCTS_FILE
    try:
        columns = {field.name: str(field.type) for field in pq.read_schema(path)}
    except (OSError, ValueError) as error:
        raise PipelineError(f"{path} cannot be read ({error})") from error
    if columns != PRODUCTS:
        raise PipelineError(f"{path} {differences(columns, PRODUCTS)}")
    return spark.read.schema(spark_schema(PRODUCTS)).parquet(f"file://{path}")


def read_promotions(spark, raw_folder):
    return read_csv(spark, raw_folder / PROMOTIONS_FILE, PROMOTIONS)


def read_corrections(spark, raw_folder):
    return read_csv(spark, raw_folder / CORRECTIONS_FILE, CORRECTIONS)


def read_csv(spark, path, columns):
    try:
        with open(path, encoding="utf-8", newline="") as file:
            header = next(csv.reader(file), [])
    except (OSError, ValueError) as error:
        raise PipelineError(f"{path} cannot be read ({error})") from error
    if header != list(columns):
        raise PipelineError(f"{path} has the columns {header} instead of {list(columns)}")
    # FAILFAST stops at a value that does not fit its type, instead of leaving it empty.
    rows = (spark.read.schema(spark_schema(columns)).option("header", True)
            .option("mode", "FAILFAST").option("timestampFormat", "yyyy-MM-dd HH:mm")
            .csv(f"file://{path}").cache())
    try:
        rows.count()  # reads every value now, because Spark would only do so in a later stage
    except Py4JJavaError as error:
        raise PipelineError(f"{path} cannot be read: a value does not fit its column") from error
    return rows
