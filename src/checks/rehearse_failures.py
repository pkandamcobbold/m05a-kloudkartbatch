"""Rehearse what can go wrong at night, on the practice data.

Run through `python run.py rehearse`. Needs a finished `python run.py rebuild dev`. Each
rehearsal starts the real pipeline as a separate program and compares the tables before
and after. The raw files are never changed: the damaged file is a copy.

If a rehearsal fails halfway, it can leave the practice tables changed. This repairs them:
`python run.py upgrade dev`, then `python run.py rebuild dev`.
"""

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.config import PipelineError
from pipeline.contracts import ORDERS
from pipeline.extract import find_files
from pipeline.load import replace_rows, tagged_before_corrections
from pipeline.maintain import WAREHOUSE

NAMESPACE = "lake.kk_dev"
MONTH = "2026-03"  # the month of sale FS2603A, whose lines Finance corrected
OTHER_MONTH = "2026-02"
IN_MONTH = {"events": "event_ts", "order_lines": "ordered_at"}
# Two programs share 6 GB here: this one (run.py gives it 1 GB), and the one it starts.
SPARK_SUBMIT = ["spark-submit", "--driver-memory", "2g"]
PIPELINE = [*SPARK_SUBMIT, "pipeline/main.py", "--dataset", "dev"]
UPGRADE = [*SPARK_SUBMIT, "pipeline/upgrade.py", "--dataset", "dev"]
RAW_FOLDER = Path("/home/jovyan/data/dev")
SECONDS_TO_START = 300
SHOWN = 2000  # characters: the end of a program's output, shown when a rehearsal fails
SECONDS_BETWEEN_LOOKS = 0.05  # short, because publishing takes only a few seconds


class Tables:
    """Reads the practice tables, always in their newest version."""

    def __init__(self):
        self.spark = (SparkSession.builder.appName("rehearse_failures")
                      .config("spark.sql.session.timeZone", "UTC")
                      .config("spark.sql.catalog.lake.cache-enabled", False)
                      .config("spark.ui.enabled", False).getOrCreate())
        self.spark.sparkContext.setLogLevel("ERROR")

    def fingerprint(self):
        """Return the number of rows and a checksum of every table that readers use."""
        result = {}
        for name in ("events", "order_lines", "products", "promotions", "corrections",
                     "promo_performance", "quarantine"):
            table = self.spark.table(f"{NAMESPACE}.{name}")
            columns = [column for column in table.columns if column != "run_id"]
            row = table.agg(F.count("*").alias("rows"),
                            F.sum(F.xxhash64(*columns).cast("decimal(38,0)")).alias("sum")).first()
            result[name] = (row.rows, row.sum)
        return result

    def files_of_other_months(self):
        """Return the data files that hold rows outside the month."""
        return {(table, row.path) for table, time_column in IN_MONTH.items()
                for row in self.spark.sql(
                    f"SELECT DISTINCT _file AS path FROM {NAMESPACE}.{table} "
                    f"WHERE date_format({time_column}, 'yyyy-MM') <> '{MONTH}'").collect()}

    def files_of_no_version(self):
        """Return the data files on disk that no version of a table uses."""
        lost = set()
        for name in IN_MONTH:
            used = {row.file_path.removeprefix("file:") for row in self.spark.sql(
                f"SELECT file_path FROM {NAMESPACE}.{name}.all_data_files").collect()}
            folder = WAREHOUSE / NAMESPACE.removeprefix("lake.") / name / "data"
            lost |= {str(path) for path in folder.rglob("*.parquet")} - used
        return lost

    def newest_run(self):
        return self.spark.sql(f"SELECT max(run_id) AS id FROM {NAMESPACE}.run_log").first().id

    def last_run(self):
        """Return {rule: message} of the newest run's own rows."""
        rows = self.spark.sql(f"""SELECT rule, message FROM {NAMESPACE}.run_log
            WHERE stage = 'run' AND run_id = '{self.newest_run()}'""")
        return {row.rule: row.message for row in rows.collect()}


def run_pipeline(*arguments):
    """Run it to the end. Spark prints the pipeline's own errors to the normal output."""
    return subprocess.run([*PIPELINE, *arguments], stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, encoding="utf-8")


def recover(*arguments):
    return subprocess.run([*SPARK_SUBMIT, "pipeline/recover.py", "--dataset", "dev", *arguments],
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, encoding="utf-8")


def maintain(*arguments):
    return subprocess.run([*SPARK_SUBMIT, "pipeline/maintain.py", "--dataset", "dev", *arguments],
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, encoding="utf-8")


def require_success(result):
    assert result.returncode == 0, result.stdout[-SHOWN:]


@contextmanager
def killed_at_the_end(command):
    """Start a program, and kill it when the `with` block ends, also if a check in it fails.

    The kill is sudden, as when Linux runs out of memory. The program cannot clean up.
    """
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                               encoding="utf-8", start_new_session=True)
    try:
        yield process
    finally:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass  # it had already ended
        process.wait()


def wait_for_line(process, text):
    """Read what a program prints until the text appears. A silent program is killed in time."""
    timer = threading.Timer(SECONDS_TO_START, process.kill)
    timer.start()
    try:
        if not any(text in line for line in process.stdout):
            raise RuntimeError(f"The run never printed '{text}'")
    finally:
        timer.cancel()


def wait_until(condition):
    deadline = time.monotonic() + SECONDS_TO_START
    while not condition():
        assert time.monotonic() < deadline, "the run never came this far"
        time.sleep(SECONDS_BETWEEN_LOOKS)


def show(name, details):
    print(f"ok    {name:<46} {details}", flush=True)


def rehearse_second_run(tables, before):
    files_before = tables.files_of_other_months()
    result = run_pipeline("--month", MONTH)
    require_success(result)
    assert tables.fingerprint() == before
    files_after = tables.files_of_other_months()
    assert files_before == files_after
    show(f"process {MONTH} again", "every table has the same rows, and the other months kept "
                                   f"all {len(files_after):,} files")


def rehearse_two_runs(tables, before):
    with killed_at_the_end([*PIPELINE, "--month", MONTH]) as first:
        wait_for_line(first, "started")
        second = run_pipeline("--month", MONTH)
    assert second.returncode != 0 and "Another run is active" in second.stdout
    assert tables.fingerprint() == before
    show("start a second run during the first", "the second one refused to start")


def rehearse_killed_run(tables, before):
    branches = f"SELECT name FROM {NAMESPACE}.events.refs WHERE name = 'work'"
    with killed_at_the_end([*PIPELINE, "--month", MONTH]) as run:
        wait_for_line(run, "every product keeps its stored category")
        wait_until(lambda: not tables.spark.sql(branches).isEmpty())  # it writes to its branch
    assert "complete" not in tables.last_run()
    assert tables.fingerprint() == before
    # The kill comes while `load` writes, before it saves its lines, so the last stage saved is
    # `extract`. `transform` saves its lines together with `load`.
    assert "stopped without a message after extract, readers saw no change" in recover().stdout
    show("kill a run while it writes", "readers see the same rows, and the log has no end")
    result = run_pipeline("--month", MONTH)
    require_success(result)
    assert "complete" in tables.last_run() and tables.fingerprint() == before
    show("run the same command again", "finished, with the same rows")


def rehearse_clean_up(tables, before):
    """Kill a run again, then remove everything it left, on the same day.

    When the kill comes between two files, no lost file is left. So one is added by hand.
    """
    newest = f"SELECT snapshot_id FROM {NAMESPACE}.events.refs WHERE name = 'work'"
    visible = f"SELECT snapshot_id FROM {NAMESPACE}.events.refs WHERE name = 'main'"
    with killed_at_the_end([*PIPELINE, "--month", MONTH]) as run:
        wait_for_line(run, "every product keeps its stored category")
        wait_until(lambda: len(tables.spark.sql(f"{newest} EXCEPT {visible}").collect()) == 1)
        hidden = tables.spark.sql(newest).first().snapshot_id  # events written, orders not yet
    file = Path(tables.spark.sql(
        f"SELECT file_path FROM {NAMESPACE}.events.files LIMIT 1").first()[0].removeprefix("file:"))
    shutil.copy(file, file.with_name(f"lost-{file.name}"))
    versions = recover("--versions").stdout
    line = next(line for line in versions.splitlines() if str(hidden) in line)
    assert "never (work)" in line, line
    show("ask the table's own history", "the new version is hidden: readers never saw it")
    lost = tables.files_of_no_version()
    result = maintain("--after-failure")
    require_success(result)
    assert lost and not tables.files_of_no_version() and tables.fingerprint() == before
    assert tables.spark.sql(f"SELECT 1 FROM {NAMESPACE}.events.snapshots "
                            f"WHERE snapshot_id = {hidden}").isEmpty()
    show("clean up on the same day", f"the hidden version is gone, lost files removed: {len(lost)}")


def rehearse_half_published(tables, before):
    versions = f"SELECT * FROM {NAMESPACE}.products.snapshots"
    versions_before = tables.spark.sql(versions).count()
    with killed_at_the_end([*PIPELINE, "--month", MONTH]) as run:
        wait_for_line(run, "every promotion has two results")
        # Products is the first table to be published.
        wait_until(lambda: tables.spark.sql(versions).count() > versions_before)
    assert "complete" not in tables.last_run(), "the run was too fast to kill"
    assert "STOPPED WHILE PUBLISHING" in recover().stdout
    other = run_pipeline("--month", OTHER_MONTH)
    assert other.returncode != 0 and "stopped while it was publishing" in other.stdout
    show("kill a run while it publishes", "another month is refused, because tables may not match")
    result = run_pipeline("--month", MONTH)
    require_success(result)
    assert tables.fingerprint() == before
    show("run the same command again", "finished, with the same rows")


def rehearse_rollback(tables, before):
    """Publish one wrong number, then return all tables to the good run before it."""
    good_run = tables.newest_run()
    result = run_pipeline("--month", MONTH)  # a newer run, which is then made wrong
    require_success(result)
    # Only a test does this: the pipeline never changes published rows by hand.
    tables.spark.sql(f"UPDATE {NAMESPACE}.order_lines SET quantity = quantity + 1 "
                     f"WHERE order_id = (SELECT min(order_id) FROM {NAMESPACE}.order_lines)")
    assert tables.fingerprint() != before
    result = recover("--roll-back-to", good_run)
    require_success(result)
    assert tables.fingerprint() == before
    show("roll back to the last good run", "every table has the rows of that run")
    result = recover("--roll-back-to", "no-such-run")
    assert result.returncode != 0 and "is not a complete run" in result.stdout
    show("roll back to a run that does not exist", "refused, nothing changed")


def rehearse_maintenance(tables, before):
    """Remove old versions, and check that the run before the last one can still be restored.

    The last run is a full rebuild, because only that moves the tag `before_corrections`.
    """
    earlier_run = tables.newest_run()
    earlier_tag = tagged_before_corrections(tables.spark, NAMESPACE)
    result = run_pipeline()
    require_success(result)
    assert tagged_before_corrections(tables.spark, NAMESPACE) != earlier_tag
    files_before = tables.files_of_other_months()
    result = maintain()
    require_success(result)
    assert "complete" in tables.last_run() and tables.fingerprint() == before
    files_after = tables.files_of_other_months()
    assert files_after == files_before, f"{len(files_after - files_before)} files were rewritten"
    show("remove old versions",
         f"same rows, and the same {len(files_after):,} files of other months")
    result = recover("--roll-back-to", earlier_run)
    require_success(result)
    assert tables.fingerprint() == before
    assert tagged_before_corrections(tables.spark, NAMESPACE) == earlier_tag
    show("roll back to the run before the last one",
         "its versions were kept, also the one before the corrections")


def rehearse_upgrade(tables, before):
    """Give the practice tables their older form, then upgrade them, and kill the first try.

    Only the last 90 days get the new layout, so the events then hold files in two layouts.
    Maintenance must leave those alone (ADR-006).
    """
    events = f"{NAMESPACE}.events"
    tables.spark.sql(f"ALTER TABLE {NAMESPACE}.order_lines DROP COLUMN correction_reason")
    tables.spark.sql(f"ALTER TABLE {events} DROP PARTITION FIELD category")
    replace_rows(tables.spark.table(events), events, "true")  # every day, split by day only
    older_form = tables.fingerprint()
    assert older_form != before  # the reasons are gone
    result = run_pipeline("--month", MONTH)
    assert result.returncode != 0 and "Run `upgrade` first" in result.stdout, result.stdout[-SHOWN:]
    show("run the pipeline on tables of an older form", "refused: upgrade first")

    branch = f"SELECT name FROM {events}.refs WHERE name = 'work'"
    with killed_at_the_end(UPGRADE):
        wait_until(lambda: not tables.spark.sql(branch).isEmpty())
    assert "complete" not in tables.last_run()
    assert tables.fingerprint() == older_form  # the new column is there, but still empty
    show("kill an upgrade while it writes", "readers see the same rows")

    result = subprocess.run(UPGRADE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            encoding="utf-8")
    require_success(result)
    assert "complete" in tables.last_run() and tables.fingerprint() == before
    show("run the upgrade again", "finished, with the rows and reasons of a full rebuild")

    files_before = tables.files_of_other_months()
    result = maintain()
    require_success(result)
    assert "two layouts, so no files were joined" in result.stdout, result.stdout[-SHOWN:]
    assert tables.files_of_other_months() == files_before and tables.fingerprint() == before
    show("maintain tables that hold two layouts",
         f"same rows, and the same {len(files_before):,} files of other months")


def rehearse_changed_column(damaged_folder):
    """Damage a copy of one export in three ways. Each must be found before anything runs."""
    export = sorted((RAW_FOLDER / "orders").rglob("*.parquet"))[-1]
    table = pq.read_table(export)
    names = table.schema.names
    position = names.index("discount_ghs")
    damaged = {
        "rename a column": (
            table.rename_columns(["discount" if name == "discount_ghs" else name
                                  for name in names]), "no column 'discount_ghs'"),
        "change a type": (
            table.set_column(position, "discount_ghs",
                             table["discount_ghs"].cast(pa.float64())),
            "'discount_ghs' as double instead of decimal128(12, 2)"),
        "add a column": (
            table.append_column("voucher", pa.nulls(table.num_rows, pa.string())),
            "unknown column 'voucher'"),
    }
    copy = damaged_folder / export.relative_to(RAW_FOLDER)
    for name, (changed, expected) in damaged.items():
        copy.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(changed, copy)
        try:
            find_files(damaged_folder, ORDERS)
        except PipelineError as problem:
            assert expected in str(problem) and copy.name in str(problem), str(problem)
        else:
            raise AssertionError(f"{name}: the file was accepted")
        show(f"{name} in an export", f"refused: {expected}")


def main():
    tables = Tables()
    if "complete" not in tables.last_run():
        sys.exit("The practice tables need a finished run first: python run.py rebuild dev")
    before = tables.fingerprint()
    with tempfile.TemporaryDirectory() as folder:
        rehearse_changed_column(Path(folder))
    rehearse_second_run(tables, before)
    rehearse_two_runs(tables, before)
    rehearse_killed_run(tables, before)
    rehearse_clean_up(tables, before)
    rehearse_half_published(tables, before)
    rehearse_rollback(tables, before)
    rehearse_maintenance(tables, before)
    rehearse_upgrade(tables, before)
    print("All rehearsals ended as expected.")


if __name__ == "__main__":
    main()
