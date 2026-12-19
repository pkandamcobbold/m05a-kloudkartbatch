"""The record of what each run did, kept in the table `run_log`, and the lock on runs."""

import fcntl
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import NamedTuple
from uuid import uuid4

from pyspark.sql import functions as F

from pipeline.config import LOCK_FILE, PipelineError
from pipeline.contracts import TABLES

MAX_MESSAGE_LENGTH = 1000
# The rules that mark how far a run came. Two are states of the run (started, complete) and
# two are steps of publishing ("show ..."). The values are stored in every row of `run_log`
# written so far, and the run list and the rollback search for them, so they stay as they are.
STARTED, PUBLISHING, COMPLETE = "started", "start to show the new tables", "complete"
NEW_VERSION = "show the new version of "  # followed by the name of a table
COLUMNS = ("run_id", "stage", "rule", "rows_in", "rows_out", "rows_changed", "rows_rejected",
           "passed", "message", "snapshot_id", "logged_at")


@contextmanager
def only_one_run():
    """Refuse to start while another run is active. Linux frees the lock when a run dies."""
    # Append mode: opening the lock never empties the file under another reader.
    with open(LOCK_FILE, "a") as file:
        try:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise PipelineError("Another run is active. Wait until it has finished.") from None
        yield


class Published(NamedTuple):
    """The last run that showed new tables to readers, or died while it did."""

    run_id: str
    scope: str
    is_complete: bool


class RunLog:
    """Collects the rows of one stage, and writes them together when the stage ends."""

    def __init__(self, spark, namespace):
        now = datetime.now(timezone.utc)
        self.run_id = f"{now:%Y%m%dT%H%M%SZ}-{uuid4().hex[:4]}"
        self.spark = spark
        self.table = f"{namespace}.run_log"
        self.rows = []

    def add(self, stage, rule, rows_in=None, rows_out=None, rows_changed=None,
            rows_rejected=None, passed=True, message=None, snapshot_id=None):
        now = datetime.now(timezone.utc)
        self.rows.append((self.run_id, stage, rule, rows_in, rows_out, rows_changed,
                          rows_rejected, passed, message, snapshot_id, now))
        counts = {"in": rows_in, "out": rows_out, "changed": rows_changed,
                  "left out": rows_rejected}
        shown = ", ".join(f"{name} {count:,}" for name, count in counts.items()
                          if count is not None)
        details = "; ".join(part for part in (shown, message) if part)
        print(f"{now:%H:%M:%S}  {'ok  ' if passed else 'FAIL'}  {stage:<9}  {rule}"
              + (f"  ({details})" if details else ""), flush=True)

    def check(self, stage, rule, problems):
        """Record a check. `problems` is how many rows break the rule, which must be 0."""
        self.add(stage, rule, passed=problems == 0,
                 message=f"{problems:,} rows break this rule" if problems else None)

    def end_stage(self):
        """Write the stage's rows, and stop the run if one of its checks failed."""
        rows = self.write()
        failed = [row[COLUMNS.index("rule")] for row in rows if not row[COLUMNS.index("passed")]]
        if failed:
            raise PipelineError("Stopped by a failed check: " + "; ".join(failed))

    def fail(self, error):
        """Record why the run ended early, after the rows its last stage had collected."""
        self.add("run", "failed", passed=False,
                 message=f"{type(error).__name__}: {error}"[:MAX_MESSAGE_LENGTH])
        self.write()

    def last_published(self):
        """Return the last run that began to publish, or None."""
        log = self.spark.table(self.table)
        last = log.where(F.col("rule") == PUBLISHING).orderBy(F.desc("logged_at")).first()
        if not last:
            return None
        marks = {row.rule: row.message for row in log.where(
            (F.col("run_id") == last.run_id) & (F.col("stage") == "run")).collect()}
        return Published(last.run_id, marks[STARTED], COMPLETE in marks)

    def write(self):
        rows, self.rows = self.rows, []
        if rows:
            schema = TABLES["run_log"].columns.replace(" NOT NULL", "")
            (self.spark.createDataFrame(rows, schema).coalesce(1)
             .writeTo(self.table).append())
        return rows
