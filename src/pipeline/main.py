"""Run the pipeline: the whole history, or one month of it.

Started by `python run.py rebuild` and `python run.py month YYYY-MM`. The seven stages are
the ones in docs/how_it_works.md, in the same order.
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline import checks, corrections, extract, load, promotions, transform
from pipeline.config import NAMESPACES, RAW_FOLDER, PipelineError, Scope
from pipeline.contracts import CLICKSTREAM, ORDERS
from pipeline.run_log import (COMPLETE, NEW_VERSION, PUBLISHING, STARTED, RunLog,
                              only_one_run)

RESULTS_PER_PROMOTION = 2  # its own category, and the whole shop
# Where the rows of each raw source go: the table, and the column that decides the month.
DESTINATIONS = {"clickstream": ("events", "event_ts"), "orders": ("order_lines", "ordered_at")}


class Run:
    """One run of the pipeline, and what its stages hand to each other."""

    def __init__(self, spark, dataset, scope):
        self.spark = spark
        self.scope = scope
        self.raw_folder = RAW_FOLDER / dataset
        self.namespace = NAMESPACES[dataset]
        self.log = RunLog(spark, self.namespace)

    def table(self, name):
        return f"{self.namespace}.{name}"

    def branch(self, name):
        return load.branch_of(self.namespace, name)

    def execute(self):
        load.create_tables(self.spark, self.namespace)
        self.log.add("run", STARTED, message=str(self.scope))
        self.log.end_stage()
        try:
            self.require_whole_tables()
            for stage in (self.extract, self.transform, self.load, self.correct, self.measure,
                          self.publish, self.reconcile):
                stage()
                self.log.end_stage()
            self.log.add("run", COMPLETE)
            self.log.end_stage()
        except BaseException as error:  # also Ctrl+C, so that the log says why a run ended
            self.log.fail(error)
            raise

    def require_whole_tables(self):
        """Refuse one month if the tables are empty, or were left half published.

        Tables are published one after the other, in a few seconds. If a run dies in those
        seconds, only the same run or a full rebuild puts all tables right again.
        """
        if self.scope.is_full:
            return
        last = self.log.last_published()
        if not last:
            raise PipelineError("There are no finished tables yet. Run `rebuild` first.")
        if not last.is_complete and last.scope != str(self.scope):
            raise PipelineError(f"Run {last.run_id} ({last.scope}) stopped while it was "
                                "publishing. Run that one again first, or a full rebuild.")

    def extract(self):
        """Stage 1: check every file, and choose the ones this run needs."""
        extract.require_known_places(self.raw_folder)
        self.files = {}
        for source in (CLICKSTREAM, ORDERS):
            files = extract.find_files(self.raw_folder, source)
            self.files[source.folder] = extract.files_for(files, self.scope)
            if not self.files[source.folder]:
                raise PipelineError(f"No file of {source.folder} holds rows of {self.scope}.")
            self.log.add("extract", f"{source.folder}: every file has known columns",
                         message=f"{len(files):,} files checked, "
                                 f"{len(self.files[source.folder]):,} needed")
        self.products = extract.read_products(self.spark, self.raw_folder).cache()
        self.promotions = (
            extract.read_promotions(self.spark, self.raw_folder)
            .withColumnsRenamed({"starts_at_local": "starts_at", "ends_at_local": "ends_at"}))
        self.raw_corrections = extract.read_corrections(self.spark, self.raw_folder)
        for name, rows in {"catalogue": self.products, "calendar": self.promotions,
                           "list of corrections": self.raw_corrections}.items():
            self.log.check("extract", f"no value is empty in the {name}",
                           checks.count_rows_with_an_empty_value(rows))
        self.log.check("extract", "every promotion names a known category and product",
                       checks.count_bad_promotions(self.promotions, self.products))
        self.log.check("extract", "no product is listed twice",
                       checks.count_repeated_keys(self.products, "product_id"))
        self.log.check("extract", "no promotion is listed twice",
                       checks.count_repeated_keys(self.promotions, "promo_code"))
        self.log.check("extract", "every product keeps its stored category",
                       checks.count_changed_categories(
                           self.spark, self.table("products"), self.products))

    def transform(self):
        """Stage 2: find the rows to leave out. Stage 3 fixes the others while it writes them."""
        self.cleaned = {
            "clickstream": transform.clean_events(
                self.read(CLICKSTREAM), self.products, self.scope),
            "orders": transform.clean_order_lines(self.read(ORDERS), self.products, self.scope)}

    def read(self, source):
        """Read the two versions of a source into one set of columns."""
        first, second = [extract.read_version(self.spark, self.files[source.folder], source, name)
                         for name in source.versions]
        if source is ORDERS:  # ids are numbers in one version and text in the other (F-14)
            first = first.withColumn("customer_id", F.col("customer_id").cast("string"))
        return first.unionByName(second, allowMissingColumns=True)

    def load(self):
        """Stage 3: write to hidden branches, and check what was written."""
        load.start_branches(self.spark, self.namespace)
        for source, (table, time_column) in DESTINATIONS.items():
            load.replace_rows(self.cleaned[source].kept, self.branch(table),
                              self.scope.condition(time_column))
        left_out = self.cleaned["clickstream"].left_out.unionByName(
            self.cleaned["orders"].left_out)
        # Corrections have no month. Every run sorts them again, so their rows go as well.
        self.write_quarantine(left_out, f"{self.scope.condition('month')} OR month IS NULL")
        self.log_cleaning()
        self.check_every_row_is_accounted_for("load", self.branch)
        if not self.scope.is_full:
            self.check_other_months_keep_their_files()
        checks.check_events(self.spark, self.log, "load", self.branch("events"), self.products,
                            self.scope.condition("event_ts"))

    def write_quarantine(self, rows, condition):
        load.replace_rows(rows.withColumn("run_id", F.lit(self.log.run_id)),
                          self.branch("quarantine"), condition)

    def log_cleaning(self):
        """Log the counts that Spark collected while it wrote the rows."""
        for source, cleaned in self.cleaned.items():
            counts = dict(cleaned.counts.get)
            rows_read, other_months = counts.pop("rows_read"), counts.pop("other_months")
            in_files = sum(file.rows for file in self.files[source])
            self.log.add("transform", f"{source}: every row in the files is read",
                         rows_in=in_files, rows_out=rows_read, passed=in_files == rows_read)
            self.log.add("transform", f"{source}: set rows of other months aside",
                         rows_in=rows_read, rows_out=rows_read - other_months)
            for rule, changed in counts.items():
                self.log.add("transform", rule, rows_in=rows_read, rows_out=rows_read,
                             rows_changed=changed)

    def check_every_row_is_accounted_for(self, stage, place):
        """Rows of these months in the files = rows in the table + rows in the quarantine."""
        for source, (table, time_column) in DESTINATIONS.items():
            counts = self.cleaned[source].counts.get
            wanted = counts["rows_read"] - counts["other_months"]
            kept = (self.spark.table(place(table))
                    .where(self.scope.condition(time_column)).count())
            left_out = (self.spark.table(place("quarantine")).where(F.col("source") == source)
                        .where(self.scope.condition("month")).count())
            self.log.add(stage, f"{source}: rows read = rows kept + rows left out",
                         rows_in=wanted, rows_out=kept, rows_rejected=left_out,
                         passed=wanted == kept + left_out)

    def check_other_months_keep_their_files(self):
        """Redoing one month must not write another month again, not even with the same rows."""
        for table, time_column in DESTINATIONS.values():
            before, after = (load.files_outside(self.spark, self.table(table), reference,
                                                self.scope, time_column)
                             for reference in ("main", load.BRANCH))
            self.log.add("load", f"{table}: other months keep their files",
                         passed=before == after,
                         message=f"{len(before & after):,} of {len(before):,} files kept")

    def correct(self):
        """Stage 4: apply Finance's corrections on the branch, then check the order lines."""
        branch = self.branch("order_lines")
        self.version_before_corrections = load.version_of(
            self.spark, self.namespace, "order_lines", load.BRANCH)
        stored = self.spark.table(self.table("corrections"))
        lines = corrections.lines_named_by(
            self.raw_corrections.select(*corrections.LINE).union(stored.select(*corrections.LINE)),
            self.spark.table(branch))
        usable, left_out = corrections.sort_corrections(self.raw_corrections, lines)
        known = corrections.add_stored(usable, stored)
        self.corrections = corrections.add_old_discounts(
            known, lines, stored, self.scope.condition("ordered_at"))
        left_out.withColumn("run_id", F.lit(self.log.run_id)).writeTo(
            self.branch("quarantine")).append()
        changed = corrections.apply_corrections(self.spark, self.corrections, lines, branch)

        rows_read, kept, rows_left_out = (
            rows.count() for rows in (self.raw_corrections, usable, left_out))
        self.log.add("correct", "corrections: rows read = rows kept + rows left out",
                     rows_in=rows_read, rows_out=kept, rows_changed=changed,
                     rows_rejected=rows_left_out, passed=rows_read == kept + rows_left_out)
        known_count, with_line = known.count(), self.corrections.count()
        self.log.add("correct", "every correction, new or stored, still has its order line",
                     rows_in=known_count, rows_out=with_line, passed=known_count == with_line)
        self.log.check("correct", "no line has two different corrections on one day",
                       checks.count_repeated_keys(
                           self.corrections, "order_id", "line_no", "raised_on"))
        self.log.check("correct", "every correction is applied, with its reason",
                       corrections.count_not_applied(self.corrections, self.spark.table(branch)))
        self.log.check("correct", "no other line has a reason", corrections.count_wrongly_marked(
            self.corrections, self.spark.table(branch)))
        checks.check_order_lines(self.spark, self.log, "correct", branch, self.promotions,
                                 self.products)
        checks.check_purchases_match_orders(self.spark, self.log, "correct",
                                            self.branch("events"), branch, self.scope)

    def measure(self):
        """Stage 5: compare every promotion with ordinary days, still on the branches."""
        windows = promotions.time_windows(self.promotions.collect())
        self.log.check("measure", "every promotion has comparable days",
                       len(promotions.without_comparable_days(windows)))
        self.log.end_stage()  # stop here if one has none, because the next step divides by them
        self.results = promotions.measure_promotions(
            self.spark, windows, self.branch("events"), self.branch("order_lines")
        ).coalesce(1).localCheckpoint()
        expected, found = self.promotions.count() * RESULTS_PER_PROMOTION, self.results.count()
        self.log.add("measure", "every promotion has two results",
                     rows_in=expected, rows_out=found, passed=expected == found)

    def publish(self):
        """Stage 6: show the new version of every table to readers."""
        self.log.add("publish", PUBLISHING)
        self.log.end_stage()
        small_tables = {"products": self.products, "promotions": self.promotions,
                        "corrections": self.corrections, "promo_performance": self.results}
        for name, rows in small_tables.items():
            load.replace_rows(rows, self.table(name), "true")
        if self.scope.is_full:
            load.tag_before_corrections(self.spark, self.namespace, self.log,
                                        self.version_before_corrections)
        load.publish_branches(self.spark, self.namespace)
        for name in (*small_tables, *load.BRANCHED):
            self.log.add("publish", f"{NEW_VERSION}{name}",
                         snapshot_id=load.version_of(self.spark, self.namespace, name, "main"))

    def reconcile(self):
        """Stage 7: count once more, in the tables that readers now see."""
        self.check_every_row_is_accounted_for("reconcile", self.table)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=NAMESPACES, required=True)
    parser.add_argument("--month", help="YYYY-MM; without it, the whole history is rebuilt")
    arguments = parser.parse_args()
    try:
        scope = Scope.one_month(arguments.month) if arguments.month else Scope.full()
        with only_one_run():
            spark = (SparkSession.builder.appName(f"pipeline {arguments.dataset} {scope}")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
            spark.sparkContext.setLogLevel("ERROR")
            Run(spark, arguments.dataset, scope).execute()
    except PipelineError as problem:
        sys.exit(f"The run stopped. {problem}")


if __name__ == "__main__":
    main()
