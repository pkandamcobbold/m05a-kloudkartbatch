"""Show the figures before and after Finance's corrections, from the table's own history.

Run through `python run.py corrections-effect`. The figures before come from the version that
the last full rebuild named `before_corrections`.
"""

from pyspark.sql import SparkSession

from pipeline.config import NAMESPACES
from pipeline.load import BEFORE_CORRECTIONS, require_tables
from pipeline.promotions import measure_promotions, time_windows

TABLES = NAMESPACES["history"]
BEFORE = f"{TABLES}.order_lines VERSION AS OF '{BEFORE_CORRECTIONS}'"
AFTER = f"{TABLES}.order_lines"
MEASURES = ("orders", "discount_ghs", "net_revenue_ghs", "ordinary_net_revenue_ghs")


def show(name, before, after):
    print(f"{name:<48}{before:>20,.2f}{after:>20,.2f}{after - before:>18,.2f}")


def main():
    spark = (SparkSession.builder.appName("corrections_effect")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    require_tables(spark, TABLES)
    unchanged = [name for name in spark.table(AFTER).columns
                 if name not in ("order_id", "line_no", "discount_ghs", "net_amount_ghs",
                                 "correction_reason")]

    def others(side):
        """List every column that a correction must not change. A missing line differs too."""
        return ", ".join(f"{side}.{name}" for name in unchanged)

    lines = spark.sql(f"""
        SELECT count(*) AS lines, count_if(a.discount_ghs <> b.discount_ghs) AS changed,
               count_if(a.discount_ghs = c.correct_discount_ghs
                        AND b.discount_ghs = c.old_discount_ghs) AS as_recorded,
               count_if(struct({others('a')}) IS DISTINCT FROM struct({others('b')}))
                   AS other_changes,
               sum(b.discount_ghs) AS discount_before, sum(a.discount_ghs) AS discount_after,
               sum(b.net_amount_ghs) AS net_before, sum(a.net_amount_ghs) AS net_after
        FROM {AFTER} AS a FULL JOIN {BEFORE} AS b USING (order_id, line_no)
        LEFT JOIN (
            SELECT order_id, line_no, min_by(old_discount_ghs, raised_on) AS old_discount_ghs,
                   max_by(correct_discount_ghs, raised_on) AS correct_discount_ghs
            FROM {TABLES}.corrections GROUP BY ALL) AS c USING (order_id, line_no)""").first()
    print(f"{lines.lines:,} order lines, {lines.changed:,} with another discount than before.")
    print(f"{lines.as_recorded:,} of them match the old and the new discount in the table "
          f"`corrections`. {lines.other_changes:,} lines changed in any other way.\n")
    print(f"{'GHS, all statuses':<48}{'before':>20}{'after':>20}{'difference':>18}")
    show("discounts on all order lines", lines.discount_before, lines.discount_after)
    show("net amount of all order lines", lines.net_before, lines.net_after)

    spark.sql(f"SELECT * FROM {BEFORE}").createOrReplaceTempView("lines_before")
    windows = time_windows(spark.table(f"{TABLES}.promotions").collect())
    before, after = [
        {(row.promo_code, row.scope): row for row in
         measure_promotions(spark, windows, f"{TABLES}.events", order_lines).collect()}
        for order_lines in ("lines_before", AFTER)]
    changed = sorted(key for key in after if before[key] != after[key])
    print(f"\n{len(changed)} of {len(after)} promotion results change:")
    for promo_code, scope in changed:
        for measure in MEASURES:
            show(f"{promo_code}, {scope}: {measure}", before[promo_code, scope][measure],
                 after[promo_code, scope][measure])


if __name__ == "__main__":
    main()
