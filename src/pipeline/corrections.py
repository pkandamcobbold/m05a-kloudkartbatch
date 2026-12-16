"""Stage 4: apply Finance's corrections to order lines, and keep what they changed (ADR-003)."""

from pyspark.sql import Window
from pyspark.sql import functions as F

REPEATED, UNMATCHED = "repeated correction", "no such order line"
LINE = ["order_id", "line_no"]
NOT_APPLIED = ("discount_ghs IS DISTINCT FROM correct "
               "OR correction_reason IS DISTINCT FROM latest_reason")
RAW_FILE = "corrections/finance_corrections.csv"


def lines_named_by(corrections, order_lines):
    """Return the few order lines that a correction names, as they are now.

    Every other step works on these, so the millions of order lines are read once.
    """
    named = F.broadcast(corrections.select(*LINE).distinct())
    return (order_lines.join(named, LINE, "left_semi")
            .select(*LINE, "ordered_at", "discount_ghs", "correction_reason").localCheckpoint())


def sort_corrections(raw, lines):
    """Split the raw corrections into usable ones, and ones left out with a reason."""
    identical = Window.partitionBy(*raw.columns).orderBy(F.lit(1))
    known_lines = lines.select(*LINE, F.lit(True).alias("is_known"))
    rows = (raw.withColumn("raw", F.struct("*"))
            .withColumn("copy", F.row_number().over(identical))
            .join(known_lines, LINE, "left")
            .withColumn("why_left_out", F.expr(f"CASE WHEN copy > 1 THEN '{REPEATED}' "
                                               f"WHEN is_known IS NULL THEN '{UNMATCHED}' END"))
            .localCheckpoint())
    left_out = rows.where("why_left_out IS NOT NULL").select(
        F.lit("corrections").alias("source"),
        F.expr("concat_ws('/', order_id, line_no, raised_on)").alias("row_key"),
        F.col("why_left_out").alias("reason"), F.lit(None).cast("date").alias("month"),
        F.to_json("raw").alias("original_row"), F.lit(RAW_FILE).alias("raw_file"))
    return rows.where("why_left_out IS NULL").select(*raw.columns), left_out


def add_stored(usable, stored_corrections):
    """Keep the corrections of earlier runs, also when Finance's new list leaves them out."""
    return usable.unionByName(stored_corrections.select(*usable.columns)).distinct()


def add_old_discounts(usable, lines, stored_corrections, in_scope):
    """Add the discount that each line had before each correction.

    Lines of the run's months have just been read again, so they show the exported discount.
    Other lines were corrected by an earlier run, which stored the discount it found.
    """
    stored = stored_corrections.groupBy(*LINE).agg(
        F.min_by("old_discount_ghs", "raised_on").alias("stored_discount"))
    lines = lines.select(*LINE, "discount_ghs", F.expr(in_scope).alias("in_scope"))
    exported = F.expr("CASE WHEN in_scope THEN discount_ghs "
                      "ELSE coalesce(stored_discount, discount_ghs) END")
    earlier = F.lag("correct_discount_ghs").over(Window.partitionBy(*LINE).orderBy("raised_on"))
    return (usable.join(lines, LINE).join(stored, LINE, "left")
            .withColumn("old_discount_ghs", F.coalesce(earlier, exported))
            .select(*LINE, "raised_on", "old_discount_ghs", "correct_discount_ghs", "reason")
            .localCheckpoint())


def latest_per_line(corrections):
    return corrections.groupBy(*LINE).agg(
        F.max_by("correct_discount_ghs", "raised_on").alias("correct"),
        F.max_by("reason", "raised_on").alias("latest_reason"))


def apply_corrections(spark, corrections, lines, order_lines):
    """Give every corrected line its latest discount and reason. Return how many lines changed.

    Only lines that are still wrong go into the update, so a month without a new correction
    keeps its files.
    """
    changes = (latest_per_line(corrections).join(lines, LINE)
               .where(NOT_APPLIED).select(*LINE, "correct", "latest_reason").localCheckpoint())
    count = changes.count()
    if count:
        changes.createOrReplaceTempView("changes")
        spark.sql(f"""MERGE INTO {order_lines} AS line USING changes
            ON line.order_id = changes.order_id AND line.line_no = changes.line_no
            WHEN MATCHED THEN UPDATE SET discount_ghs = changes.correct,
                correction_reason = changes.latest_reason,
                net_amount_ghs = line.quantity * line.unit_price_ghs - changes.correct""")
    return count


def count_not_applied(corrections, order_lines):
    return (latest_per_line(corrections)
            .join(lines_named_by(corrections, order_lines), LINE, "left")
            .where(NOT_APPLIED).count())


def count_wrongly_marked(corrections, order_lines):
    """Count the lines that give a reason, although Finance never corrected them."""
    return (order_lines.where("correction_reason IS NOT NULL")
            .join(F.broadcast(corrections), LINE, "left_anti").count())
