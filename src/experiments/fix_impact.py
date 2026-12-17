"""Undo one fix at a time, and measure how the results of the promotions change.

Run through `python run.py fix-impact`, after a full rebuild. Nothing is written: each
variant is a temporary view of the clean tables with one problem put back. The numbers rank
the findings in docs/data_findings.md.
"""

from textwrap import fill

from pyspark.sql import SparkSession

from pipeline import extract, transform
from pipeline.config import RAW_FOLDER, Scope
from pipeline.contracts import ORDERS
from pipeline.promotions import LARGE_QUANTITY, measure_promotions, time_windows

CLEAN = "lake.kk"
OLDER_NOVEMBER_EXPORT = "export_date=2025-12-02"
NEW_PLATFORM_DAY = "2025-07-13"  # the first day with the new action names (F-02)
EVENTS, ORDER_LINES = f"{CLEAN}.events", f"{CLEAN}.order_lines"
# Each variant: the finding, the table that changes, and its rows with the problem put back.
VARIANTS = {
    "F-01 November orders counted twice": ("order_lines", f"""
        SELECT * FROM {ORDER_LINES} UNION ALL SELECT * FROM older_november"""),
    "F-02 new action names not recognised": ("events", f"""
        SELECT * EXCEPT (event_type), CASE
            WHEN event_ts >= DATE'{NEW_PLATFORM_DAY}' AND event_type IN ('view', 'add_to_cart')
            THEN 'unknown' ELSE event_type END AS event_type FROM {EVENTS}"""),
    "F-03 app orders one hour late": ("order_lines", f"""
        SELECT * EXCEPT (ordered_at), CASE
            WHEN channel = 'app' AND to_date(exported_at) BETWEEN
                '{transform.FIRST_LATE_EXPORT}' AND '{transform.LAST_LATE_EXPORT}'
            THEN ordered_at + INTERVAL 1 HOUR ELSE ordered_at END AS ordered_at
        FROM {ORDER_LINES}"""),
    "F-04 large account counted as a shopper": ("order_lines", f"""
        SELECT * EXCEPT (quantity), least(quantity, {LARGE_QUANTITY - 1}) AS quantity
        FROM {ORDER_LINES}"""),
    "F-05 Finance's corrections not applied": ("order_lines", f"""
        SELECT * FROM {ORDER_LINES} VERSION AS OF 'before_corrections'"""),
    "F-08 resent events counted twice": ("events", f"""
        SELECT * FROM {EVENTS} UNION ALL SELECT e.* FROM {EVENTS} AS e
        LEFT SEMI JOIN {CLEAN}.quarantine AS q
        ON e.event_id = q.row_key AND q.reason = '{transform.RESENT_COPY}'"""),
    "F-13 free gifts counted as orders": ("order_lines", f"""
        SELECT * EXCEPT (is_gift), false AS is_gift FROM {ORDER_LINES}"""),
}
NOTICEABLE_PERCENT = 1


def older_november_lines(spark):
    """Clean the export that the newer one replaced, as if it had arrived alone."""
    files = [file for file in extract.find_files(RAW_FOLDER / "history", ORDERS)
             if OLDER_NOVEMBER_EXPORT in file.path]
    products = extract.read_products(spark, RAW_FOLDER / "history")
    raw = extract.read_version(spark, files, ORDERS, files[0].version)
    lines = transform.clean_order_lines(raw, products, Scope.full()).kept
    return lines.select(*spark.table(ORDER_LINES).columns)


def results_of(spark, events, order_lines):
    """Return the two results of every promotion, with money and counts as plain numbers."""
    windows = time_windows(spark.table(f"{CLEAN}.promotions").collect())
    results = measure_promotions(spark, windows, events, order_lines).toPandas()
    results = results.set_index(["promo_code", "scope"]).sort_index().astype(float)
    results["extra"] = results["net_revenue_ghs"] - results["ordinary_net_revenue_ghs"]
    results["times"] = results["net_revenue_ghs"] / results["ordinary_net_revenue_ghs"]
    results["view_times"] = results["views"] / results["ordinary_views"]
    return results


def list_changed(name, broken, right):
    """Name the promotions behind the first column of the table, with the change of each one."""
    change = 100 * (broken["times"] / right["times"] - 1).xs("category", level="scope")
    changed = change[change.abs() > NOTICEABLE_PERCENT]
    if not changed.empty:
        text = ", ".join(f"{code} {percent:+.1f}%" for code, percent in changed.items())
        print(fill(f"{name}: {text}", width=100, subsequent_indent="  "))


def show(name, broken, right):
    """Print how many promotions change, and by how much at most.

    A promotion can also lose its result: without any view, there is nothing to divide.
    """
    cells = []
    for measure in ("times", "view_times"):
        change = 100 * (broken[measure] / right[measure] - 1).xs("category", level="scope")
        cells.append(((change.abs() > NOTICEABLE_PERCENT) | change.isna()).sum())
        cells.append(change.loc[change.abs().idxmax()])
    own, shop = (broken["extra"].xs(scope, level="scope") for scope in ("category", "shop"))
    right_own, right_shop = (right["extra"].xs(scope, level="scope")
                             for scope in ("category", "shop"))
    flipped = ((shop > 0) != (right_shop > 0)).sum()
    print(f"{name:<42}{cells[0]:>8}{cells[1]:>+10.1f}{cells[2]:>8}{cells[3]:>+10.1f}"
          f"{(own.sum() - right_own.sum()) / 1e6:>+12.2f}{flipped:>9}", flush=True)


def main():
    spark = (SparkSession.builder.appName("fix_impact")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    older_november_lines(spark).createOrReplaceTempView("older_november")
    right = results_of(spark, EVENTS, ORDER_LINES)
    promotions = len(right.xs("category", level="scope"))
    print(f"{promotions} promotions, in their own category unless the column says 'shop'.")
    print("'times' is the result divided by an ordinary day. A promotion counts as changed above "
          f"{NOTICEABLE_PERCENT}%,\nor when nothing is left to divide. 'most %' leaves those out.")
    print(f"Extra revenue of all promotions with every fix: GHS "
          f"{right['extra'].xs('category', level='scope').sum() / 1e6:,.2f} million.\n")
    print(f"{'':<42}{'revenue, times':>18}{'views, times':>18}{'extra GHS':>12}{'shop':>9}")
    print(f"{'problem put back':<42}{'changed':>8}{'most %':>10}{'changed':>8}{'most %':>10}"
          f"{'million':>12}{'flipped':>9}")
    results = {}
    for name, (table, rows) in VARIANTS.items():
        spark.sql(rows).createOrReplaceTempView("broken")
        results[name] = results_of(spark, "broken" if table == "events" else EVENTS,
                                   "broken" if table == "order_lines" else ORDER_LINES)
        show(name, results[name], right)
    print("\n'shop flipped' counts promotions that move across an ordinary day's revenue of the "
          "whole shop,\nso that a loss looks like a gain, or a gain like a loss.\n")
    print("The promotions whose revenue changes, and by how much:")
    for name, broken in results.items():
        list_changed(name, broken, right)


if __name__ == "__main__":
    main()
