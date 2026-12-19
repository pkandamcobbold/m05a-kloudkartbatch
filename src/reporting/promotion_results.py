"""Show what happened during every promotion, next to the same hours on ordinary days.

Run through `python run.py promotion-results`. Reads only the clean tables. The comparison is
explained in decisions/ADR-005-comparable-ordinary-days.md. The last two tables are about the
products that were not on sale.
"""

from pyspark.sql import SparkSession

from pipeline.config import NAMESPACES
from pipeline.load import require_tables
from pipeline.promotions import (EVERY_CATEGORY, LARGE_QUANTITY, WINDOW_COLUMNS,
                                 time_windows)

TABLES = NAMESPACES["history"]
MEASURES = {"views": "views", "cart_adds": "cart adds", "purchases": "purchases",
            "orders": "orders", "net_revenue_ghs": "net revenue, GHS"}
PROMOTION_WIDTH, ORDINARY_WIDTH = 15, 13
# What counts as a surge. Nothing depends on the exact limits: they only keep the list short.
SURGE_TIMES, SURGE_PURCHASES = 5, 100


def show_other_categories(spark):
    """Compare the rest of the shop with ordinary days: the whole shop minus the sale's category."""
    print("Products of the other categories during the sales, in % of the same hours on ordinary "
          "days.\nThe two Black Fridays are left out, because they cover every category.\n")
    print(f"{'half-year':<12}{'sales':>6}{'views':>8}{'purchases':>12}{'(number':>10}"
          f"{'ordinary)':>12}{'revenue':>10}")
    for row in spark.sql(f"""
            WITH rest AS (
                SELECT promo_code, shop.views - own.views AS views,
                       shop.ordinary_views - own.ordinary_views AS ordinary_views,
                       shop.purchases - own.purchases AS purchases,
                       shop.ordinary_purchases - own.ordinary_purchases AS ordinary_purchases,
                       shop.net_revenue_ghs - own.net_revenue_ghs AS revenue,
                       shop.ordinary_net_revenue_ghs - own.ordinary_net_revenue_ghs
                           AS ordinary_revenue
                FROM {TABLES}.promo_performance AS shop
                JOIN {TABLES}.promo_performance AS own USING (promo_code)
                WHERE shop.scope = 'shop' AND own.scope = 'category')
            SELECT concat(year(starts_at), IF(month(starts_at) <= 6, ' H1', ' H2')) AS half_year,
                   count(*) AS sales, 100 * sum(views) / sum(ordinary_views) AS views,
                   100 * sum(purchases) / sum(ordinary_purchases) AS purchases,
                   sum(purchases) AS number, sum(ordinary_purchases) AS ordinary,
                   100 * sum(revenue) / sum(ordinary_revenue) AS revenue
            FROM rest JOIN {TABLES}.promotions USING (promo_code)
            WHERE category <> '{EVERY_CATEGORY}'
            GROUP BY half_year ORDER BY half_year""").collect():
        print(f"{row.half_year:<12}{row.sales:>6}{row.views:>7.1f}%{row.purchases:>11.1f}%"
              f"{row.number:>10,}{row.ordinary:>12,.2f}{row.revenue:>9.1f}%")


def show_surges(spark):
    """List products outside the sale's category that sold far more than usual during it."""
    windows = time_windows(spark.table(f"{TABLES}.promotions").collect())
    spark.createDataFrame(windows, WINDOW_COLUMNS).where(
        "scope = 'category' AND category IS NOT NULL").createOrReplaceTempView("sale_windows")
    print(f"\nProducts of another category with at least {SURGE_PURCHASES} purchases during a sale,"
          f" and at least {SURGE_TIMES} times\nas many as usual. 'shop without' is the shop's "
          "revenue in % of an ordinary day, leaving out this product.\n")
    print(f"{'code':<10}{'product':<30}{'views':>9}{'ordinary':>10}"
          f"{'purchases':>11}{'ordinary':>10}"
          f"{'revenue, GHS':>14}{'shop':>7}{'shop without':>14}")
    days = ", ".join(f"DATE'{day}'" for day in sorted({window.day for window in windows}))
    for row in spark.sql(f"""
            WITH large_accounts AS (
                SELECT DISTINCT customer_id FROM {TABLES}.order_lines
                WHERE quantity >= {LARGE_QUANTITY}),
            actions AS (
                SELECT w.promo_code, e.product_id,
                       count_if(w.is_promotion AND event_type = 'view') AS views,
                       count_if(NOT w.is_promotion AND event_type = 'view')
                           / max(w.comparable_days) AS ordinary_views,
                       count_if(w.is_promotion AND event_type = 'purchase') AS purchases,
                       count_if(NOT w.is_promotion AND event_type = 'purchase')
                           / max(w.comparable_days) AS ordinary_purchases
                FROM {TABLES}.events AS e JOIN sale_windows AS w
                    ON w.day = to_date(e.event_ts) AND e.event_ts >= w.starts_at
                    AND e.event_ts < w.ends_at AND e.category <> w.category
                LEFT ANTI JOIN large_accounts AS large ON e.customer_id = large.customer_id
                WHERE e.price_ghs > 0 AND to_date(e.event_ts) IN ({days}) GROUP BY ALL),
            sales AS (
                SELECT w.promo_code, l.product_id,
                       sum(net_amount_ghs) FILTER (WHERE w.is_promotion) AS revenue,
                       coalesce(sum(net_amount_ghs) FILTER (WHERE NOT w.is_promotion), 0)
                           / max(w.comparable_days) AS ordinary_revenue
                FROM {TABLES}.order_lines AS l JOIN sale_windows AS w
                    ON w.day = to_date(l.ordered_at) AND l.ordered_at >= w.starts_at
                    AND l.ordered_at < w.ends_at AND l.category <> w.category
                LEFT ANTI JOIN large_accounts AS large ON l.customer_id = large.customer_id
                WHERE l.status <> 'cancelled' AND NOT l.is_gift GROUP BY ALL)
            SELECT a.*, p.product_name, s.revenue,
                   100 * r.net_revenue_ghs / r.ordinary_net_revenue_ghs AS shop,
                   100 * (r.net_revenue_ghs - s.revenue)
                       / (r.ordinary_net_revenue_ghs - s.ordinary_revenue) AS shop_without
            FROM actions AS a JOIN sales AS s USING (promo_code, product_id)
            JOIN {TABLES}.products AS p USING (product_id)
            JOIN {TABLES}.promo_performance AS r ON r.promo_code = a.promo_code AND r.scope = 'shop'
            WHERE a.purchases >= {SURGE_PURCHASES}
              AND a.purchases >= {SURGE_TIMES} * a.ordinary_purchases
            ORDER BY a.promo_code, a.purchases DESC""").collect():
        print(f"{row.promo_code:<10}{row.product_name:<30}"
              f"{row.views:>9,}{row.ordinary_views:>10,.0f}"
              f"{row.purchases:>11,}{row.ordinary_purchases:>10,.0f}{row.revenue:>14,.2f}"
              f"{row.shop:>6.0f}%{row.shop_without:>13.0f}%")


def main():
    spark = (SparkSession.builder.appName("promotion_results")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    require_tables(spark, TABLES)
    rows = spark.sql(f"""
        SELECT r.*, p.starts_at FROM {TABLES}.promo_performance AS r
        JOIN {TABLES}.promotions AS p USING (promo_code)
        ORDER BY r.scope, p.starts_at, promo_code""").collect()
    for scope, title in (("category", "In the promotion's own category"),
                         ("shop", "In the whole shop")):
        print(f"{title}. 'ordinary' is the mean of the same hours on 'days' ordinary days.\n")
        print(f"{'':<28}" + "".join(f"{name:>{PROMOTION_WIDTH + ORDINARY_WIDTH}}"
                                    for name in MEASURES.values()))
        print(f"{'code':<12}{'date':<12}{'days':>4}"
              + f"{'promotion':>{PROMOTION_WIDTH}}{'ordinary':>{ORDINARY_WIDTH}}" * len(MEASURES))
        for row in rows:
            if row.scope == scope:
                print(f"{row.promo_code:<12}{row.starts_at:%Y-%m-%d}  {row.comparable_days:>4}"
                      + "".join(f"{row[name]:>{PROMOTION_WIDTH},}"
                                f"{row[f'ordinary_{name}']:>{ORDINARY_WIDTH},}"
                                for name in MEASURES))
        print()
    show_other_categories(spark)
    show_surges(spark)


if __name__ == "__main__":
    main()
