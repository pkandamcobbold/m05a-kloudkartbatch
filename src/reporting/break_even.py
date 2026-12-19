"""For every promotion, work out how cheap the goods must be for it to pay for itself.

Run through `python run.py break-even`. Reads only the clean tables. docs/improvement.md
explains the idea and its limits.

A promotion earns more than an ordinary day when its extra revenue is larger than the cost
of the extra goods. The exports hold no costs, so the sum is turned around:

    break-even cost = extra revenue / extra goods at full price

If goods cost less than this share of their full price, the promotion paid. Finance knows
the real share.

The last table asks the same for the whole shop, because a promotion can gain in its own
category while the rest of the shop sells less.
"""

from decimal import Decimal

from pyspark.sql import SparkSession

from pipeline.config import NAMESPACES
from pipeline.load import require_tables
from pipeline.promotions import EVERY_CATEGORY, LARGE_QUANTITY

TABLES = NAMESPACES["history"]
# Shares of the full price that the goods might cost, to show how many promotions would pay.
POSSIBLE_COSTS = [Decimal(share) for share in ("0.5", "0.6", "0.7", "0.8", "0.9")]

# On ordinary days nothing is discounted, so their revenue is also their value at full price.
# "Hidden" discounts are those that shoppers may have had on lines without a code (F-06).
QUERY = f"""
WITH hidden AS (
    SELECT p.promo_code, sum(l.net_amount_ghs * p.discount_pct / 100) AS hidden_ghs
    FROM {TABLES}.order_lines AS l
    JOIN {TABLES}.promotions AS p
      ON l.ordered_at >= p.starts_at AND l.ordered_at < p.ends_at
     AND (p.category = '{EVERY_CATEGORY}' OR p.category = l.category)
    LEFT ANTI JOIN (SELECT DISTINCT customer_id FROM {TABLES}.order_lines
                    WHERE quantity >= {LARGE_QUANTITY}) AS large
      ON l.customer_id = large.customer_id
    WHERE l.promo_code IS NULL AND NOT l.is_gift AND l.status <> 'cancelled'
    GROUP BY p.promo_code),
results AS (
    SELECT p.promo_code, p.promo_name, p.category, p.discount_pct, p.starts_at,
           r.net_revenue_ghs AS revenue, r.ordinary_net_revenue_ghs AS ordinary,
           r.discount_ghs AS discount, coalesce(h.hidden_ghs, 0) AS hidden,
           s.net_revenue_ghs - s.ordinary_net_revenue_ghs AS shop_extra,
           s.discount_ghs AS shop_discount
    FROM {TABLES}.promotions AS p
    JOIN {TABLES}.promo_performance AS r ON r.promo_code = p.promo_code AND r.scope = 'category'
    JOIN {TABLES}.promo_performance AS s ON s.promo_code = p.promo_code AND s.scope = 'shop'
    LEFT JOIN hidden AS h ON h.promo_code = p.promo_code)
SELECT *, revenue - ordinary AS extra_revenue,
       revenue + discount - ordinary AS extra_goods,
       (revenue - ordinary) / nullif(revenue + discount - ordinary, 0) AS break_even,
       (revenue - hidden - ordinary) / nullif(revenue + discount - ordinary, 0) AS lowest
FROM results ORDER BY starts_at, promo_code"""


def describe(row):
    """Say what the two shares mean. A share below 0 means that even free goods lose money."""
    if row.extra_goods <= 0:
        return "sold no more than an ordinary day"
    if row.break_even <= 0:
        return "lost revenue"
    return f"{row.break_even:>6.0%}{max(row.lowest, 0):>9.0%}"


def count_paid(rows, cost, extra, discount, hidden_too):
    """Count the promotions whose extra revenue is larger than the cost of their extra goods.

    `extra` and `discount` name the columns of one category or of the whole shop. With
    `hidden_too`, shoppers on lines without a code are assumed to have had the discount.
    The revenue is compared with the cost, not turned into a share, because the whole shop
    can sell fewer goods than on an ordinary day.
    """
    paid = 0
    for row in rows:
        extra_goods = row[extra] + row[discount]
        revenue = row[extra] - (row.hidden if hidden_too else 0)
        paid += revenue > cost * extra_goods
    return paid


def main():
    spark = (SparkSession.builder.appName("break_even")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    require_tables(spark, TABLES)
    rows = spark.sql(QUERY).collect()
    print("Each promotion in its own category, compared with the same hours on ordinary days.")
    print("Money in thousands of GHS. 'Shop' is the extra revenue of the whole shop.")
    print("'Pays below' is the cost of goods, as a share of the full price, under which the")
    print("promotion earned more than an ordinary day. 'Or' is the same share if shoppers also")
    print("had the discount on the lines without a promotion code (F-06).\n")
    print(f"{'code':<12}{'date':<12}{'category':<23}{'off':>4}{'revenue':>10}{'ordinary':>10}"
          f"{'discount':>10}{'extra':>9}{'shop':>9}  {'pays below':>10}{'or':>6}")
    for row in rows:
        money = "".join(f"{value / 1000:>{width},.0f}" for value, width in [
            (row.revenue, 10), (row.ordinary, 10), (row.discount, 10), (row.extra_revenue, 9),
            (row.shop_extra, 9)])
        print(f"{row.promo_code:<12}{row.starts_at:%Y-%m-%d}  {row.category:<23}"
              f"{row.discount_pct:>3}%{money}  {describe(row)}")

    print(f"\n{'If goods cost this share of the full price':<52}"
          + "".join(f"{cost:>7.0%}" for cost in POSSIBLE_COSTS))
    for label, extra, discount, hidden_too in (
            ("own category: promotions that paid", "extra_revenue", "discount", False),
            ("  if lines without a code were cheaper too", "extra_revenue", "discount", True),
            ("whole shop: promotions that paid", "shop_extra", "shop_discount", False),
            ("  if lines without a code were cheaper too", "shop_extra", "shop_discount", True)):
        paid = [count_paid(rows, cost, extra, discount, hidden_too) for cost in POSSIBLE_COSTS]
        print(f"{label:<52}" + "".join(f"{count:>7}" for count in paid))
    print(f"\n{len(rows)} promotions, of which "
          f"{sum(row.extra_revenue > 0 for row in rows)} raised the revenue of their category and "
          f"{sum(row.shop_extra > 0 for row in rows)} that of the whole shop.")
    print(f"Together: GHS {sum(row.extra_revenue for row in rows):,.0f} extra revenue, after "
          f"GHS {sum(row.discount for row in rows):,.0f} of discounts.")


if __name__ == "__main__":
    main()
