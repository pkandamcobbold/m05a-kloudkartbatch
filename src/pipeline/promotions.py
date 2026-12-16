"""Stage 5: compare every promotion with ordinary days (ADR-005)."""

from datetime import date, datetime, timedelta
from typing import NamedTuple

from pipeline.config import PERIOD_END, PERIOD_START

EVERY_CATEGORY = "ALL"  # the calendar's own name for it
COMPARABLE_DAYS = 4
MAX_WEEKS_AWAY = 8
DECEMBER = 12
NO_SHIFT = timedelta()  # the promotion itself
# Both sources are empty for 46 hours on these days, so they are not ordinary.
SILENT_DAYS = {date(2025, 7, 12), date(2025, 7, 13)}
LARGE_QUANTITY = 20  # only the large account buys this many units on one line (F-04)


class Window(NamedTuple):
    """The part of one day whose actions and sales count for one result of a promotion."""

    promo_code: str
    scope: str
    category: str | None  # empty means every category
    is_promotion: bool  # false on a comparable day
    comparable_days: int
    day: date
    starts_at: datetime
    ends_at: datetime


WINDOW_COLUMNS = """promo_code STRING, scope STRING, category STRING, is_promotion BOOLEAN,
    comparable_days INT, day DATE, starts_at TIMESTAMP, ends_at TIMESTAMP"""


def days_between(starts_at, ends_at):
    """Return the days a period touches. One that ends at midnight does not touch the next."""
    first, last = starts_at.date(), (ends_at - timedelta(microseconds=1)).date()
    return [first + timedelta(days=shift) for shift in range((last - first).days + 1)]


def ordinary_days(promotions):
    """Return every day of the two years without a promotion, except the silent ones."""
    every_day = {PERIOD_START + timedelta(days=shift)
                 for shift in range((PERIOD_END - PERIOD_START).days)}
    return every_day - SILENT_DAYS - {
        day for promotion in promotions
        for day in days_between(promotion.starts_at, promotion.ends_at)}


def shifts_to_comparable_days(days, ordinary):
    """Return how far away the nearest ordinary days of the same weekday and season are.

    Every day that the promotion touches must be ordinary after the shift. December is only
    compared with December, and other months only with each other.
    """
    nearest_first = [timedelta(weeks=sign * week)
                     for week in range(1, MAX_WEEKS_AWAY + 1) for sign in (-1, 1)]
    suitable = [shift for shift in nearest_first if all(
        day + shift in ordinary and ((day + shift).month == DECEMBER) == (day.month == DECEMBER)
        for day in days)]
    return suitable[:COMPARABLE_DAYS]


def time_windows(promotions):
    """List the hours to add up: those of each promotion, and the same on comparable days."""
    ordinary = ordinary_days(promotions)
    windows = []
    for promotion in promotions:
        others = shifts_to_comparable_days(
            days_between(promotion.starts_at, promotion.ends_at), ordinary)
        for scope in ("category", "shop"):
            whole_shop = scope == "shop" or promotion.category == EVERY_CATEGORY
            for shift in [NO_SHIFT, *others]:
                starts_at, ends_at = promotion.starts_at + shift, promotion.ends_at + shift
                windows += [Window(promotion.promo_code, scope,
                                   None if whole_shop else promotion.category,
                                   shift == NO_SHIFT, len(others), day, starts_at, ends_at)
                            for day in days_between(starts_at, ends_at)]
    return windows


def hours_of(window):
    """Return the start of every hour that a window touches on its own day."""
    midnight = datetime.combine(window.day, datetime.min.time())
    hours = [midnight + timedelta(hours=hour) for hour in range(24)]
    return [hour for hour in hours
            if hour < window.ends_at and hour + timedelta(hours=1) > window.starts_at]


def without_comparable_days(windows):
    """Return the promotions that no ordinary day can be compared with."""
    return {window.promo_code for window in windows if window.comparable_days == 0}


def measure_promotions(spark, windows, events, order_lines):
    """Return two results for every promotion, from the tables with these names."""
    spark.createDataFrame(windows, WINDOW_COLUMNS).createOrReplaceTempView("windows")
    # Naming the days lets Iceberg skip the files of all other days, about half of them.
    days = ", ".join(f"DATE'{day}'" for day in sorted({window.day for window in windows}))
    # Most promotions last two hours, so this leaves out most rows of the days that are read.
    hours = ", ".join(f"TIMESTAMP'{hour}'" for hour in sorted(
        {hour for window in windows for hour in hours_of(window)}))

    def in_window(table, time):
        return (f"w.day = to_date({table}.{time}) AND {table}.{time} >= w.starts_at "
                f"AND {table}.{time} < w.ends_at "
                f"AND (w.category IS NULL OR w.category = {table}.category)")

    def per_ordinary_day(total):
        return f"CAST(coalesce({total}, 0) / r.days AS DECIMAL(18,2))"

    return spark.sql(f"""
        WITH results AS (
            SELECT promo_code, scope, max(comparable_days) AS days FROM windows GROUP BY ALL),
        large_accounts AS (
            SELECT DISTINCT customer_id FROM {order_lines}
            WHERE quantity >= {LARGE_QUANTITY}),
        minutes AS (  -- promotions start and end on whole minutes, so nothing is lost
            SELECT /*+ BROADCAST(large) */ date_trunc('MINUTE', e.event_ts) AS minute, e.category,
                   count_if(e.event_type = 'view') AS views,
                   count_if(e.event_type = 'add_to_cart') AS cart_adds,
                   count_if(e.event_type = 'purchase') AS purchases
            FROM {events} AS e
            LEFT ANTI JOIN large_accounts AS large ON e.customer_id = large.customer_id
            WHERE e.price_ghs > 0  -- leaves out free gifts, and searches, which have no price
              AND lake.system.days(e.event_ts) IN ({days})
              AND date_trunc('HOUR', e.event_ts) IN ({hours})
            GROUP BY ALL),
        actions AS (
            SELECT /*+ BROADCAST(w) */ w.promo_code, w.scope,
                   sum(m.views) FILTER (WHERE w.is_promotion) AS views,
                   sum(m.views) FILTER (WHERE NOT w.is_promotion) AS other_views,
                   sum(m.cart_adds) FILTER (WHERE w.is_promotion) AS cart_adds,
                   sum(m.cart_adds) FILTER (WHERE NOT w.is_promotion) AS other_cart_adds,
                   sum(m.purchases) FILTER (WHERE w.is_promotion) AS purchases,
                   sum(m.purchases) FILTER (WHERE NOT w.is_promotion) AS other_purchases
            FROM minutes AS m JOIN windows AS w ON {in_window('m', 'minute')}
            GROUP BY ALL),
        lines AS (
            SELECT /*+ BROADCAST(w), BROADCAST(large) */ w.promo_code, w.scope, l.order_id,
                   l.net_amount_ghs, l.discount_ghs, l.promo_code IS NULL AS without_code,
                   large.customer_id IS NOT NULL AND w.is_promotion AS large_during,
                   large.customer_id IS NOT NULL AND NOT w.is_promotion AS large_other,
                   large.customer_id IS NULL AND w.is_promotion AS during,
                   large.customer_id IS NULL AND NOT w.is_promotion AS other
            FROM {order_lines} AS l
            JOIN windows AS w ON {in_window('l', 'ordered_at')}
            LEFT JOIN large_accounts AS large ON l.customer_id = large.customer_id
            WHERE l.status <> 'cancelled' AND NOT l.is_gift),
        sales AS (
            SELECT promo_code, scope,
                   count(DISTINCT order_id) FILTER (WHERE during) AS orders,
                   count(DISTINCT order_id) FILTER (WHERE other) AS other_orders,
                   sum(net_amount_ghs) FILTER (WHERE during) AS revenue,
                   sum(net_amount_ghs) FILTER (WHERE other) AS other_revenue,
                   sum(discount_ghs) FILTER (WHERE during) AS discount,
                   count_if(during AND without_code) AS without_code,
                   sum(net_amount_ghs) FILTER (WHERE large_during) AS large_revenue,
                   sum(net_amount_ghs) FILTER (WHERE large_other) AS other_large_revenue
            FROM lines GROUP BY ALL)
        SELECT promo_code, scope, r.days AS comparable_days,
               coalesce(views, 0) AS views,
               coalesce(cart_adds, 0) AS cart_adds,
               coalesce(purchases, 0) AS purchases,
               coalesce(orders, 0) AS orders,
               coalesce(revenue, 0) AS net_revenue_ghs,
               {per_ordinary_day('other_views')} AS ordinary_views,
               {per_ordinary_day('other_cart_adds')} AS ordinary_cart_adds,
               {per_ordinary_day('other_purchases')} AS ordinary_purchases,
               {per_ordinary_day('other_orders')} AS ordinary_orders,
               {per_ordinary_day('other_revenue')} AS ordinary_net_revenue_ghs,
               coalesce(discount, 0) AS discount_ghs,
               coalesce(without_code, 0) AS lines_without_code,
               coalesce(large_revenue, 0) AS large_account_revenue_ghs,
               {per_ordinary_day('other_large_revenue')} AS ordinary_large_account_revenue_ghs
        FROM results AS r
        LEFT JOIN actions USING (promo_code, scope)
        LEFT JOIN sales USING (promo_code, scope)""")
