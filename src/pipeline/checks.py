"""The rules that must hold before new rows are shown to readers.

Each rule is the SQL of a row that breaks it. These checks read what was really written.
"""

from pyspark.sql import functions as F

from pipeline.config import PERIOD_END, PERIOD_START
from pipeline.promotions import EVERY_CATEGORY

MAX_CLOCK_GAP_SECONDS = 60  # an order is recorded 5 to 59 seconds after its purchase (F-03)
# The deepest discount in the calendar is 40%, so no real price is below 60% of the catalogue
# price. A price under half of it, or above it, is probably in another unit. Gifts cost 0.
LEAST_SHARE_OF_LIST_PRICE = "0.5BD"
DISCOUNT_ROUNDING_GHS = "0.01BD"

EVENT_RULES = {
    "every action has a known name":
        "event_type NOT IN ('view', 'add_to_cart', 'search', 'wishlist', 'purchase')",
    "every event except a search has a product and a price":
        "event_type <> 'search' AND (product_id IS NULL OR price_ghs IS NULL)",
    "every product of an event is in the catalogue":
        "product_id IS NOT NULL AND category IS NULL",
    "every event price is between 0 and the list price":
        "price_ghs < 0 OR price_ghs > list_price_ghs",
    "every paid price is near the catalogue price":
        f"price_ghs > 0 AND price_ghs < list_price_ghs * {LEAST_SHARE_OF_LIST_PRICE}",
    "every purchase names its order":
        "event_type = 'purchase' AND order_id IS NULL",
    "every event is inside the two years":
        f"event_ts < DATE'{PERIOD_START}' OR event_ts >= DATE'{PERIOD_END}'",
}
ORDER_LINE_RULES = {
    "every quantity is at least 1":
        "quantity < 1",
    "only gifts are free, and no price is negative":
        "unit_price_ghs < 0 OR (unit_price_ghs = 0) <> is_gift",
    "every paid price is near the catalogue price":
        "unit_price_ghs > 0 AND NOT unit_price_ghs BETWEEN "
        f"list_price_ghs * {LEAST_SHARE_OF_LIST_PRICE} AND list_price_ghs",
    "every discount is between 0 and the full price":
        "discount_ghs < 0 OR discount_ghs > quantity * unit_price_ghs",
    "every discount is the promised one, or Finance's":
        "correction_reason IS NULL AND abs(discount_ghs - quantity * unit_price_ghs "
        f"* coalesce(discount_pct, 0) / 100) > {DISCOUNT_ROUNDING_GHS}",
    "every net amount is the full price minus the discount":
        "net_amount_ghs <> quantity * unit_price_ghs - discount_ghs",
    "every status is known":
        "status NOT IN ('pending', 'delivered', 'returned', 'cancelled')",
    "every channel is known":
        "channel NOT IN ('app', 'web', 'whatsapp')",
    "every promotion code is in the calendar":
        "promo_code IS NOT NULL AND discount_pct IS NULL",
    "every order is inside the two years":
        f"ordered_at < DATE'{PERIOD_START}' OR ordered_at >= DATE'{PERIOD_END}'",
}


def count_problems(rows, rules):
    """Count the rows that break each rule, in one pass over the rows."""
    return rows.agg(*[F.count_if(F.expr(rule)).alias(name)
                      for name, rule in rules.items()]).first().asDict()


def count_repeated_keys(rows, *key):
    return rows.groupBy(*key).count().where("count > 1").count()


def count_rows_with_an_empty_value(rows):
    """Count rows of a small file that lack a value. Every column of those files is required.

    Without this check, the run would only stop when it replaces the table, and the tables
    before it would already be published.
    """
    empty = [f"coalesce(trim(CAST({column} AS STRING)), '') = ''" for column in rows.columns]
    return rows.where(" OR ".join(empty)).count()


def count_bad_promotions(promotions, products):
    """Count promotions that end before they start, or name an unknown category or product.

    A misspelled category matches no sale, so the promotion would seem to have sold nothing.
    """
    categories = products.selectExpr("category AS known_category").distinct()
    heroes = products.selectExpr("product_id AS known_product")
    return (promotions
            .join(categories, promotions.category == F.col("known_category"), "left")
            .join(heroes, promotions.hero_product_id == F.col("known_product"), "left")
            .where(f"ends_at <= starts_at OR known_product IS NULL "
                   f"OR (known_category IS NULL AND category <> '{EVERY_CATEGORY}')").count())


def problems_in_events(events, products):
    prices = F.broadcast(products.select("product_id", "list_price_ghs"))
    return count_problems(events.join(prices, "product_id", "left"), EVENT_RULES)


def problems_in_order_lines(order_lines, promotions, products):
    promised = F.broadcast(promotions.select("promo_code", "discount_pct"))
    prices = F.broadcast(products.select("product_id", "list_price_ghs"))
    return count_problems(order_lines.join(promised, "promo_code", "left")
                          .join(prices, "product_id", "left"), ORDER_LINE_RULES)


def check_events(spark, log, stage, events, products, condition):
    """Check the events that were written for the run's months."""
    written = spark.table(events).where(condition)
    for rule, problems in problems_in_events(written, products).items():
        log.check(stage, rule, problems)
    totals = written.agg(F.count("*").alias("rows"),
                         F.count_distinct("event_id").alias("ids")).first()
    log.check(stage, "no event is repeated", totals.rows - totals.ids)


def check_order_lines(spark, log, stage, order_lines, promotions, products):
    """Check all order lines, because a correction can change a line of any month."""
    written = spark.table(order_lines)
    for rule, problems in problems_in_order_lines(written, promotions, products).items():
        log.check(stage, rule, problems)
    log.check(stage, "no order line is repeated",
              count_repeated_keys(written, "order_id", "line_no"))
    # Comparing one number per line is three times as fast as comparing the four values.
    facts = F.xxhash64("ordered_at", "customer_id", "channel", "city")
    orders = written.groupBy("order_id").agg(F.min(facts).alias("least"),
                                             F.max(facts).alias("most"))
    log.check(stage, "one order has one time, buyer, channel and city",
              orders.where("least <> most").count())


def check_purchases_match_orders(spark, log, stage, events, order_lines, scope):
    """The storefront and the order system must tell the same story, at the same time.

    This catches another clock that runs late (F-03), and events or orders that are missing.
    """
    def nearby(column):
        """Include the last minute before a month and the first one after it."""
        margin = f"INTERVAL {MAX_CLOCK_GAP_SECONDS} SECONDS"
        return "true" if scope.is_full else (
            f"{column} >= TIMESTAMP'{scope.first_day}' - {margin} "
            f"AND {column} < TIMESTAMP'{scope.day_after_last}' + {margin}")

    problems = spark.sql(f"""
        WITH purchases AS (
            SELECT order_id, count(*) AS bought, min(event_ts) AS first_at, max(event_ts) AS last_at
            FROM {events} WHERE event_type = 'purchase' AND {nearby('event_ts')}
            GROUP BY order_id),
        orders AS (
            SELECT order_id, count(*) AS ordered, min(ordered_at) AS ordered_at
            FROM {order_lines} WHERE {nearby('ordered_at')} GROUP BY order_id)
        SELECT count_if(bought IS DISTINCT FROM ordered) AS counts_differ,
               count_if(greatest(abs(timestampdiff(SECOND, first_at, ordered_at)),
                                 abs(timestampdiff(SECOND, last_at, ordered_at)))
                        > {MAX_CLOCK_GAP_SECONDS}) AS times_differ
        FROM purchases FULL JOIN orders USING (order_id)
        WHERE {scope.condition('coalesce(ordered_at, first_at)')}""").first()
    log.check(stage, "every order has as many lines as purchase events", problems.counts_differ)
    log.check(stage, "every order is recorded within a minute of its purchase",
              problems.times_differ)


def count_changed_categories(spark, stored_products, products):
    """Count stored products that the new catalogue lacks, or puts in another category.

    The category is copied into past sales, so a change would rewrite history without a trace.
    """
    new = products.selectExpr("product_id", "category AS new_category")
    return (spark.table(stored_products).join(new, "product_id", "left")
            .where("new_category IS DISTINCT FROM category").count())
