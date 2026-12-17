"""Find out which ordinary days a promotion should be compared with.

Run through `python run.py comparison-trial`. The main test is a placebo test: it looks at
hours in which no promotion ran, predicts them with each method, and measures the error. The
method with the smallest error gives the fairest comparison.

This is not the pipeline and does not import it, so some of its constants are written here a
second time. It applies only the fixes that change these figures (F-01, F-02, F-03, F-08 and
F-13 in data_findings.md). Finance's corrections are not applied.
"""

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW = "/home/jovyan/data/history"
FIRST_DAY, LAST_DAY = pd.Timestamp("2024-10-01"), pd.Timestamp("2026-09-30")
EVENT_COLUMNS = ("event_id STRING, customer_id BIGINT, product_id INT, event_type STRING, "
                 "event_ts TIMESTAMP, order_id STRING")
ORDER_COLUMNS = ("order_id STRING, line_no INT, product_id INT, quantity INT, "
                 "unit_price_ghs DECIMAL(12,2), discount_ghs DECIMAL(12,2), promo_code STRING, "
                 "order_ts TIMESTAMP, channel STRING, status STRING, exported_at TIMESTAMP")
FIRST_LATE_EXPORT, LAST_LATE_EXPORT = "2025-04-02", "2026-05-02"  # F-03
LARGE_QUANTITY = 20  # only the large account buys this many units on one line (F-04)
SILENT_DAYS = {pd.Timestamp("2025-07-12"), pd.Timestamp("2025-07-13")}

RESENT_FILE = "resend"  # part of the name of every file that was sent twice (F-08)
GIFT_CODE = "FREEGIFT"  # marks a free item, not a promotion (F-13)
DECEMBER = 12
NEAR_DECEMBER = ("11-15", "01-15")  # from 15 November, until 15 January
COMPARABLE_DAYS = 4
MAX_WEEKS_AWAY = 8
PLACEBO_DAYS_AROUND = 21  # place the pretended sales up to this many days from a real one
SHOP = "ALL"  # the calendar's own name for "every category"
MEASURES = {"views": "views", "order lines": "lines", "revenue": "net"}


def read_hourly_totals(spark):
    """Return one row per hour and category, with views, order lines and net revenue."""
    products = F.broadcast(spark.read.schema("product_id INT, category STRING")
                           .parquet(f"file://{RAW}/reference/products.parquet"))
    events = (spark.read.schema(EVENT_COLUMNS).option("recursiveFileLookup", "true")
              .parquet(f"file://{RAW}/clickstream")
              .where(~F.col("_metadata.file_path").contains(RESENT_FILE)))
    buyers = (events.where("event_type = 'purchase'")
              .groupBy("order_id").agg(F.min("customer_id").alias("customer_id")))
    newest = (
        spark.read.schema(ORDER_COLUMNS).option("recursiveFileLookup", "true")
        .parquet(f"file://{RAW}/orders")
        .withColumn("export", F.regexp_extract("_metadata.file_path", "export_date=([^/]+)", 1))
        .groupBy("order_id", "line_no").agg(F.max_by(F.struct(
            "product_id", "quantity", "unit_price_ghs", "discount_ghs", "promo_code", "order_ts",
            "channel", "status", "export"), "exported_at").alias("line"))
        .select("order_id", "line.*"))
    is_late = (F.col("channel") == "app") & F.col("export").between(FIRST_LATE_EXPORT,
                                                                    LAST_LATE_EXPORT)
    lines = (
        newest.withColumn("ordered_at", F.when(is_late, F.expr("order_ts - INTERVAL 1 HOUR"))
                          .otherwise(F.col("order_ts")))
        .withColumn("net", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
        .join(products, "product_id").join(buyers, "order_id").cache())
    large_buyers = [row.customer_id for row in lines.where(F.col("quantity") >= LARGE_QUANTITY)
                    .select("customer_id").distinct().collect()]
    is_large = F.col("customer_id").isin(large_buyers)
    sold = lines.where(f"status <> 'cancelled' AND coalesce(promo_code, '') <> '{GIFT_CODE}'")
    sales = sold.groupBy(F.date_trunc("hour", "ordered_at").alias("hour"), "category").agg(
        F.count_if(~is_large).alias("lines"),
        F.sum(F.when(~is_large, F.col("net"))).cast("double").alias("net"))
    views = (events.where("event_type IN ('view', 'page_view')").join(products, "product_id")
             .groupBy(F.date_trunc("hour", "event_ts").alias("hour"), "category")
             .agg(F.count("*").alias("views")))
    return sales.join(views, ["hour", "category"], "full").toPandas()


def arrange(hourly):
    """Return {measure: {category: table of days by hours}}, with every hour present."""
    days = pd.date_range(FIRST_DAY, LAST_DAY)
    hourly = hourly.assign(day=hourly["hour"].dt.normalize(), hour=hourly["hour"].dt.hour)
    totals = {}
    for measure in MEASURES.values():
        totals[measure] = {
            category: part.pivot(index="day", columns="hour", values=measure)
            .reindex(index=days, columns=range(24)).fillna(0)
            for category, part in hourly.groupby("category")}
        totals[measure][SHOP] = sum(totals[measure].values())
    return totals


def read_promotions():
    calendar = pd.read_csv(f"{RAW}/reference/promotions.csv",
                           parse_dates=["starts_at_local", "ends_at_local"])
    calendar["day"] = calendar["starts_at_local"].dt.normalize()
    first_hour = calendar["starts_at_local"].dt.hour
    length = (calendar["ends_at_local"] - calendar["starts_at_local"]).dt.total_seconds() / 3600
    calendar["hours"] = [list(range(start, start + int(hours)))
                         for start, hours in zip(first_hour, length)]
    return calendar[["promo_code", "category", "day", "hours"]]


class OrdinaryDays:
    """The days without a promotion, and the ways to choose among them."""

    def __init__(self, promotions):
        excluded = set(promotions["day"]) | SILENT_DAYS
        self.days = [day for day in pd.date_range(FIRST_DAY, LAST_DAY) if day not in excluded]
        self.lookup = set(self.days)
        self.methods = {
            "A. the day before": self.day_before,
            "B. same weekday, 2 weeks each side": self.two_weeks_each_side,
            "B. same weekday, 4 nearest in season": self.nearest_in_season,
            "C. all ordinary days": lambda day: self.days,
        }

    def weeks_from(self, day, weeks):
        days = (day + pd.Timedelta(weeks=week) for week in weeks)
        return [other for other in days if other in self.lookup]

    def day_before(self, day):
        before = day - pd.Timedelta(days=1)
        return [before] if before in self.lookup else []

    def two_weeks_each_side(self, day):
        return self.weeks_from(day, [-2, -1, 1, 2])

    def nearest_in_season(self, day):
        """December is compared only with December, and other months only with each other."""
        nearest_first = [sign * week for week in range(1, MAX_WEEKS_AWAY + 1) for sign in (-1, 1)]
        same_season = [other for other in self.weeks_from(day, nearest_first)
                       if (other.month == DECEMBER) == (day.month == DECEMBER)]
        return same_season[:COMPARABLE_DAYS]


def placebo_test(totals, promotions, ordinary):
    """Predict hours without a promotion, and return one row per prediction."""
    two_hour_sales = promotions[promotions["category"] != SHOP]
    windows = {(promotion.day + pd.Timedelta(days=shift), promotion.category,
                tuple(promotion.hours))
               for promotion in two_hour_sales.itertuples()
               for shift in range(-PLACEBO_DAYS_AROUND, PLACEBO_DAYS_AROUND + 1)}
    measures = {name: (measure, False) for name, measure in MEASURES.items()}
    measures["revenue, whole shop"] = ("net", True)
    rows = []
    for day, category, hours in sorted(windows):
        if day not in ordinary.lookup:
            continue
        for method, choose in ordinary.methods.items():
            others = choose(day)
            if not others:
                continue
            for name, (measure, whole_shop) in measures.items():
                by_day = totals[measure][SHOP if whole_shop else category][list(hours)]
                rows.append({
                    "day": day, "method": method, "measure": name,
                    "actual": by_day.loc[day].sum(),
                    "predicted": by_day.loc[others].sum(axis=1).mean()})
    results = pd.DataFrame(rows)
    # An error in percent needs an actual value, so periods with nothing sold are left out.
    empty = results[results["actual"] <= 0].groupby(["method", "measure"]).size()
    print(f"\nPeriods left out of the placebo test because nothing happened in them: {empty.sum()}")
    if len(empty):
        print(empty.to_string())
    results = results[results["actual"] > 0]
    results["error"] = 100 * (results["predicted"] / results["actual"] - 1).abs()
    return results


def print_placebo_test(results):
    month_day = results["day"].dt.strftime("%m-%d")
    near_december = (month_day >= NEAR_DECEMBER[0]) | (month_day <= NEAR_DECEMBER[1])
    for title, part in {"all dates": results,
                        "15 November to 15 January only": results[near_december]}.items():
        print(f"\n--- middle error in percent, {title}")
        table = part.pivot_table(index="method", columns="measure", values="error",
                                 aggfunc="median").round(1)
        table.insert(0, "tests", part[part["measure"] == "views"].groupby("method").size())
        print(table.rename_axis(index=None, columns=None).to_string())


def compare(totals, measure, category, day, hours, others):
    """Return the total inside the hours, and the mean of the same hours on other days."""
    by_day = totals[measure][category][hours]
    return by_day.loc[day].sum(), by_day.loc[others].sum(axis=1).mean()


def percent_of_ordinary(pairs):
    actual, normal = zip(*pairs)
    return f"{100 * sum(actual) / sum(normal):,.0f}"


def print_patterns(totals, ordinary):
    print("\n--- ordinary days: views by weekday, 100 = average")
    views = totals["views"][SHOP].loc[ordinary.days].sum(axis=1)
    weekday = (100 * views.groupby(views.index.dayofweek).mean() / views.mean()).round()
    names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    print("  ".join(f"{name} {value:.0f}" for name, value in zip(names, weekday)))
    print("\n--- ordinary days: views and order lines per day, in chosen months")
    for month in ["2024-10", "2024-11", "2024-12", "2025-01", "2025-11", "2025-12", "2026-01",
                  "2026-09"]:
        lines = totals["lines"][SHOP].loc[ordinary.days].sum(axis=1)
        in_month = views.index.strftime("%Y-%m") == month
        print(f"{month}  {views[in_month].mean():>9,.0f} {lines[in_month].mean():>7,.0f}")


def print_surroundings(totals, promotions, ordinary):
    """Do sales take purchases from the hours, days or categories around them?"""
    sales = list(promotions[promotions["category"] != SHOP].itertuples())
    print("\n--- two-hour sales, as percent of comparable ordinary days")
    for name, measure in MEASURES.items():
        own, rest, beside, same_day, days_after = [], [], [], [], []
        for sale in sales:
            others = ordinary.nearest_in_season(sale.day)
            in_category = compare(totals, measure, sale.category, sale.day, sale.hours, others)
            in_shop = compare(totals, measure, SHOP, sale.day, sale.hours, others)
            own.append(in_category)
            rest.append((in_shop[0] - in_category[0], in_shop[1] - in_category[1]))
            near_hours = [sale.hours[0] - 1, sale.hours[-1] + 1]
            beside.append(compare(totals, measure, sale.category, sale.day, near_hours, others))
            other_hours = [hour for hour in range(24) if hour not in near_hours + sale.hours]
            same_day.append(compare(totals, measure, sale.category, sale.day, other_hours, others))
            for shift in (1, 2, 3):
                later = sale.day + pd.Timedelta(days=shift)
                if later in ordinary.lookup:
                    days_after.append(compare(totals, measure, sale.category, later,
                                              list(range(24)), ordinary.nearest_in_season(later)))
        print(f"{name:<12} own category {percent_of_ordinary(own):>6}   other categories "
              f"{percent_of_ordinary(rest):>4}")
        print(f"{'':<12} own category, before and after: the hour on each side "
              f"{percent_of_ordinary(beside)}, "
              f"the rest of the day {percent_of_ordinary(same_day)}, "
              f"the next 3 days {percent_of_ordinary(days_after)}")


def print_results_by_category(totals, promotions, ordinary):
    rows = []
    for sale in promotions.itertuples():
        others = ordinary.nearest_in_season(sale.day)
        for scope, category in (("own", sale.category), ("shop", SHOP)):
            actual, normal = compare(totals, "net", category, sale.day, sale.hours, others)
            rows.append({"category": sale.category, "promo_code": sale.promo_code, "scope": scope,
                         "extra": actual - normal, "times": actual / normal})
    results = pd.DataFrame(rows)
    print("\n--- revenue compared with ordinary days, by category of the sale (ALL = Black Friday)")
    print(f"{'':<24}{'sales':>6}{'own category':>15}{'whole shop':>15}{'shop below':>12}"
          f"{'middle sale,':>14}")
    print(f"{'':<24}{'':>6}{'extra GHS':>15}{'extra GHS':>15}{'ordinary':>12}"
          f"{'shop, times':>14}")
    for category, part in results.groupby("category"):
        own, shop = (part[part["scope"] == scope] for scope in ("own", "shop"))
        print(f"{category:<24}{len(own):>6}{own['extra'].sum():>15,.0f}"
              f"{shop['extra'].sum():>15,.0f}"
              f"{(shop['extra'] < 0).sum():>12}{shop['times'].median():>14.2f}")

    print("\n--- Black Friday revenue, in times an ordinary day, by method")
    for sale in promotions[promotions["category"] == SHOP].itertuples():
        for method in [name for name in ordinary.methods if name.startswith("B.")]:
            others = ordinary.methods[method](sale.day)
            actual, normal = compare(totals, "net", SHOP, sale.day, sale.hours, others)
            days = ", ".join(f"{day:%d %b}" for day in sorted(others))
            print(f"{sale.promo_code}  {method:<38}{actual / normal:5.2f}   ({days})")


def main():
    spark = (SparkSession.builder.appName("comparison_trial")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    totals = arrange(read_hourly_totals(spark))
    spark.stop()
    promotions = read_promotions()
    ordinary = OrdinaryDays(promotions)
    print("Revenue is the full price minus the discount, in GHS. Order lines and revenue leave out")
    print("cancelled lines, free gifts and the one large account.")
    print_patterns(totals, ordinary)
    print_placebo_test(placebo_test(totals, promotions, ordinary))
    print("\n--- comparable days found per promotion")
    found = promotions["day"].map(lambda day: len(ordinary.nearest_in_season(day)))
    for days, count in found.value_counts().items():
        print(f"{days} days: {count} promotions")
    print_surroundings(totals, promotions, ordinary)
    print_results_by_category(totals, promotions, ordinary)


if __name__ == "__main__":
    main()
