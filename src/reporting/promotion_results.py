"""Show what happened during every promotion, next to the same hours on ordinary days.

Run through `python run.py promotion-results`. Reads only the clean tables. The comparison is
explained in decisions/ADR-005-comparable-ordinary-days.md.
"""

from pyspark.sql import SparkSession

TABLES = "lake.kk"
MEASURES = {"views": "views", "cart_adds": "cart adds", "purchases": "purchases",
            "orders": "orders", "net_revenue_ghs": "net revenue, GHS"}
PROMOTION_WIDTH, ORDINARY_WIDTH = 15, 13


def main():
    spark = (SparkSession.builder.appName("promotion_results")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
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


if __name__ == "__main__":
    main()
