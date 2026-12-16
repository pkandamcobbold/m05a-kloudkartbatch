"""Check every cleaning rule, and the corrections, on a few made-up rows.

Run through `python run.py test`.
"""

import tempfile
import unittest
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from pyspark.sql import SparkSession

from pipeline import checks, corrections, extract, promotions
from pipeline.config import PipelineError, Scope
from pipeline.contracts import CLICKSTREAM, CORRECTIONS, ORDERS, PRODUCTS, spark_schema
from pipeline.transform import clean_events, clean_order_lines

OLD_FILE = "clickstream/year=2024/month=11/part-00000.parquet"
NEW_FILE = "clickstream/ingest_date=2026-02-10/part-00000.parquet"
RESENT_FILE = "clickstream/ingest_date=2026-02-16/part-00001-resend.parquet"
FIRST_EXPORT = "orders/export_date=2025-12-02/part-00000.parquet"
SECOND_EXPORT = "orders/export_date=2026-01-05/part-00000.parquet"
PHONE = 1
EVERYTHING = Scope.full()


def moment(text):
    return datetime.fromisoformat(text)


class SparkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.appName("test_transform")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", 2)
                     .config("spark.eventLog.enabled", False).getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")


class CleaningTest(SparkTest):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.products = cls.spark.createDataFrame([{
            "product_id": PHONE, "product_name": "Phone", "category": "Electronics",
            "subcategory": "Phones", "brand": "Any", "list_price_ghs": Decimal("900.00"),
            "launched_on": moment("2024-01-01").date()}], spark_schema(PRODUCTS))

    def rows_of(self, source, version, defaults, changes):
        """Build raw rows from normal values and what each row changes about them."""
        columns = source.versions[version]
        empty = dict.fromkeys([*columns, "raw_file"])
        rows = [{**empty, **defaults, **change, "row_in_file": position}
                for position, change in enumerate(changes)]
        return self.spark.createDataFrame(
            rows, spark_schema(columns) + ", raw_file STRING, row_in_file BIGINT")

    def events(self, old=(), new=()):
        normal = {"event_id": "e1", "session_id": "s1", "customer_id": 7, "product_id": PHONE,
                  "event_type": "view", "event_ts": moment("2026-02-10 09:00"), "device": "web",
                  "city": "Accra", "referrer": "direct"}
        old_rows = self.rows_of(CLICKSTREAM, "old platform",
                                {**normal, "price_ghs": 12.5, "raw_file": OLD_FILE}, old)
        new_rows = self.rows_of(CLICKSTREAM, "new platform",
                                {**normal, "price_pesewas": 1250, "raw_file": NEW_FILE}, new)
        return old_rows.unionByName(new_rows, allowMissingColumns=True)

    def order_lines(self, *changes):
        normal = {"order_id": "o1", "line_no": 1, "customer_id": "C0000042", "product_id": PHONE,
                  "quantity": 2, "unit_price_ghs": Decimal("100.00"),
                  "discount_ghs": Decimal("30.00"), "order_ts": moment("2025-11-10 12:00"),
                  "channel": "web", "city": "Accra", "status": "pending",
                  "exported_at": moment("2025-12-02 02:00"), "raw_file": FIRST_EXPORT}
        return self.rows_of(ORDERS, "text ids", normal, changes)

    def clean_one_event(self, **versions):
        return clean_events(self.events(**versions), self.products, EVERYTHING).kept.first()

    def clean_one_line(self, **change):
        return clean_order_lines(self.order_lines(change), self.products, EVERYTHING).kept.first()

    def test_old_action_names_are_translated(self):
        for old_name, new_name in {"page_view": "view", "cart_add": "add_to_cart",
                                   "wishlist": "wishlist"}.items():
            event = self.clean_one_event(old=[{"event_type": old_name}])
            self.assertEqual(event.event_type, new_name)

    def test_both_platforms_give_prices_in_cedis(self):
        self.assertEqual(self.clean_one_event(old=[{}]).price_ghs, Decimal("12.50"))
        self.assertEqual(self.clean_one_event(new=[{}]).price_ghs, Decimal("12.50"))

    def test_guest_number_0_becomes_empty(self):
        self.assertIsNone(self.clean_one_event(new=[{"customer_id": 0}]).customer_id)
        self.assertEqual(self.clean_one_event(new=[{}]).customer_id, 7)

    def test_a_resent_event_is_kept_once(self):
        result = clean_events(self.events(new=[{"raw_file": RESENT_FILE}, {}]),
                              self.products, EVERYTHING)
        self.assertEqual([row.raw_file for row in result.kept.collect()], [NEW_FILE])
        left_out = [(row.row_key, row.reason, row.raw_file) for row in result.left_out.collect()]
        self.assertEqual(left_out, [("e1", "resent copy", RESENT_FILE)])

    def test_every_extra_copy_is_left_out(self):
        result = clean_events(self.events(new=[{}, {}, {"raw_file": RESENT_FILE}]),
                              self.products, EVERYTHING)
        self.assertEqual(result.kept.count(), 1)
        self.assertEqual(sorted(row.raw_file for row in result.left_out.collect()),
                         [NEW_FILE, RESENT_FILE])

    def test_events_outside_the_two_years_are_left_out(self):
        times = {"before": "2024-09-30 23:59:59", "first": "2024-10-01 00:00:00",
                 "last": "2026-09-30 23:59:59", "after": "2026-10-01 00:00:00"}
        result = clean_events(
            self.events(new=[{"event_id": name, "event_ts": moment(time)}
                             for name, time in times.items()]), self.products, EVERYTHING)
        self.assertEqual({row.event_id for row in result.kept.collect()}, {"first", "last"})
        self.assertEqual({(row.row_key, row.reason) for row in result.left_out.collect()},
                         {("before", "outside the two years"), ("after", "outside the two years")})

    def test_one_month_counts_the_rows_of_other_months(self):
        result = clean_events(
            self.events(new=[{"event_id": "january", "event_ts": moment("2026-01-31 23:59:59")},
                             {"event_id": "february"}]),
            self.products, Scope.one_month("2026-02"))
        self.assertEqual([row.event_id for row in result.kept.collect()], ["february"])
        counts = result.counts.get
        self.assertEqual((counts["rows_read"], counts["other_months"]), (2, 1))

    def test_the_newest_export_of_an_order_line_is_kept(self):
        result = clean_order_lines(self.order_lines(
            {}, {"status": "delivered", "exported_at": moment("2026-01-05 02:00"),
                 "raw_file": SECOND_EXPORT}), self.products, EVERYTHING)
        self.assertEqual([row.status for row in result.kept.collect()], ["delivered"])
        left_out = [(row.row_key, row.reason, row.raw_file) for row in result.left_out.collect()]
        self.assertEqual(left_out, [("o1/1", "older copy", FIRST_EXPORT)])

    def test_late_app_orders_move_back_one_hour(self):
        late, on_time = moment("2025-11-10 11:00"), moment("2025-11-10 12:00")
        export = "orders/export_date={}/part-00000.parquet"
        for channel, export_date, expected in [
                ("app", "2025-03-02", on_time), ("app", "2025-04-02", late),
                ("app", "2026-05-02", late), ("app", "2026-06-02", on_time),
                ("web", "2025-12-02", on_time)]:
            line = self.clean_one_line(channel=channel, raw_file=export.format(export_date))
            self.assertEqual(line.ordered_at, expected, f"{channel}, {export_date}")

    def test_customer_text_becomes_a_number(self):
        self.assertEqual(self.clean_one_line().customer_id, 42)
        self.assertEqual(self.clean_one_line(customer_id="42").customer_id, 42)

    def test_a_gift_is_marked_and_has_no_promotion_code(self):
        gift = self.clean_one_line(promo_code="FREEGIFT", unit_price_ghs=Decimal(0),
                                   discount_ghs=Decimal(0))
        self.assertEqual((gift.is_gift, gift.promo_code), (True, None))
        sale = self.clean_one_line(promo_code="FS2410A")
        self.assertEqual((sale.is_gift, sale.promo_code), (False, "FS2410A"))

    def test_net_amount_is_full_price_minus_discount(self):
        self.assertEqual(self.clean_one_line().net_amount_ghs, Decimal("170.00"))

    def test_the_category_comes_from_the_catalogue(self):
        self.assertEqual(self.clean_one_line().category, "Electronics")
        self.assertIsNone(self.clean_one_line(product_id=99).category)

    def test_changes_are_counted(self):
        result = clean_events(self.events(old=[{"event_type": "page_view"}],
                                          new=[{"event_id": "e2", "customer_id": 0}]),
                              self.products, EVERYTHING)
        result.kept.collect()
        self.assertEqual(result.counts.get, {
            "rows_read": 2, "other_months": 0, "F-02 translate old action names": 1,
            "F-09 turn pesewas into cedis": 1, "F-10 empty guest number 0": 1})


class ChangedValuesTest(SparkTest):
    """Columns can keep their name and type while their values change their meaning."""

    def broken_rules(self, problems):
        return {rule for rule, rows in problems.items() if rows}

    def check_line(self, price, discount, reason=None):
        """Check one line of 2 phones at 900.00 each, in a sale of 20 percent."""
        products = self.spark.sql("SELECT 1 AS product_id, 900.00BD AS list_price_ghs")
        calendar = self.spark.sql("SELECT 'SALE' AS promo_code, 20 AS discount_pct")
        lines = self.spark.createDataFrame([(
            1, 2, Decimal(price), Decimal(discount), 2 * Decimal(price) - Decimal(discount),
            "SALE", False, "web", "pending", moment("2026-03-17"), reason)],
            "product_id INT, quantity INT, unit_price_ghs DECIMAL(12,2), "
            "discount_ghs DECIMAL(12,2), net_amount_ghs DECIMAL(12,2), promo_code STRING, "
            "is_gift BOOLEAN, channel STRING, status STRING, ordered_at TIMESTAMP, "
            "correction_reason STRING")
        return self.broken_rules(checks.problems_in_order_lines(lines, calendar, products))

    def test_a_normal_line_breaks_no_rule(self):
        self.assertEqual(self.check_line("900.00", "360.00"), set())

    def test_order_prices_in_another_unit_are_found(self):
        far = {"every paid price is near the catalogue price"}
        self.assertEqual(self.check_line("90000.00", "36000.00"), far)  # pesewas
        self.assertEqual(self.check_line("9.00", "3.60"), far)

    def test_a_discount_must_match_its_promotion_unless_finance_changed_it(self):
        unexpected = {"every discount is the promised one, or Finance's"}
        self.assertEqual(self.check_line("900.00", "20.00"), unexpected)  # the percentage
        self.assertEqual(self.check_line("900.00", "0.00"), unexpected)
        self.assertEqual(self.check_line("900.00", "400.00", "customer complaint"), set())

    def test_event_prices_in_another_unit_are_found(self):
        products = self.spark.sql("SELECT 1 AS product_id, 900.00BD AS list_price_ghs")
        for price, broken in (("540.00", set()), ("0.00", set()),
                              ("9.00", {"every paid price is near the catalogue price"})):
            events = self.spark.createDataFrame(
                [("view", 1, "Electronics", Decimal(price), None, moment("2026-03-17"))],
                "event_type STRING, product_id INT, category STRING, price_ghs DECIMAL(12,2), "
                "order_id STRING, event_ts TIMESTAMP")
            self.assertEqual(self.broken_rules(checks.problems_in_events(events, products)),
                             broken)


class MisplacedFilesTest(unittest.TestCase):
    def test_a_file_that_no_stage_would_read_stops_the_run(self):
        with tempfile.TemporaryDirectory() as folder:
            known = ["orders/export_date=2026-03-02/part-00000.parquet",
                     "corrections/finance_corrections.csv"]
            for name in known:
                Path(folder, name).parent.mkdir(parents=True)
                Path(folder, name).touch()
            extract.require_known_places(Path(folder))
            for name in ("part-00001.parquet", "corrections/finance_corrections_2.csv",
                         "orders_new/part-00000.parquet"):
                Path(folder, name).parent.mkdir(exist_ok=True)
                Path(folder, name).touch()
                with self.assertRaisesRegex(PipelineError, name):
                    extract.require_known_places(Path(folder))
                Path(folder, name).unlink()


class CorrectionsTest(SparkTest):
    """One order line with a discount of 30, and the corrections Finance sends for it."""

    def apply(self, *rows, in_scope="true", stored=()):
        raw = self.spark.createDataFrame(
            [("o1", line, Decimal(discount), "any", moment(day).date())
             for line, day, discount in rows], spark_schema(CORRECTIONS))
        lines = self.spark.createDataFrame([("o1", 1, Decimal("30.00"))],
                                           "order_id STRING, line_no INT, "
                                           "discount_ghs DECIMAL(12,2)")
        earlier = self.spark.createDataFrame(
            [("o1", 1, moment("2026-08-18").date(), Decimal(old)) for old in stored],
            "order_id STRING, line_no INT, raised_on DATE, old_discount_ghs DECIMAL(12,2)")
        usable, left_out = corrections.sort_corrections(raw, lines)
        return corrections.add_old_discounts(usable, lines, earlier, in_scope), left_out

    def test_repeated_and_unmatched_corrections_are_left_out(self):
        used, left_out = self.apply((1, "2026-09-18", 25), (1, "2026-09-18", 25),
                                    (99, "2026-09-18", 10))
        self.assertEqual(used.count(), 1)
        self.assertEqual({(row.row_key, row.reason) for row in left_out.collect()},
                         {("o1/1/2026-09-18", "repeated correction"),
                          ("o1/99/2026-09-18", "no such order line")})

    def test_each_correction_keeps_the_discount_before_it(self):
        used, _ = self.apply((1, "2026-09-18", 20), (1, "2026-08-18", 25))
        self.assertEqual([(row.old_discount_ghs, row.correct_discount_ghs)
                          for row in used.orderBy("raised_on").collect()], [(30, 25), (25, 20)])
        self.assertEqual(corrections.latest_per_line(used).first().correct, 20)

    def test_a_line_corrected_by_an_earlier_run_keeps_its_first_discount(self):
        used, _ = self.apply((1, "2026-08-18", 30), in_scope="false", stored=[40])
        self.assertEqual(used.first().old_discount_ghs, 40)

    def test_a_shorter_list_keeps_the_corrections_of_earlier_runs(self):
        columns = "order_id STRING, line_no INT, correct_discount_ghs DECIMAL(12,2), reason STRING"
        first, second = (self.spark.createDataFrame([("o1", line, Decimal(25), "any")], columns)
                         for line in (1, 2))
        known = corrections.add_stored(second, first.unionByName(second))
        self.assertEqual(sorted(row.line_no for row in known.collect()), [1, 2])

    def test_the_latest_correction_gives_the_reason(self):
        known = self.spark.createDataFrame(
            [("o1", 1, moment("2026-08-18").date(), Decimal(25), "first reason"),
             ("o1", 1, moment("2026-09-18").date(), Decimal(20), "second reason")],
            "order_id STRING, line_no INT, raised_on DATE, "
            "correct_discount_ghs DECIMAL(12,2), reason STRING")
        self.assertEqual(corrections.latest_per_line(known).first().latest_reason,
                         "second reason")

    def test_a_line_must_say_why_it_was_corrected_and_only_then(self):
        known = self.spark.createDataFrame(
            [("o1", line, moment("2026-09-18").date(), Decimal(20), "why") for line in (1, 2)],
            "order_id STRING, line_no INT, raised_on DATE, "
            "correct_discount_ghs DECIMAL(12,2), reason STRING")
        lines = self.spark.createDataFrame(
            [("o1", line, moment("2026-03-17"), Decimal(20), reason)
             for line, reason in ((1, "why"), (2, None), (3, None), (4, "why"))],
            "order_id STRING, line_no INT, ordered_at TIMESTAMP, discount_ghs DECIMAL(12,2), "
            "correction_reason STRING")
        self.assertEqual(corrections.count_not_applied(known, lines), 1)  # line 2
        self.assertEqual(corrections.count_wrongly_marked(known, lines), 1)  # line 4

    def test_two_different_corrections_on_one_day_are_found(self):
        used, _ = self.apply((1, "2026-09-18", 20), (1, "2026-09-18", 25))
        self.assertEqual(checks.count_repeated_keys(used, "order_id", "line_no", "raised_on"), 1)


class CalendarTest(SparkTest):
    def test_bad_promotions_are_found(self):
        products = self.spark.createDataFrame([(PHONE, "Electronics")],
                                              "product_id INT, category STRING")
        start, end = moment("2026-02-10 18:00"), moment("2026-02-10 20:00")
        good = ("Electronics", PHONE, start, end)
        for problems, promotion in [
                (0, good), (0, ("ALL", *good[1:])), (1, ("Electronix", *good[1:])),
                (1, ("Electronics", 99, start, end)), (1, ("Electronics", PHONE, end, start))]:
            promotions = self.spark.createDataFrame(
                [promotion], "category STRING, hero_product_id INT, starts_at TIMESTAMP, "
                             "ends_at TIMESTAMP")
            self.assertEqual(checks.count_bad_promotions(promotions, products), problems,
                             promotion)


class ComparableDaysTest(unittest.TestCase):
    def test_every_day_of_a_comparable_period_is_ordinary(self):
        """A sale over midnight is not compared with a night whose second day had a sale."""
        def sale(code, starts_at, ends_at):
            return SimpleNamespace(promo_code=code, category="Electronics",
                                   starts_at=moment(starts_at), ends_at=moment(ends_at))

        windows = promotions.time_windows([
            sale("NIGHT", "2026-03-17 23:00", "2026-03-18 01:00"),
            sale("OTHER", "2026-03-11 10:00", "2026-03-11 12:00")])  # the Wednesday before
        compared = {window.day for window in windows
                    if window.promo_code == "NIGHT" and not window.is_promotion}
        self.assertEqual(compared, {moment(day).date() for day in (
            "2026-03-24", "2026-03-25", "2026-03-03", "2026-03-04",
            "2026-03-31", "2026-04-01", "2026-02-24", "2026-02-25")})


class ScopeTest(unittest.TestCase):
    def test_a_month_ends_where_the_next_begins(self):
        december = Scope.one_month("2025-12")
        self.assertEqual((str(december.first_day), str(december.day_after_last)),
                         ("2025-12-01", "2026-01-01"))

    def test_a_month_outside_the_history_is_refused(self):
        for text in ("2024-09", "2026-10", "2026-13", "February"):
            with self.assertRaises(PipelineError):
                Scope.one_month(text)


if __name__ == "__main__":
    unittest.main(verbosity=2, warnings="ignore")  # Spark leaves sockets open
