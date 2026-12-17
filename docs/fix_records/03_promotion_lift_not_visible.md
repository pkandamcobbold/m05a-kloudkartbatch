# Fix record 03: nobody can see what a promotion added

**Status:** done.

**Related decisions:** [ADR-005](../../decisions/ADR-005-comparable-ordinary-days.md)

## The problem

Nana wants to know whether promotions work. The analyst's report shows what was sold during a promotion, but not what
would have been sold anyway. A sale on a busy evening always looks good. It also shows zero views for every
promotion since August 2025.

## Before

The report filters the hours of the promotion and adds up what it finds, in
[environment/analyst_promo_report.py](../../environment/analyst_promo_report.py) (lines 68 and 71 to 75, shortened):

```python
views = int((ev["event_type"] == "page_view").sum())
rows.append({... "views": views, "cart_adds": carts, "purchases": buys,
             "orders": od["order_id"].nunique(), "revenue_ghs": round(od["revenue"].sum(), 2)})
```

- Nothing is compared with an ordinary day.
- `page_view` is the old platform's name. The new platform writes `view`, so 43 of the 74 promotions show no
  views (F-02).

## What we changed

Each promotion is compared with the same hours on the four nearest ordinary days with the same weekday. This is how
those days are found, in [src/pipeline/promotions.py](../../src/pipeline/promotions.py):

```python
nearest_first = [timedelta(weeks=sign * week)
                 for week in range(1, MAX_WEEKS_AWAY + 1) for sign in (-1, 1)]
suitable = [shift for shift in nearest_first if all(
    day + shift in ordinary and ((day + shift).month == DECEMBER) == (day.month == DECEMBER)
    for day in days)]
return suitable[:COMPARABLE_DAYS]
```

For example, the Fashion sale of Tuesday 17 March 2026 (`FS2603A`) is compared with four Tuesdays that had no promotion:

| In Fashion, in the same two hours | During the sale | Ordinary day | Times |
|---|---|---|---|
| Views | 77,497 | 5,061.00 | 15.3 |
| Cart adds | 10,542 | 706.75 | 14.9 |
| Purchases | 5,099 | 321.00 | 15.9 |
| Orders | 2,741 | 252.75 | 10.8 |
| Net revenue (GHS) | 1,576,021.42 | 72,500.95 | 21.7 |

An ordinary day is the mean of four days, so it can have decimals. The figures of all promotions are in
[promotion_results.txt](../../evidence/promotion_results.txt). Purchases count products and leave out only free gifts.
Orders also leave out cancelled lines.

## Where the solution lives

| File | Function or block |
|---|---|
| [src/pipeline/promotions.py](../../src/pipeline/promotions.py) | `shifts_to_comparable_days`, `time_windows`, `measure_promotions` |
| [src/pipeline/main.py](../../src/pipeline/main.py) | `Run.measure` |
| [src/experiments/comparison_trial.py](../../src/experiments/comparison_trial.py) | the test that chose the ordinary days |

The results are in the table `promo_performance`, described in
[how_it_works.md](../how_it_works.md#promo_performance).

## After

| Measure | Before | After |
|---|---|---|
| Promotions compared with ordinary days | 0 of 74 | 74 of 74 (71 with four days, 3 with three) |
| Promotions that show zero views | 43 | 0 |
| Net revenue of Black Friday 2025 (GHS) | 37,039,292.46 | 13,725,962.71, or 2.68 times an ordinary day |
| Effect on the rest of the shop | not shown | shown: 53 of 74 raised the revenue of the whole shop |

**Why Black Friday 2025 is so much lower:** the old figure counts November's orders twice (F-01) and includes the
large account (F-04).

Together the 74 promotions brought in GHS 280.74 million more than ordinary days in their own categories, and GHS 254.47
million in the whole shop. The difference of GHS 26.28 million (280,742,697 - 254,466,546 = 26,276,151) is what other
categories lost on balance. Grocery sales did worst: 20 of 23 left the shop with less revenue than an ordinary day, and 22
of 23 without [one phone that was not on sale](../data_findings.md#one-phone-hides-two-weak-grocery-sales).

## How we know it's right

- A second calculation, written separately with hourly totals, gives the same 2,220 values
  ([check_history.txt](../../evidence/check_history.txt)).
- The method was tested on hours without any promotion, where the right answer is known. Half of its revenue
  predictions were within 8% to 11%, and within 12% to 14% from 15 November to 15 January
  ([ADR-005](../../decisions/ADR-005-comparable-ordinary-days.md)).
- **Small differences mean little.** A promotion only a few percent above an ordinary day may have added nothing.
- **This is revenue and not profit.** The exports hold no product costs. [The break-even
  report](../improvement.md) shows how cheap the goods must be for each promotion to pay.

## How to reproduce

```bash
python run.py comparison-trial    # the test of the method (about 4 minutes)
python run.py rebuild history     # you should see "every promotion has two results" marked ok
python run.py promotion-results   # you should see two tables with one line per promotion
```

## Evidence

[promotion_results.txt](../../evidence/promotion_results.txt),
[comparison_trial.txt](../../evidence/comparison_trial.txt), [break_even.txt](../../evidence/break_even.txt),
[check_history.txt](../../evidence/check_history.txt), [fix_impact.txt](../../evidence/fix_impact.txt)
