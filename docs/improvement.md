# Improvement beyond the brief: the break-even report

**Status:** built, 16 December 2026. The result for the whole shop was added on 17 December 2026.

## The problem it solves

Nana's real question is whether promotions pay for themselves. The exports hold prices, discounts and orders,
but no product costs, so nobody can calculate profit from them. Without more, the only answer is "revenue went
up", and higher revenue can still mean a loss when the discount is large.

## What I built

A report that turns the question around. For each promotion it calculates the highest cost of goods at which the
promotion still earned more than an ordinary day:

```
break-even cost = extra revenue ÷ extra goods at full price
```

Here is the sum for the sale of 11 July 2025, Appliances at 20% off, in thousands of GHS:

| Step | Figure |
|---|---|
| Revenue during the sale | 15,926 |
| Revenue in the same hours on ordinary days | 212 |
| Extra revenue (15,926 - 212) | 15,714 |
| Discount given | 3,245 |
| Extra goods at full price (15,714 + 3,245) | 18,959 |
| **Break-even cost (15,714 ÷ 18,959)** | **83%** |

If the appliances cost Kloud Kart less than 83% of their full price, the sale paid for itself. Finance knows that
cost, so one look at the report answers the question for each promotion.

The report also shows a second, lower share. Some lines were bought during a sale without a promotion code, and
the data cannot say what those shoppers paid ([F-06](data_findings.md)). The lower share assumes that they all
got the discount.

Run it with `python run.py break-even`. It reads only the finished tables. The code is
[src/reporting/break_even.py](../src/reporting/break_even.py) and the result is
[evidence/break_even.txt](../evidence/break_even.txt).

## What it is worth to Nana

She can see which promotions are safe to repeat before Finance sends a single cost figure:

| If goods cost this share of the full price | 50% | 60% | 70% | 80% | 90% |
|---|---|---|---|---|---|
| Promotions that paid in their own category, out of 74 | 74 | 74 | 61 | 36 | 11 |
| The same, if the lines without a code were also cheaper | 74 | 61 | 52 | 24 | 0 |
| Promotions that paid for the whole shop, out of 74 | 46 | 44 | 33 | 19 | 7 |
| The same, if the lines without a code were also cheaper | 45 | 36 | 29 | 15 | 2 |

- **If goods cost 60% of the full price or less, at least 61 of the 74 promotions paid** in their own category. All
  74 did if the lines without a code were sold at full price.
- **Above 60%, the answer depends on the discount.** The deepest discounts stop paying first.
- **The whole shop matters too.** All 74 promotions raised the revenue of their own category, but only 53 raised
  the revenue of the whole shop. The report shows both figures side by side.

## What it cost

- One file of about 120 lines, and about half a minute per run.
- No new table, package or setting. If it is not useful, delete the file and its command.

**What it does not do:**

- It counts goods only. Delivery, advertising and returned goods are not included, so the real limit is lower.
- Its break-even cost per promotion covers only the promotion's own category. For the 21 promotions that lowered the
  revenue of the whole shop (74 - 53), paying in that category does not make them a good idea. The counts for the
  whole shop are in the last two rows of the table above.
- "Ordinary" is an estimate with a middle error of 8% to 11% for revenue, and 12% to 14% from 15 November to 15 January
  ([ADR-005](../decisions/ADR-005-comparable-ordinary-days.md)).
