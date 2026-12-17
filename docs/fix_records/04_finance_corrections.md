# Fix record 04: Finance's corrections are not in anyone's figures

**Status:** done.

**Related decisions:** [ADR-003](../../decisions/ADR-003-duplicates-and-corrections.md). The reason on each line came
later, in [fix record 06](06_requirements_change.md)

## The problem

In the sale of 17 March 2026 (`FS2603A`, Fashion at 25% off), no order from the app shows its discount. Finance
noticed, and sent a list with the right discount for each line. The list is a separate file, so every report still
shows the old figures. Finance wants the corrected figures everywhere, and proof of what they were before.

## Before

The analyst's script never opens Finance's file. It adds up the discounts as they were exported, in
[environment/analyst_promo_report.py](../../environment/analyst_promo_report.py).

The list itself needs care:

| Rows in Finance's list | Count |
|---|---|
| all rows | 1,891 |
| match one order line | 1,884 |
| listed twice, word for word | 2 |
| name an order that does not exist | 5 |

## What we changed

The pipeline keeps every correction in a table of its own, and then updates the order lines from it. This is the update,
from [src/pipeline/corrections.py](../../src/pipeline/corrections.py):

```sql
MERGE INTO order_lines AS line USING changes
ON line.order_id = changes.order_id AND line.line_no = changes.line_no
WHEN MATCHED THEN UPDATE SET discount_ghs = changes.correct,
    correction_reason = changes.latest_reason,
    net_amount_ghs = line.quantity * line.unit_price_ghs - changes.correct
```

- **The discount and the net amount change together**, so no report can use one without the other.
- **Running it twice changes nothing.** Finance sends the right discount and not a difference, and lines that
  are already right are left out of the update.
- **The old figure is kept twice:** in the column `old_discount_ghs` of the table `corrections`, and in a named
  version of the whole table, `before_corrections`.

For example, for a made-up line of 2 shirts at GHS 100.00 each, at 25% off:

| | Quantity x price | Discount | Net amount |
|---|---|---|---|
| Before | 200.00 | 0.00 | 200.00 |
| After | 200.00 | 50.00 | 150.00 |

## Where the solution lives

| File | Function or block |
|---|---|
| [src/pipeline/corrections.py](../../src/pipeline/corrections.py) | `sort_corrections`, `add_old_discounts`, `apply_corrections` |
| [src/pipeline/main.py](../../src/pipeline/main.py) | `Run.correct` |
| [src/reporting/corrections_effect.py](../../src/reporting/corrections_effect.py) | the figures below |

## After

| Measure (GHS) | Before | After | Difference |
|---|---|---|---|
| Discounts on all order lines | 113,329,123.69 | 113,676,706.20 | +347,582.51 |
| Net amount of all order lines | 6,359,239,344.68 | 6,358,891,762.17 | -347,582.51 |
| Net revenue of `FS2603A`, own category | 1,756,208.57 | 1,576,021.42 | -180,187.15 |
| Net revenue of `FS2603A`, whole shop | 1,767,908.44 | 1,587,721.29 | -180,187.15 |

- **The sale still did well:** it earned 21.7 times an ordinary day (1,576,021.42 ÷ 72,500.95), and not 24.2 times
  (1,756,208.57 ÷ 72,500.95).
- **Why the sale loses less than the total:** the promotion results leave out cancelled orders and the large
  account (F-04). The first two rows count every line.
- **No other promotion changes.** 2 of the 148 results are different, and both belong to this sale.

## How we know it's right

- Exactly 1,884 order lines have another discount than before. Each one matches the old and the new discount
  in the table `corrections`, and no line changed in any other way, except that the corrected ones now give
  Finance's reason.
- The 7 rows that were not used are in `quarantine` with a reason: 1,891 = 1,884 + 7.
- Two different corrections for one line on one day stop the run. Nothing in the data says which is right.
- **A limit:** a correction cannot be withdrawn by leaving it out of the next list. Finance must send a new one with a
  later date. [The recovery runbook](../../runbooks/recovery.md#6-remove-a-wrong-correction) has the steps.
- **Not known:** which orders the 5 unmatched corrections belong to. They are worth GHS 1,136.00.

## How to reproduce

```bash
python run.py rebuild history       # you should see "every correction is applied, with its reason" marked ok
python run.py corrections-effect    # you should see the table above (1 to 2 minutes)
```

## Evidence

[corrections_effect.txt](../../evidence/corrections_effect.txt),
[rebuild_history.txt](../../evidence/rebuild_history.txt),
[correction_trial.txt](../../evidence/correction_trial.txt)
