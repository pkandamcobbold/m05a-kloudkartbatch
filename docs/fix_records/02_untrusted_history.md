# Fix record 02: there is no history anyone can trust

**Status:** done.

**Related decisions:** [ADR-002](../../decisions/ADR-002-table-layout.md),
[ADR-003](../../decisions/ADR-003-duplicates-and-corrections.md)

## The problem

Kloud Kart has two years of raw exports, and no clean version of them. Everyone who needs a number starts
from the raw files and meets the same problems again. Nana needs one history that is cleaned once, that
anyone can query, and that explains what happened to every raw row.

## Before

The analyst's script sends every raw row straight to the result. This is how it picks the order lines of a promotion, in
[environment/analyst_promo_report.py](../../environment/analyst_promo_report.py) (lines 64 and 65):

```python
o_win = (orders["order_ts"] >= p.starts_at_local) & (orders["order_ts"] < p.ends_at_local)
od = orders[o_win & (orders["status"] != "cancelled")]
```

Nothing here checks whether an order line arrived twice, or in which hour it was really sold. The raw files
hold both problems, and neither raises an error:

| Problem in the raw files | Rows | Effect if nobody notices |
|---|---|---|
| November 2025 orders exported twice (F-01) | 220,811 order lines | Black Friday 2025 looks 2.04 times too good |
| App orders recorded an hour late (F-03) | 1,274,179 order lines | all 43 sales of that period look too weak |
| Views and cart adds changed name (F-02) | every one since 13 July 2025 | 43 promotions show no views |
| Events sent twice (F-08) | 429,495 events | three ordinary days look too busy |

[The data findings](../data_findings.md) list all 15 problems.

## What we changed

A pipeline now reads the raw files once, and writes clean tables. Each repair has one name, one condition and
one new value, so the line that changes the data also counts the change. This is the repair of the late app
orders, from [src/pipeline/transform.py](../../src/pipeline/transform.py):

```python
Fix("F-03 move late app orders back one hour", "ordered_at",
    when="channel = 'app' AND export_date BETWEEN "
         f"'{FIRST_LATE_EXPORT}' AND '{LAST_LATE_EXPORT}'",
    becomes="ordered_at - INTERVAL 1 HOUR"),
```

Three rules make the result trustworthy:

1. **No row disappears.** A row is either in a clean table, or in the table `quarantine` with a reason and its
   original content.
2. **A broken rule stops the run.** Readers then keep the previous version. The rules cover columns, keys,
   units, clocks, empty values and prices. A new spelling of a city, a device or a referrer passes ([the
   runbook](../../runbooks/recovery.md#7-add-a-new-export) says so).
3. **Readers never see a half-finished run.** New rows are written to a hidden copy of each table, checked
   there, and shown only when every check has passed.

For example, one order line that was exported twice:

| Raw row | Exported on | Status | Where it goes |
|---|---|---|---|
| first copy | 2 December 2025 | pending | `quarantine`, reason `older copy` |
| second copy | 5 January 2026 | delivered | `order_lines` |

## Where the solution lives

| File | Function or block |
|---|---|
| [src/pipeline/main.py](../../src/pipeline/main.py) | `Run.execute`, the seven stages in order |
| [src/pipeline/transform.py](../../src/pipeline/transform.py) | `EVENT_FIXES`, `ORDER_LINE_FIXES`, `find_rows_to_leave_out` |
| [src/pipeline/checks.py](../../src/pipeline/checks.py) | `EVENT_RULES`, `ORDER_LINE_RULES` |
| [src/pipeline/load.py](../../src/pipeline/load.py) | `replace_rows`, `publish_branches` |

## After

| Measure | Before | After |
|---|---|---|
| Clean tables that anyone can query | none | `events` with 107,493,310 rows, `order_lines` with 5,089,479 |
| Rows left out, each with a reason | unknown | 650,896 (430,078 events + 220,811 order lines + 7 corrections) |
| Rows missing without an explanation | unknown | 0 |
| Doing one month again | not possible | one command, and the other months keep their files |

## How we know it's right

- **Every raw row is accounted for.** `python run.py check history` counts the raw rows a second way and
  compares: 107,923,388 raw events = 107,493,310 + 430,078, and 5,310,290 raw order lines = 5,089,479 + 220,811.
- **No key is empty or repeated** in any of the six tables checked.
- **The promotion results agree with a second calculation**, written separately with hourly totals in pandas:
  2,220 values, 0 differ.
- **The rules are tested** on small made-up rows (36 tests), and 19 failures and recoveries are rehearsed, such as a
  killed run, a renamed column and two runs started together.
- **What it does not prove:** the meaning of some repairs is read from the data, not confirmed by Kloud Kart.
  The findings name who can confirm each one.

## How to reproduce

```bash
python run.py rebuild history    # you should see "complete", and every line marked "ok"
python run.py check history      # you should see "All checks passed."
python run.py test               # you should see "Ran 36 tests" and "OK"
python run.py rehearse           # you should see 19 lines marked ok (15 to 35 minutes)
```

## Evidence

[rebuild_history.txt](../../evidence/rebuild_history.txt), [check_history.txt](../../evidence/check_history.txt),
[test.txt](../../evidence/test.txt), [rehearse.txt](../../evidence/rehearse.txt)
