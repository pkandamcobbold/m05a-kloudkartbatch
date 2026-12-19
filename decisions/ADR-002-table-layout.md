# ADR-002: Split events by day and order lines by month, and replace data by date range

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Paapa Andam-Cobbold

## Context

Iceberg stores a table as many files. How the rows are divided among them (partitioning) decides how much must
be read to answer a question, and how much must be rewritten to correct a month. Three needs matter:

- Most promotions last two hours, so the promotion results look at short periods.
- One month must be reprocessed in under 3 minutes without touching the others.
- Adwoa and Module 5B will query by date.

The two large tables are not alike. `events` has about 147,000 rows a day (107,493,310 ÷ 730 days).
`order_lines` has about 7,000 (5,089,479 ÷ 730).

I tried three layouts for `events` on three real months, June to August 2026 (16,005,012 rows). Each was tried
twice, the second time in the opposite order. Each cell below shows both results, in the order they ran.

| Measure | By day | By month | By month, 8 MiB blocks |
|---|---|---|---|
| Files | 92 | 3 | 3 |
| Middle file size | 2.1 MiB | 69.4 MiB | 74.4 MiB |
| First write | 64.4 s, 64.0 s | 62.0 s, 74.6 s | 66.7 s, 55.3 s |
| Replace one month | 16.7 s, 17.0 s | 32.2 s, 32.7 s | 31.3 s, 32.2 s |
| Find a two-hour period | 0.20 s, 0.21 s | 0.84 s, 0.77 s | 0.51 s, 0.38 s |
| Data read for that period | 1.3 MiB | 20.0 MiB | 3.9 MiB |
| Count one month by day | 0.87 s, 0.74 s | 1.35 s, 1.29 s | 0.96 s, 0.73 s |
| Count all three months | 1.91 s, 1.75 s | 2.76 s, 1.87 s | 1.97 s, 1.78 s |

A block is a part of a file that can be skipped when its dates do not match. Iceberg's default is 128 MiB. The
results are in [layout_trial.txt](../evidence/layout_trial.txt). To repeat them, run
`python run.py layout-trial`.

## Decision

| Table | Split by | Sorted inside each file by |
|---|---|---|
| `events` | day of `event_ts` | `event_ts` |
| `order_lines` | month of `ordered_at` | `ordered_at` |
| `quarantine` | `month` | not sorted |
| `products`, `promotions`, `corrections`, `promo_performance`, `run_log` | not split, they are small | not sorted |

- **The pipeline replaces a month by its date range**, never by "the days that have new rows".
- **Files are compressed with zstd**, which is also Iceberg's default. On the full history, snappy made the table 37%
  larger (1,915 and not 1,393 MiB) and was not faster ([tuning_trial.txt](../evidence/tuning_trial.txt)).

**Why the date range matters.** If a day had rows before and has none after a fix, the second method leaves the old
rows in place and reports no error. The trial shows it on a small table:

| Method | 14 July (one new row) | 15 July (no new row) |
|---|---|---|
| Replace the days that have new rows | new | **old row still there** |
| Replace by date range | new | empty, correct |

**Why order lines are split at all.** The whole table is only about 90 MiB (24 months × 3.8 MiB, the middle size of
a raw export), so speed is not the reason. Each export covers exactly one month, so redoing a month replaces
one part and leaves the rest alone. All 1,884 corrections that match an order fall in March 2026, so applying
them rewrites one month and not two years.

## Alternatives considered

### Alternative A: both tables by month

- **How it would work:** 24 parts per table, and one rule for everything.
- **Why it is attractive:** it is the simplest to explain and to repair at night, and replacing a month took
  about 32 seconds, well inside 3 minutes.
- **Why rejected:** for `events` it read 15 times more data to find a two-hour period (20.0 ÷ 1.3), and took
  almost twice as long to replace a month.

### Alternative B: events by month, with 8 MiB blocks

- **How it would work:** monthly files, divided inside so that Spark can skip most of each file.
- **Why it is attractive:** 25 files in the trial (about one a month) and not 730, and a two-hour period is found in
  about half a second.
- **Why rejected:** replacing a month is as slow as with ordinary monthly files. It is the first choice if
  daily files disappoint.

### Alternative C: both tables by day

- **How it would work:** 730 parts per table.
- **Why it is attractive:** one rule, and both tables would find a single day quickly.
- **Why rejected:** a day of order lines would be a file of about 0.1 MiB (3.8 MiB ÷ 30). That was calculated, and
  measured later: 0.12 MiB a file, with no gain for most questions ([ADR-006](ADR-006-recent-days-and-reasons.md)).

## Consequences

- **What this buys:** short periods are found by opening one or two small files, and a correction touches only its
  own month.
- **What this costs:** about 730 event files of about 2 MiB each. The whole table is about 1.4 GiB
  (210.4 MiB × 107,493,310 ÷ 16,005,012). That is far below the file sizes of 128 MiB or more that are
  usually advised for large tables. Two tables also follow two rules.
- **What it costs the client if I am wrong:** time, not correctness. Queries or rebuilds would be slower until the
  layout is changed.
- **What would make me revisit this:** a full rebuild or a query over all 24 months that is slower with
  daily files than with Alternative B, or that needs more memory than the 6 GiB limit allows.

**Update, 16 December 2026:** [ADR-006](ADR-006-recent-days-and-reasons.md) split `events` by category as well. A
fully rebuilt history now has 3,649 event files of about 0.4 MiB. The figures above and below are for the split by day
alone.

**Tried again on all 24 months**, on 16 December 2026, one run each
([tuning_trial_round_1.txt](../evidence/tuning_trial_round_1.txt)):

| Measure | By day | By month | By month, 8 MiB blocks |
|---|---|---|---|
| Clean and write everything | 699 s | 714 s | 814 s |
| Find a two-hour period | 0.23 s | 0.34 s | 0.25 s |
| Data read for that period | 1.0 MiB | 13.8 MiB | 3.6 MiB |
| Count one month | 0.98 s | 1.85 s | 1.01 s |
| Count two years | 16.60 s | 20.50 s | 18.09 s |
| Total size | 1,393 MiB | 1,347 MiB | 1,454 MiB |

Daily files were never slower, so the choice stands. The highest peak of any full rebuild was 5,181 MiB of the 6,144 MiB
at today's volume ([rebuild_history.txt](../evidence/rebuild_history.txt)), and 5,286 MiB at three times the volume
([rebuild_triple.txt](../evidence/rebuild_triple.txt)).

**What this does not prove:**

- The differences between short queries are under a second, so they alone would not justify the choice.
- Equal runs of the last table differ by up to 23% across rounds 1 and 2 (861 s ÷ 699 s), and by 19% within round 2
  (861 s ÷ 721 s, as in [docs/runtime_report.md](../docs/runtime_report.md)), more than most of its differences.

## What this survives

- **Triple volume:** daily event files would grow from about 2 MiB to about 6 MiB, which is healthier.
- **A change of layout:** Iceberg can split new data differently and keep the old files as they are.
- **Late events:** they go to the day they happened, whichever folder they arrived in.
