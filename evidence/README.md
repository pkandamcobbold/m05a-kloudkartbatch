# Evidence

Saved output of the project's own commands. Every file holds counts, timings and messages only,
never customer rows. Times are GMT. All runs used the test laptop described in the main
[README](../README.md#create-the-raw-data), with the raw data of cohort `cohort_1`.

- **Peak memory** is the peak of the largest single process. Spark also runs a small Python process
  beside its main one, so its true total is somewhat higher than shown.
- **Figures marked "not saved"** came from one-off commands whose output is not in this folder.

## The analyst's script under the laptop's limits

`environment/analyst_promo_report.py`, unchanged, with 2 CPUs, 2,048 MiB of memory and no swap.
One run per size on 15 December 2026. To repeat them, run `python run.py baseline-scales` and
`python run.py baseline history`.

| Share of real volume | Clickstream rows | Result | Time (s) | Peak memory (MiB) | File |
|---|---|---|---|---|---|
| 1% | 1,074,825 | finished | 38.9 | 883 | [pandas_scale_1pct.txt](pandas_scale_1pct.txt) |
| 2% | 2,165,073 | finished | 46.2 | 1,557 | [pandas_dev.txt](pandas_dev.txt) |
| 2.5% | 2,701,380 | finished | 50.6 | 1,827 | [pandas_scale_2_5pct.txt](pandas_scale_2_5pct.txt) |
| 3% | not reached | killed, out of memory | 49.3 | 2,109 | [pandas_scale_3pct.txt](pandas_scale_3pct.txt) |
| 100% | not reached | killed, out of memory | 35.8 | 2,107 | [pandas_history.txt](pandas_history.txt) |

- **Largest size survived: 2.5% of the real volume.** The limit lies between 2.5% and 3%.
- **Where it fails:** both killed runs stopped after starting to read the clickstream files and
  before starting the orders. Neither printed the second `reading` line.
- **Rows:** "not reached" means the script was killed before it counted its rows. The full
  history has 107,923,388 clickstream rows, counted from the Parquet file footers
  and confirmed by the `input rows` in [spark_history.txt](spark_history.txt).
- **Peak above the limit:** the killed runs show about 60 MiB more than the 2,048 MiB limit. Peak
  memory is what the process held, including shared library code (about 61 MiB, not saved) that Linux does not charge to this container.
- **Time and memory vary between runs.** Two earlier runs at 2% took 38.4 s and 1,554 MiB, and at
  1% took 35.8 s and 878 MiB (not saved).
- **File name:** the saved output shows `baseline_report_*.csv`. `run.py` now names the same
  report `pandas_report_*.csv`.

## The same report in Spark

`src/experiments/spark_promo_report.py` keeps the analyst's logic and changes only the engine.
Limits: 4 CPUs, 6,144 MiB of memory, no swap. One run per size on 15 December 2026, with Spark's
default settings. To repeat them, run `python run.py spark-report dev` and
`python run.py spark-report history`.

| Share of real volume | Clickstream rows | Result | Time (s) | Peak memory (MiB) | Disk spill (MiB) | File |
|---|---|---|---|---|---|---|
| 2% | 2,165,073 | finished | 84.7 | 1,197 | 0 | [spark_dev.txt](spark_dev.txt) |
| 100% | 107,923,388 | finished | 141.1 | 1,634 | 0 | [spark_history.txt](spark_history.txt) |

- **Same answers.** At 2%, all 592 values for the 74 promotions match the analyst's report
  ([spark_vs_pandas_dev.txt](spark_vs_pandas_dev.txt)). At 100% the analyst's script never
  finishes, so Spark is compared with DuckDB (next section).
- **Do not use these promotion figures.** The report keeps the analyst's logic, and
  [the data findings](../docs/data_findings.md) show that it gives wrong numbers. For example, 43 of the
  74 promotions show zero views.
- **The time barely follows the volume.** 100% has 50 times the rows of 2% (107,923,388 / 2,165,073)
  but took 1.7 times as long (141.1 / 84.7). Both have about 9,200 clickstream files, so opening
  files is the likely fixed cost. This is an inference, to be tested in the file-layout experiments.
- **Little data moves between stages.** The largest shuffle at 100% is 2.8 MiB, because each stage
  adds up its own totals first.
- **Uneven tasks.** In the clickstream stage (stage 5) at 100%, the median task took 0.45 s and the
  longest 16.20 s.
- **The `input` column is not bytes scanned.** It shows 22.6 MiB at 100%, which matches the Parquet
  footers (22.5 MiB). The three clickstream columns the report uses take 675.5 MiB of the
  1,940.9 MiB of column data, according to the same footers
  (footer figures not saved).
- **Not a like-for-like race.** Spark had twice the CPUs and three times the memory of the
  analyst's container, as the lab sets them.

## The same report in DuckDB

`src/experiments/duckdb_promo_report.py` keeps the analyst's logic and runs on one machine under
**the same limits as the analyst's script**: 2 CPUs, 2,048 MiB of memory, no swap. One run per size
on 15 December 2026, with DuckDB 2.0.1 and its default settings. To repeat them, run
`python run.py duckdb-report dev` and `python run.py duckdb-report history`.

| Share of real volume | Clickstream rows | Result | Time (s) | Peak memory (MiB) | File |
|---|---|---|---|---|---|
| 2% | 2,165,073 | finished | 5.9 | 163 | [duckdb_dev.txt](duckdb_dev.txt) |
| 100% | 107,923,388 | finished | 74.1 | 336 | [duckdb_history.txt](duckdb_history.txt) |

- **Same answers.** All 592 values match the analyst's report at 2%
  ([duckdb_vs_pandas_dev.txt](duckdb_vs_pandas_dev.txt)), and match Spark's at 2%
  ([duckdb_vs_spark_dev.txt](duckdb_vs_spark_dev.txt)) and at 100%
  ([duckdb_vs_spark_history.txt](duckdb_vs_spark_history.txt)).

## The three engines on the full history

| Engine | Limits | Result | Time (s) | Peak memory (MiB) |
|---|---|---|---|---|
| Analyst's script (Pandas) | 2 CPUs, 2,048 MiB | killed, out of memory | 35.8 | 2,107 |
| DuckDB | 2 CPUs, 2,048 MiB | finished | 74.1 | 336 |
| Spark | 4 CPUs, 6,144 MiB | finished | 141.1 | 1,634 |

- **For this report, the data was not too big for the laptop.** DuckDB finished it in 336 MiB. The
  analyst's script fails because it loads every column of every file before it filters anything.
- **This does not settle the whole question.** The report only reads and counts. Building the clean tables and
  handling triple the volume are measured separately.
- **The order of the runs may matter.** DuckDB read the full history after Spark had, so some files
  may already have been in the computer's memory. Time differences may be partly due to that.
- **One run per figure.** Treat small differences as noise. Repeated timings come with the
  performance report.

## File layouts for the events table

[layout_trial.txt](layout_trial.txt) compares files by day, by month, and by month with smaller blocks, on the events
of June to August 2026. One run of the command on 15 December 2026, with 4 CPUs and 6,144 MiB. It tries
each layout twice, in opposite orders. To repeat it, run `python run.py layout-trial`.

- **The table and the decision** are in [ADR-002](../decisions/ADR-002-table-layout.md).
- **MiB read** is everything Spark's Java process read during one query, from Linux's own counter.
- **Writing times include reading the raw files**, so they do not show the cost of writing alone.
- **Times vary between runs.** Finding a two-hour period in monthly files took 0.84 s and 0.77 s.

## Comparable ordinary days

[comparison_trial.txt](comparison_trial.txt) tests how well four methods predict hours in which no promotion ran, on the
full history. Run on 16 December 2026, with 4 CPUs and 6,144 MiB. Earlier runs gave the same figures (not saved). To repeat it,
run `python run.py comparison-trial`.

- **The tables and the decision** are in [ADR-005](../decisions/ADR-005-comparable-ordinary-days.md).
- **Middle error** means that half of the predictions were closer than this, and half were further away.
- **These are not the final promotion figures.** Finance's corrections are not applied, and the pipeline will
  calculate them again.

## Corrections

[correction_trial.txt](correction_trial.txt) shows how corrections are applied, published and kept, on a temporary
table of three made-up rows. Run on 16 December 2026, with 4 CPUs and 6,144 MiB. To repeat it, run
`python run.py correction-trial`.

- **The decision** is in [ADR-003](../decisions/ADR-003-duplicates-and-corrections.md).
- **It proves behaviour, not speed.** Three rows say nothing about how long the real tables take.

## The finished pipeline

All of these ran on 16 December 2026, one command at a time. Each one is a single run, so its time is not a measurement of the
targets. Repeated timings belong to the performance report.

| File | What it shows | To repeat it |
|---|---|---|
| [rebuild_history.txt](rebuild_history.txt) | every check of a full rebuild, with the rows read, changed and left out | `python run.py rebuild history` |
| [month_2026-03_history.txt](month_2026-03_history.txt), [month_2025-12_history.txt](month_2025-12_history.txt) | the same for one month; December 2025 has the most events | `python run.py month 2026-03` |
| [check_history.txt](check_history.txt) | the finished tables checked a second way: 2,220 values, 0 differ | `python run.py check history` |
| [test.txt](test.txt) | 23 tests of the rules on made-up rows | `python run.py test` |
| [rehearse.txt](rehearse.txt) | 13 rehearsed failures and recoveries on the practice data, and how each one ended | `python run.py rehearse` |
| [maintain_history.txt](maintain_history.txt) | files, versions and disk space of every table, before and after the clean-up | `python run.py maintain history` |
| [runs_history.txt](runs_history.txt) | the latest runs, as the recovery runbook uses them | `python run.py runs history` |
| [corrections_effect.txt](corrections_effect.txt) | figures before and after Finance's corrections | `python run.py corrections-effect` |
| [fix_impact.txt](fix_impact.txt) | what each data problem does to the promotion results | `python run.py fix-impact` |
| [promotion_results.txt](promotion_results.txt) | every promotion next to the same hours on ordinary days | `python run.py promotion-results` |
| [break_even.txt](break_even.txt) | below which cost of goods each promotion paid for itself | `python run.py break-even` |

- **The full rebuild in this file took 1,252.1 s, which is over the limit of 20 minutes.** Other programs were open on the laptop.
  The same job took 1,068.6 s at 03:26 GMT the same day, when nobody used it (not saved).
- **March 2026 took 201.5 s, which is over the limit of 3 minutes**, also with other programs open. It took 162.8 s at 05:43 GMT (not
  saved).
- **The clean-up found no small files to join** in the tables with data. Only the run log had them: 113 files became 1. Old versions
  are what takes space: the events went from 6,162.7 to 1,470.3 MiB.
- **"Changed" counts raw rows.** For example, F-03 changes 1,369,287 raw order lines. The findings count 1,274,179, because they
  leave out lines that were exported twice.

## Settings of the most expensive step

[tuning_trial_round_1.txt](tuning_trial_round_1.txt) and [tuning_trial.txt](tuning_trial.txt) clean all events and write them, with one
setting changed at a time. Run on 16 December 2026.

- **The first round stopped early.** All variants shared one Spark, and Linux ended it for lack of memory in the sixth one.
  Its five finished lines are valid. In the second round each variant had a Spark of its own.
- **Equal runs differ.** "As built" took 699 s, 721 s and 861 s ("find" plus "write"), so a smaller difference means nothing.
- **Messages that Spark writes to the error channel were removed** from the second file. All results are complete.
- The last part of the second file, about guests, now has a command of its own (next section).

## Uneven work

[uneven_work.txt](uneven_work.txt) times one question per customer, five times with and five times without guests. Run on
16 December 2026 while other programs were open. To repeat it, run `python run.py uneven-work`.

- **The decision** is in [ADR-004](../decisions/ADR-004-uneven-work.md).
- **The screenshots** show the sorting stage of the fifth run of each side in the Spark UI:
  [with guests](uneven_work_with_guests.png) and [without](uneven_work_without_guests.png). Compare "Max" with "Median" in the row
  "Duration": 52 s and 11 s with guests, 14 s and 11 s without.
