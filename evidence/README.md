# Evidence

Saved output of the project's own commands. Every file holds counts, timings and messages only,
never customer rows. Times are GMT. All runs used the test laptop described in the main
[README](../README.md#create-the-raw-data), with the raw data of cohort `cohort_1`.

- **Peak memory** is the peak of the largest single process. Spark also runs a small Python process
  beside its main one, so its true total is somewhat higher than shown.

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
- **Peak above the limit:** the killed runs show about 60 MiB more than the 2,048 MiB limit. Peak memory is what the
  process held, including shared library code that Linux does not charge to this container.
- **One run per size.** Times vary between runs, so treat small differences as noise.
- **File name:** the saved output shows `baseline_report_*.csv`. `run.py` now names the same
  report `pandas_report_*.csv`.

## The same report in Spark

`src/experiments/spark_promo_report.py` keeps the analyst's logic and changes only the engine. Limits: 4 CPUs,
6,144 MiB of memory, no swap. One run per size on 15 December 2026, with Spark's default settings. To repeat
them, run `python run.py spark-report dev` and `python run.py spark-report history`.

| Share of real volume | Clickstream rows | Result | Time (s) | Peak memory (MiB) | Disk spill (MiB) | File |
|---|---|---|---|---|---|---|
| 2% | 2,165,073 | finished | 84.7 | 1,197 | 0 | [spark_dev.txt](spark_dev.txt) |
| 100% | 107,923,388 | finished | 141.1 | 1,634 | 0 | [spark_history.txt](spark_history.txt) |

- **Same answers.** At 2%, all 592 values for the 74 promotions match the analyst's report
  ([spark_vs_pandas_dev.txt](spark_vs_pandas_dev.txt)). At 100% the analyst's script never
  finishes, so Spark is compared with DuckDB (next section).
- **Do not use these promotion figures.** The report keeps the analyst's logic, and [the data
  findings](../docs/data_findings.md) show that it gives wrong numbers. For example, 43 of the 74 promotions
  show zero views.
- **The time barely follows the volume.** 100% has 50 times the rows of 2% (107,923,388 / 2,165,073)
  but took 1.7 times as long (141.1 / 84.7). Both have about 9,200 clickstream files, so opening
  files is the likely fixed cost. This is an inference and was not tested on its own.
- **Little data moves between stages.** The largest shuffle at 100% is 2.8 MiB, because each stage
  adds up its own totals first.
- **Uneven tasks.** In the clickstream stage (stage 5) at 100%, the median task took 0.45 s and the
  longest 16.20 s.
- **The `input` column is not bytes scanned.** It shows 22.6 MiB at 100%, which is about the size of the Parquet
  footers. The columns themselves are far larger.
- **Screenshot:** [spark_history_stages.png](spark_history_stages.png) shows the stages of the run at 100% in the Spark UI.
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
  handling triple the volume are measured [further below](#three-times-the-volume-and-a-second-engine).
- **The order of the runs may matter.** DuckDB read the full history after Spark had, so some files
  may already have been in the computer's memory. Time differences may be partly due to that.
- **One run per figure.** Treat small differences as noise. The repeated timings in this folder are
  about the pipeline, not about this report.

## File layouts for the events table

[layout_trial.txt](layout_trial.txt) compares files by day, by month, and by month with smaller blocks, on the events
of June to August 2026. One run of the command on 15 December 2026, with 4 CPUs and 6,144 MiB. It tries
each layout twice, in opposite orders. To repeat it, run `python run.py layout-trial`.

- **The table and the decision** are in [ADR-002](../decisions/ADR-002-table-layout.md).
- **MiB read** is everything Spark's Java process read during one query, from Linux's own counter.
- **Writing times include reading the raw files**, so they do not show the cost of writing alone.
- **Times vary between runs.** Finding a two-hour period in monthly files took 0.84 s and 0.77 s.

## Comparable ordinary days

[comparison_trial.txt](comparison_trial.txt) tests how well four methods predict hours in which no promotion
ran, on the full history. Run on 16 December 2026, with 4 CPUs and 6,144 MiB. To repeat it, run
`python run.py comparison-trial`.

- **The tables and the decision** are in [ADR-005](../decisions/ADR-005-comparable-ordinary-days.md).
- **Middle error** means that half of the predictions were closer than this, and half were further away.
- **These are not the final promotion figures.** Finance's corrections are not applied. The final ones are in
  [promotion_results.txt](promotion_results.txt).

## Corrections

[correction_trial.txt](correction_trial.txt) shows how corrections are applied, published and kept, on a temporary
table of three made-up rows. Run on 16 December 2026, with 4 CPUs and 6,144 MiB. To repeat it, run
`python run.py correction-trial`.

- **The decision** is in [ADR-003](../decisions/ADR-003-duplicates-and-corrections.md).
- **It proves behaviour, not speed.** Three rows say nothing about how long the real tables take.

## The finished pipeline

These ran on 16 and 17 December 2026, one command at a time. The tests, the rehearsals and the clean clone ran
again on 19 December, after drill 1 changed the code. The line "Started" in each file gives the date, or the first
line in clean_clone.txt.
Each one is a single run, so its time is not a measurement of the targets. The repeated timings are in
[repeat_runs.txt](repeat_runs.txt), explained in the next section.

| File | What it shows | To repeat it |
|---|---|---|
| [rebuild_history.txt](rebuild_history.txt) | every check of a full rebuild, with the rows read, changed and left out | `python run.py rebuild history` |
| [month_2026-03_history.txt](month_2026-03_history.txt), [month_2025-12_history.txt](month_2025-12_history.txt) | the same for one month; December 2025 has the most events | `python run.py month 2026-03` |
| [month_2024-10_history.txt](month_2024-10_history.txt), [month_2025-07_history.txt](month_2025-07_history.txt), [month_2025-11_history.txt](month_2025-11_history.txt), [month_2026-09_history.txt](month_2026-09_history.txt) | four months with unusual exports: the first, the one with the silent days, the one that was sent twice, and the last | `python run.py month 2024-10` |
| [check_history.txt](check_history.txt) | the finished tables checked a second way: 2,220 values, 0 differ | `python run.py check history` |
| [test.txt](test.txt) | 36 tests of the rules on made-up rows | `python run.py test` |
| [command_times.txt](command_times.txt) | how long the practice rebuild and the notebook took, from the log that `run.py` keeps | copied by hand from `logs/run.log` |
| [clean_clone.txt](clean_clone.txt) | setup, build, checks, tests, one month and maintenance in a fresh copy of the repository, on the practice data | `python run.py clean-clone` |
| [set_aside_command_test.txt](set_aside_command_test.txt) | the command of runbook section 8, copied from the runbook, used twice in a row on empty test folders and once with a wrong name, then the test folders removed | the commands are in the file; not part of `run.py` |
| [rehearse.txt](rehearse.txt) | 19 rehearsed failures and recoveries on the practice data, and how each one ended | `python run.py rehearse` |
| [maintain_history.txt](maintain_history.txt) | files, versions and disk space of every table, before and after the clean-up | `python run.py maintain history` |
| [upgrade_history_first_run.txt](upgrade_history_first_run.txt) | the two changes to the existing tables: which files stayed, and that the answers are the same | not repeatable: the tables are changed now |
| [upgrade_history.txt](upgrade_history.txt) | the same command a second time: 0 lines changed | `python run.py upgrade history` |
| [versions_history.txt](versions_history.txt) | the newest versions of every table, and whether readers ever saw them | `python run.py versions history` |
| [runs_history.txt](runs_history.txt) | the latest runs, as the recovery runbook uses them | `python run.py runs history` |
| [corrections_effect.txt](corrections_effect.txt) | figures before and after Finance's corrections | `python run.py corrections-effect` |
| [fix_impact.txt](fix_impact.txt) | what each data problem does to the promotion results | `python run.py fix-impact` |
| [promotion_results.txt](promotion_results.txt) | every promotion next to the same hours on ordinary days | `python run.py promotion-results` |
| [break_even.txt](break_even.txt) | below which cost of goods each promotion paid for itself, and how many paid for the whole shop | `python run.py break-even` |

- **The single runs here are slower than the repeated timings**, but inside the limits. The rebuild took 990.5 s,
  December 2025 160.8 s and March 2026 125.0 s. [The runtime report](../docs/runtime_report.md#results) counts them
  too.
- **One check is newer than some files.** "No value is empty in the ..." was added on 17 December 2026. The rebuild,
  December 2025 and March 2026 were saved before it. The other four months were run again with it, on the same three
  lists, and it passed.
- **The clean-up found no small files to join** in the tables with data. Only the run log had them: 203 files became
  1. Its old files stay on disk until they are a day old, so it still took 110.5 MiB. Old versions are what takes
  space: the events went from 13,003.4 to 1,563.8 MiB. That still holds two complete versions, because the last two
  runs can be restored.
- **No lost files were left** on the full history, so that part of the clean-up shows 0. The rehearsal leaves some on
  purpose and removes them.
- **"Changed" counts raw rows.** For example, F-03 changes 1,369,287 raw order lines. The findings count 1,274,179,
  because they leave out lines that were exported twice.

## Drill 1: a run killed while it wrote

The files in [drill_1/](drill_1/) are the screens of a practice drill on the full history, on 19 December 2026, made by
[drills/drill_1.sh](../drills/drill_1.sh) and numbered in the order they were taken. A run of November 2025 was killed
as soon as its first data file of `events` was on disk, then recovered with [the runbook](../runbooks/recovery.md).
What they show, and what changed because of them, is in
[the post-mortem](../postmortems/2026-12-19-killed-month-run.md).

- **Before and after:** Nana's figures in `03_promotion_results_before.txt` and `13_promotion_results_after.txt` are
  identical, and identical to [promotion_results.txt](promotion_results.txt).
- **What readers saw:** `07_versions_after_kill.txt` shows no new version of any curated table (the run log records
  the run, as intended), while `08_files_written_before_the_kill.txt` counts 51 files of `events` that the dead run
  had written.
- **Two time lines:** each file except `05_kill.txt` and `08_files_written_before_the_kill.txt` starts with "Captured",
  when the script began the command, and "Started", when the measurement began.
- **The files that the drill's commands overwrite**, such as [runs_history.txt](runs_history.txt), were put back to their
  earlier content by the script. The drill's own copies are in this folder.
- **Two earlier tries** are in [drill_1/first_try/](drill_1/first_try/) and
  [drill_1/second_try/](drill_1/second_try/). Their kill did not hit a file being written. They ran earlier copies of
  the script. The second one's `05_kill.txt` counts its delay from when the script saw the last check, 32 s before the
  kill. The first one labelled both time lines "Started". Its `04_killed_run.txt` ends with `Exit code 0`, although
  the run failed, as its measurement says: that copy waited for the run without naming it, and such a wait returns 0.
  The post-mortem explains both tries.
- **To repeat it:** `bash drills/drill_1.sh` (on Windows in Git Bash), after a complete full rebuild. About 15 minutes.

## Drill 2: a new export with a changed column

The files in [drill_2/](drill_2/) are the screens of a practice drill on the full history, on 19 December 2026, made by
[drills/drill_2.sh](../drills/drill_2.sh) (in an earlier form that its header describes) and numbered in the order
they were taken. A copy of the newest export of
orders, with `discount_ghs` renamed to `discount`, was dropped in a new folder of the history. The pipeline refused
it, and it was set aside with [the runbook](../runbooks/recovery.md). What they show, and what changed because of
them, is in [the post-mortem](../postmortems/2026-12-19-changed-column.md).

- **The stop:** `05_month_run.txt` holds, just before the measurement, the message that names the file and both
  columns. It came before any row was read.
- **What readers saw:** between `02_versions_before.txt` and `07_versions_after.txt`, no curated table has a new
  version.
- **Before and after:** Nana's figures in `03_promotion_results_before.txt` and `11_promotion_results_after.txt` are
  identical, and identical to [promotion_results.txt](promotion_results.txt).
- **Two files numbered 08:** the first command to move the export failed with `Permission denied`
  (`08_set_aside_first_attempt.txt`, renamed by hand). The corrected one is `08_set_aside.txt`. Steps 08 to 12 were run by a
  copy of the script's lines from step 08 on, so files 01 to 07 come from the first run.
- **Files 13 to 15:** captured after the drill at 21:15 GMT, with no run in between: the versions after the recovery,
  the folders and the note in `set_aside/`, and Nana's figures compared with [promotion_results.txt](promotion_results.txt)
  (`15_compare_with_saved_results.txt`).
- **Two time lines:** each file of `run.py` output starts with "Captured", when the script began the command, and
  "Started", when the measurement began.
- **To repeat it:** `bash drills/drill_2.sh` (on Windows in Git Bash), after a complete full rebuild. About 12 minutes: the
  drill ran from 20:54:10 to 21:05:34 GMT on 19 December 2026 on the test laptop.
  It leaves the export in `/home/jovyan/data/set_aside/orders/`. It refuses to start if
  today's folder is already there: then give another day, for example `NEW_DAY=2099-01-01 bash drills/drill_2.sh`.
  `CHANGE=type` or `CHANGE=add` chooses the change instead of chance.

## Final timings and what made them faster

[The runtime report](../docs/runtime_report.md) explains these files and has the tables.

| File | What it shows | To repeat it |
|---|---|---|
| [repeat_runs.txt](repeat_runs.txt) | the rebuild and two months, one cold and five warm runs each, on a quiet laptop | `python run.py repeat-runs` |
| [speed_changes.txt](speed_changes.txt) | each speed change against the version before it | not one command: the versions were copies of the code |
| [rebuild_limit.txt](rebuild_limit.txt) | what three full rebuilds were waiting for, from Spark's own event logs | not one command |

- **Screenshot:** [rebuild_longest_stage.png](rebuild_longest_stage.png) shows the longest stage of the last timed
  rebuild (started 20:09 GMT) in the Spark UI. "Spill" is data that did not fit in memory and went through the disk.
- **`speed_changes.txt` and `rebuild_limit.txt` were put together by hand** from the output of the runs. The numbers
  are copied, not rounded again.

## Three times the volume, and a second engine

Run on 16 December 2026 between 20:23 and 21:40 GMT, one after the other, on a quiet laptop. The practice run
(`duckdb_rebuild_dev.txt`) is from 17 December, and its comparison with the pipeline is shown on the screen but not
saved. The decision is in [ADR-001](../decisions/ADR-001-distributed-processing.md).

| File | What it shows | To repeat it |
|---|---|---|
| [triple_volume.txt](triple_volume.txt) | making the data: the shop and two copies of it | `python run.py triple` |
| [rebuild_triple.txt](rebuild_triple.txt) | the whole pipeline on it, with every check | `python run.py rebuild triple` |
| [check_triple.txt](check_triple.txt) | those tables checked a second way | `python run.py check triple` |
| [duckdb_rebuild_dev.txt](duckdb_rebuild_dev.txt) | DuckDB builds the same tables from the practice data | `python run.py duckdb-rebuild dev` |
| [duckdb_rebuild_history.txt](duckdb_rebuild_history.txt), [compared](duckdb_rebuild_history_compared.txt) | the same from the full history, then its rows against the pipeline's | `python run.py duckdb-rebuild history` |
| [duckdb_rebuild_history_laptop.txt](duckdb_rebuild_history_laptop.txt), [compared](duckdb_rebuild_history_laptop_compared.txt) | the same with 2 threads and 1.5 GB | add `--laptop` |
| [duckdb_rebuild_triple.txt](duckdb_rebuild_triple.txt), [compared](duckdb_rebuild_triple_compared.txt) | three times the volume (compared on 16 December, before the check for results that only one rebuild has was added; the full-history comparison was run again with it on 19 December) | `python run.py duckdb-rebuild triple` |
| [duckdb_rebuild_triple_laptop.txt](duckdb_rebuild_triple_laptop.txt), [compared](duckdb_rebuild_triple_laptop_compared.txt) | three times the volume with 2 threads and 1.5 GB: out of memory, so there is nothing to compare | add `--laptop` |

- **"Result finished" in the last pair** means that the test ended normally. The line above it holds the real result,
  `OUT OF MEMORY`.
- **The line "Limits" shows the container.** With `--laptop`, the smaller limits are set inside DuckDB and shown in
  its first line.
- **"OUT OF MEMORY ... 1.3 GiB"** is DuckDB's own limit: 1,500 MB are about 1.4 GiB, and it leaves a little unused.

## File layouts for the last 90 days

[recent_days_trial.txt](recent_days_trial.txt) compares ways to store the last 90 days, for questions by day and
category. One run of the command on 16 December 2026, which tries each layout twice, in opposite orders. To repeat it,
run `python run.py recent-days-trial`.

- **The tables and the decision** are in [ADR-006](../decisions/ADR-006-recent-days-and-reasons.md).

## Settings of the most expensive step

[tuning_trial_round_1.txt](tuning_trial_round_1.txt) and [tuning_trial.txt](tuning_trial.txt) clean all events and
write them, with one setting changed at a time. Run on 16 December 2026.

- **The first round stopped early.** All variants shared one Spark, and Linux ended it for lack of memory in the sixth one.
  Its five finished lines are valid. In the second round each variant had a Spark of its own.
- **Equal runs differ.** "As built" took 699 s, 721 s and 861 s ("find" plus "write"), so a smaller difference means nothing.
- **Messages that Spark writes to the error channel were removed** from the second file. All results are complete.
- The last part of the second file, about guests, now has a command of its own (next section).

## Uneven work

[uneven_work.txt](uneven_work.txt) times one question per customer, five times with and five times without guests. Run on
16 December 2026 while other programs were open. To repeat it, run `python run.py uneven-work`.

- **The decision** is in [ADR-004](../decisions/ADR-004-uneven-work.md).
- **The screenshots** show the sorting stage of the fifth run of each side in the Spark UI: [with
  guests](uneven_work_with_guests.png) and [without](uneven_work_without_guests.png). Compare "Max" with
  "Median" in the row "Duration": 52 s and 11 s with guests, 14 s and 11 s without.
