# Kloud Kart promotion history

Kloud Kart is an online retailer in Ghana. Its Head of Growth, Nana, needs to know what two years of
promotions (1 October 2024 to 30 September 2026) did to sales before setting the next budget.
The script of its analyst, Adwoa, runs out of memory on the full history. This project measures whether the
job needs distributed processing, and builds a history that can be corrected and queried.

Start with the document that answers your question:

| You want to know | Read |
|---|---|
| what the client was told | [docs/client_memo.md](docs/client_memo.md) |
| how the pipeline works | [docs/how_it_works.md](docs/how_it_works.md) |
| what was wrong with the raw data | [docs/data_findings.md](docs/data_findings.md) |
| how fast it is, and what was tried | [docs/runtime_report.md](docs/runtime_report.md) |
| why it was built this way | the six records in [decisions/](decisions) |
| what to do when a run fails | [runbooks/recovery.md](runbooks/recovery.md) |
| what was added beyond the brief | [docs/improvement.md](docs/improvement.md) |

## What you need

| Requirement | Tested with |
|---|---|
| Windows 11 Pro, macOS or Linux | Windows 11 Pro only |
| Docker with at least 4 CPUs and 8 GB of memory | Docker Engine 29.10.1, Compose v5.8.1 |
| Python 3.10 or later on your computer, to run `run.py` | Python 3.15.2 only |
| Git, to download the repository and for `run.py clean-clone` | Git 2.56.0 (2.56.0.windows.4) |
| About 30 GB of free disk, or 45 GB with the test at three times the volume | the image takes 7 GB, the raw data 2.1 GB, and the tables 2 GB after `maintain`. Before it, old versions took 13 GB |

`run.py` uses only the Python standard library, so you install nothing with `pip` yourself. Everything else runs
inside one container image, pinned by tag in [environment/docker-compose.yml](environment/docker-compose.yml).
The one extra package is pinned in [src/requirements.txt](src/requirements.txt), and `run.py` installs it inside
the container.

| Inside the container | Version |
|---|---|
| Image | `quay.io/jupyter/pyspark-notebook:2026-07-13`, digest `sha256:edec05f88e1ef33b2b13fb7a28b31a9aa6c0029ac07097f62fd95a726fd04c59` |
| Python | 3.13.14 |
| Spark | 4.1.2 |
| Java | 21.0.11 |
| Iceberg | 1.11.0 |
| DuckDB (installed by `duckdb-report` and `duckdb-rebuild`) | 2.0.1 |

`python run.py setup` prints these versions, except DuckDB, so you can compare them with your own.

## Set up

Run every command from the repository folder. On macOS or Linux, type `python3` if `python` is
not found.

1. Copy the settings template. **Never commit `.env`**: it holds your private token, and
   [.gitignore](.gitignore) blocks it.

   ```powershell
   # Windows PowerShell
   Copy-Item environment/.env.example environment/.env
   ```

   ```bash
   # macOS or Linux
   cp environment/.env.example environment/.env
   ```

2. Generate a random token, then paste it after `JUPYTER_TOKEN=` in `environment/.env`.

   ```bash
   python -c "import secrets; print(secrets.token_urlsafe(32))"
   ```

3. Start the containers. The first run downloads the image, which can take half an hour.

   ```bash
   python run.py setup
   ```

   You should see `Environment check passed` as the last line. The check stops with an error
   unless the container has exactly 4 CPUs, 6 GB of memory and no swap, because timings taken
   under other limits cannot be compared.

JupyterLab is now at `http://127.0.0.1:8888` (its login page was checked in a Chromium browser on Windows 11). Log in
with the token from your `.env`.

## Create the raw data

```bash
python run.py generate dev
python run.py generate history
```

The last line of each run should say `data/dev is ready` or `data/history is ready`, with the
file count and size from this table.

| Dataset | Volume | Files | Size on disk | Time on the test laptop |
|---|---|---|---|---|
| `dev` | 2% of the real history, for trying out code | 9,226 | 113 MB | 19 seconds |
| `history` | the full two years | 9,257 | 2.1 GB | 198 seconds |

File counts include two CSV files per dataset. The times are from one run each on 15 December
2026, read from the screen and not saved, on a laptop with 8 logical CPUs and 31.8 GB of memory, so expect yours to differ.

- **Same cohort, same data.** The generator uses `COHORT` in `environment/.env` as its seed. The
  template sets it to `cohort_1`. To use another cohort, change it before `setup`. If data already
  exists, remove it first (see [Stop, restart, remove](#stop-restart-remove)), because a finished
  dataset is kept whatever cohort made it.
- **Safe to run again.** A finished dataset is left alone. An unfinished one is removed and
  started again.
- **Read-only.** The files are write-protected once complete, because the raw exports are evidence.

## Build the clean tables

Try the practice data first. The second command works on the full history.

```bash
python run.py rebuild dev
python run.py rebuild history
```

You should see one line per check, each marked `ok`, then `complete`. On the test laptop, the practice run takes
3 to 10 minutes, depending on what else the laptop does ([command_times.txt](evidence/command_times.txt),
[clean_clone.txt](evidence/clean_clone.txt)). The full history takes about 14 minutes. If a check fails, the run stops and
readers keep the tables they had. Only the last count comes after publishing, and [the runbook](runbooks/recovery.md)
says what to do if it fails.

| Command | What it does | What you should see |
|---|---|---|
| `python run.py month 2026-03` | processes one month again, and leaves the others alone. Add `dev` for the practice data | `complete`, after 2 to 3 minutes |
| `python run.py check history` | checks the finished tables a second way | `All checks passed.` |
| `python run.py maintain history` | joins small files and removes old versions | files and versions, before and after |
| `python run.py test` | tests the cleaning rules on small made-up rows | `OK` |
| `python run.py rehearse` | tries 19 failures and recoveries on the practice tables, in 15 to 35 minutes. The rows stay the same, but the older practice files are left split by day only, until the next `rebuild dev` | `All rehearsals ended as expected.` |
| `python run.py versions history` | shows from each table's own history what readers saw | the newest 4 versions of each table |
| `python run.py clean-up history` | removes at once what a killed run left behind | how many versions and files were removed |
| `python run.py upgrade history` | changes tables of an older version of this code, without a rebuild | `complete`, also when nothing has to change |
| `python run.py runs history` | lists the latest runs | one line per run |
| `python run.py rollback RUN_ID history` | returns all tables to an older run | the tables and their versions |

- **Run only one of these at a time.** `rebuild`, `month`, `upgrade`, `maintain`, `clean-up` and `rollback` change tables.
  If one of them is active, another one stops by itself.
- **Nothing runs by itself.** You start every command by hand. Starting it every night is not part of this project.
- **A command replaces its saved output.** The documents quote the files in [evidence/](evidence), so before you commit, look
  at `git diff evidence`. To keep the old file, use `git checkout -- evidence/<file>`. Most commands on `dev` save no output.
  `rollback`, `clean-up` and commands on `triple` can add a file that is not in the list below.

Three reports read the finished tables:

```bash
python run.py promotion-results     # every promotion next to the same hours on ordinary days
python run.py break-even            # below which cost of goods each promotion paid
python run.py corrections-effect    # figures before and after Finance's corrections
```

To query the tables yourself, open JupyterLab and use `spark.table("lake.kk.events")`. The tables and
their columns are in [docs/how_it_works.md](docs/how_it_works.md).

## Prove that a fresh copy works

```bash
python run.py clean-clone
```

Commit your changes first, because this tests the last commit. If the code has changes that are not committed, it
stops and lists them. It copies the commit into a temporary folder, with its own containers, ports and token. There it
sets up everything, builds and checks the practice tables, runs the tests, and repeats the steps that must be safe to
repeat. Your own tables are not used. The saved run took about 11 minutes on the test laptop. A run while other
programs were busy took 26 minutes. You should see `The clean clone works.` The result is saved in
`evidence/clean_clone.txt`.

## Measure the analyst's script

```bash
python run.py baseline-scales
python run.py baseline history
```

The first command takes about 4 minutes and finds the largest volume the script survives on a
laptop with 2 CPUs and 2 GB of memory. It creates three more small datasets. The second runs the
full history, where you should see `killed by Linux for running out of memory`. That is the
expected result, so the command itself still ends normally.

The script survives 2.5% of the real volume and is killed at 3%. The measurements are in
[evidence/README.md](evidence/README.md).

## Measure the same report in Spark

```bash
python run.py spark-report dev
python run.py spark-report history
```

The first takes about a minute and a half and should end with `592 values: 0 differences`, which
means Spark gives the same numbers as the analyst's script. The comparison needs the report that
`baseline-scales` creates. The second took 141 seconds on the test laptop and ends with
`No comparison`, because the analyst's script never finishes the full history.

## Measure the same report in DuckDB

```bash
python run.py duckdb-report dev
python run.py duckdb-report history
```

This runs under the same 2 CPUs and 2 GB as the analyst's script. It needs an internet connection
to install DuckDB. The first took 6 seconds and the second 74 seconds on the test laptop, plus
about 30 seconds each to prepare. Run `spark-report` first: both should then report
`592 values: 0 differences` against Spark's numbers.

The three engines are compared in [evidence/README.md](evidence/README.md#the-three-engines-on-the-full-history).

## Profile the raw data

```bash
python run.py profile
```

This runs [src/profiling/profile_sources.ipynb](src/profiling/profile_sources.ipynb) from a fresh
start on the full history and saves the results inside it. The notebook only looks: it changes no
data and shows counts, never customer rows. You can also open it in JupyterLab, under
`work/profiling`.

Run `python run.py spark-report history` first, because check 5 reads the report it creates. The notebook took
between 26 and 35 minutes on the test laptop ([command_times.txt](evidence/command_times.txt)). Before you run
it, shut down any notebook left open in JupyterLab (**Kernel > Shut Down All Kernels**), because two copies of
Spark may not fit in 6 GB.

## Compare file layouts

```bash
python run.py layout-trial
```

This stores three real months of events in three ways, in a temporary table, and measures each one. It took
about 13 minutes on the test laptop. You should see `All layouts gave the same answers` near the end. The
results are saved in `evidence/layout_trial.txt`, and [ADR-002](decisions/ADR-002-table-layout.md) explains the
choice.

## Measure settings, fixes and volume

These experiments need the finished tables of `rebuild history`.

| Command | What it measures | Time |
|---|---|---|
| `python run.py tuning-trial` | the most expensive step, with one setting changed at a time | 94 minutes |
| `python run.py fix-impact` | what each data problem does to the promotion results | 3 to 6 minutes |
| `python run.py recent-days-trial` | how to store the last 90 days for questions by day and category | 10 minutes |
| `python run.py uneven-work` | whether one customer number with far more rows than the others slows the work down | 14 minutes |
| `python run.py repeat-runs` | the rebuild and two months, one cold and five warm runs each. Leave the laptop alone meanwhile | 109 minutes |
| `python run.py triple` | nothing yet: it creates `data/triple`, with three times the rows | 2 minutes |
| `python run.py rebuild triple` | the whole pipeline at three times the volume | 37 minutes |
| `python run.py duckdb-rebuild history` | the same clean tables, built by DuckDB and compared | 6 minutes |

Add `--laptop` to the last command to give DuckDB 2 threads and 1.5 GB instead of 4 and 5 GB. The results are in
[docs/runtime_report.md](docs/runtime_report.md) and [ADR-001](decisions/ADR-001-distributed-processing.md).

## Test the comparison with ordinary days

```bash
python run.py comparison-trial
```

This tests four ways to choose the ordinary days a promotion is compared with. It took about 4 minutes on the
test laptop. You should see a table of errors for the four methods. The results are saved in
`evidence/comparison_trial.txt`, and [ADR-005](decisions/ADR-005-comparable-ordinary-days.md) explains the
choice.

## Try the corrections

```bash
python run.py correction-trial
```

This tries how Finance's corrections are applied, published and kept, on a temporary table of three rows. It
took about a minute on the test laptop. You should see eleven steps and `All steps behaved as expected`. The
results are saved in `evidence/correction_trial.txt`, and
[ADR-003](decisions/ADR-003-duplicates-and-corrections.md) explains the choice.

## The raw data

Each dataset is a folder under `/home/jovyan/data` in the container, with four parts.

| Folder | What it holds |
|---|---|
| `clickstream/` | every shopper event: views, searches, cart adds, wishlists, purchases (Parquet) |
| `orders/` | every order line (Parquet) |
| `reference/` | the product catalogue (Parquet) and `promotions.csv`, marketing's calendar |
| `corrections/` | `finance_corrections.csv`, Finance's list of order corrections |

The data is synthetic. It stays in Docker volumes on your computer, and git ignores every CSV
and Parquet file.

## Files in this repository

```
m05a-kloudkartbatch/
  README.md                     this file
  run.py                        the one script you run
  check_clean_clone.py          proves that a fresh copy works, through `run.py clean-clone`
  .gitattributes                keeps line endings the same on every system
  .gitignore                    keeps secrets, data and logs out of git
  environment/                  files provided with the lab
    .env.example                settings template (edited: cohort, project name, code folder)
    docker-compose.yml          the containers and their limits
    spark-defaults.conf         Spark and Iceberg settings
    generate_history.py         creates the raw data
    analyst_promo_report.py     the analyst's original script
  docs/                         documents
    client_memo.md              what the client was told, on one page
    data_findings.md            every problem in the raw data, ranked by risk to the decision
    how_it_works.md             the design: the workflow, the clean tables and their checks
    improvement.md              the break-even report, added beyond the brief
    runtime_report.md           the two time limits: method, results, and what was tried
    workflow.drawio             the workflow diagram, to edit at app.diagrams.net
    workflow.svg                the same diagram as a picture
    fix_records/                one record per problem: before, change, result, proof
      01_laptop_runs_out_of_memory.md
                                why the analyst's report is killed, and what finishes
      02_untrusted_history.md   from raw exports to one clean history
      03_promotion_lift_not_visible.md
                                promotions compared with ordinary days
      04_finance_corrections.md the corrections, with figures before and after
      05_rebuild_and_month_targets.md
                                how the rebuild and one month became faster
      06_requirements_change.md the last 90 days by category, and a reason per correction
  decisions/                    one record per design decision
    ADR-001-distributed-processing.md
                                whether several computers are needed
    ADR-002-table-layout.md     how the tables are split into files
    ADR-003-duplicates-and-corrections.md
                                which copy is kept, and how corrections are applied
    ADR-004-uneven-work.md      why guests get no special treatment
    ADR-005-comparable-ordinary-days.md
                                which days a promotion is compared with
    ADR-006-recent-days-and-reasons.md
                                the two changes to tables already in use
  runbooks/                     instructions for a failed run
    recovery.md                 what to do when a run fails
  drills/                       scripts that cause an incident on purpose
    drill_1.sh                  drill 1: kills a month run while it writes, then recovers it
    drill_2.sh                  drill 2: drops an export with a changed column, then recovers
  postmortems/                  one report per incident
    README.md                   what a report must contain, and the list of reports
    2026-12-19-killed-month-run.md
                                drill 1: a run killed while it wrote, and the recovery
    2026-12-19-changed-column.md
                                drill 2: a new export with a renamed column
  src/                          code that runs inside the container
    requirements.txt            packages added to the image, with exact versions
    pipeline/                   the pipeline itself
      __init__.py               marks the folder as a Python package
      main.py                   runs the seven stages in order
      config.py                 names, dates and paths that several files share
      contracts.py              the columns of every source and every table
      extract.py                stage 1: checks and reads the raw files
      transform.py              stage 2: one fix per finding
      load.py                   stages 3 and 6: hidden branches and publishing
      corrections.py            stage 4: applies Finance's corrections
      promotions.py             stage 5: promotions against ordinary days
      checks.py                 the checks on finished rows
      run_log.py                writes the log, and allows one run at a time
      upgrade.py                changes existing tables without a rebuild
      maintain.py               regular maintenance, and the clean-up after a killed run
      recover.py                lists runs and versions, and rolls back
    reporting/                  reports that read the finished tables
      promotion_results.py      every promotion next to ordinary days
      break_even.py             below which cost of goods a promotion paid
      corrections_effect.py     figures before and after Finance's list
    checks/                     tests and second opinions
      check_environment.py      checks the limits, the versions and Iceberg
      compare_reports.py        checks that two promotion reports agree
      test_pipeline.py          tests the rules on small made-up rows
      verify_tables.py          checks the finished tables a second way
      rehearse_failures.py      kills runs and damages exports on purpose
    experiments/                measurements, not part of the pipeline
      measure_command.py        measures the time and peak memory of any command
      spark_promo_report.py     the analyst's report, same logic, run by Spark
      duckdb_promo_report.py    the analyst's report, same logic, run by DuckDB
      stage_metrics.py          prints the Spark UI's figures for each stage
      layout_trial.py           compares monthly and daily files for events
      recent_days_trial.py      compares layouts for the last 90 days
      comparison_trial.py       tests which ordinary days to compare with
      correction_trial.py       tries how corrections are applied, on three rows
      fix_impact.py             switches off one fix at a time
      tuning_trial.py           changes one Spark setting at a time
      uneven_work.py            measures a question with and without guests
      repeat_runs.py            times the rebuild and two months several times
      triple_volume.py          makes three times the raw data
      duckdb_rebuild.py         builds the clean tables with DuckDB
      compare_rebuilds.py       checks DuckDB's tables against the pipeline's
    profiling/                  a first look at the raw data
      profile_sources.ipynb     looks at every raw source, one check per section
  evidence/                     saved measurements, all explained in its README.md
    README.md                   index, with the results in tables
    pandas_scale_1pct.txt       the analyst's script at 1% of the real volume
    pandas_dev.txt              at 2%
    pandas_scale_2_5pct.txt     at 2.5%
    pandas_scale_3pct.txt       at 3%
    pandas_history.txt          at 100%
    spark_dev.txt               the same report in Spark at 2%
    spark_history.txt           at 100%
    spark_history_stages.png    Spark UI: the stages of the report at 100%
    spark_vs_pandas_dev.txt     Spark's numbers against the analyst's at 2%
    duckdb_dev.txt              the same report in DuckDB at 2%
    duckdb_history.txt          at 100%
    duckdb_vs_pandas_dev.txt    DuckDB's numbers against the analyst's at 2%
    duckdb_vs_spark_dev.txt     DuckDB's numbers against Spark's at 2%
    duckdb_vs_spark_history.txt DuckDB's numbers against Spark's at 100%
    layout_trial.txt            three file layouts compared on three months
    recent_days_trial.txt       layouts compared on the last 90 days
    comparison_trial.txt        four ways to choose ordinary days, tested
    correction_trial.txt        corrections applied, published and kept, step by step
    rebuild_history.txt         a full rebuild
    month_2024-10_history.txt   one month: October 2024
    month_2025-07_history.txt   July 2025
    month_2025-11_history.txt   November 2025
    month_2025-12_history.txt   December 2025, the month with the most events
    month_2026-03_history.txt   March 2026, the month that Finance corrected
    month_2026-09_history.txt   September 2026
    check_history.txt           the finished tables, checked a second way
    command_times.txt           how long two commands took that save no output
    test.txt                    the tests of the rules
    clean_clone.txt             setup, build and checks in a fresh copy
    rehearse.txt                the rehearsed failures
    drill_1/                    every screen of drill 1, numbered in the order it was taken
      01_runs_before.txt        the runs before the drill
      02_versions_before.txt    the versions of every table before the drill
      03_promotion_results_before.txt
                                Nana's figures before the drill
      04_killed_run.txt         the run of November 2025 that was killed
      05_kill.txt               when it was killed
      06_runs_after_kill.txt    runbook section 1: the run list
      07_versions_after_kill.txt
                                the tables' own history: no new version of a curated table
      08_files_written_before_the_kill.txt
                                how many files of events the dead run had written
      09_clean_up.txt           runbook section 5: what the clean-up removed
      10_versions_after_clean_up.txt
                                the history without the dead run's branch
      11_month_again.txt        runbook section 3: the same month again
      12_check.txt              the tables checked a second way
      13_promotion_results_after.txt
                                Nana's figures after the recovery: identical
      14_runs_after.txt         the run list after the recovery
      15_versions_after.txt     the history after the recovery
      second_try/               the second try: the same 15 file names as above
      first_try/                the first try: the same file names, but
                                08_runs_with_new_message.txt in place of
                                08_files_written_before_the_kill.txt
    drill_2/                    every screen of drill 2, numbered in the order it was taken
      01_runs_before.txt        the runs before the drill
      02_versions_before.txt    the versions of every table before the drill
      03_promotion_results_before.txt
                                Nana's figures before the drill
      04_new_export.txt         the new export and its changed column
      05_month_run.txt          the run that stopped, with its message
      06_runs_after.txt         runbook section 1: the run list
      07_versions_after.txt     the tables' own history: no new version of a curated table
      08_set_aside_first_attempt.txt
                                the first command to move the export aside: refused
      08_set_aside.txt          the corrected command
      09_month_again.txt        runbook section 3: the same month again
      10_check.txt              the tables checked a second way
      11_promotion_results_after.txt
                                Nana's figures after the recovery: identical
      12_runs_after.txt         the run list after the recovery
      13_versions_after.txt     the versions after the recovery
      14_set_aside.txt          the folders and the note in set_aside/
      15_compare_with_saved_results.txt
                                Nana's figures compared with promotion_results.txt
    maintain_history.txt        maintenance: files and versions before and after
    runs_history.txt            the latest runs
    set_aside_command_test.txt  runbook section 8 tested on empty test folders
    versions_history.txt        the newest versions of every table
    upgrade_history_first_run.txt
                                the change of the existing tables
    upgrade_history.txt         the same command again: nothing changes
    corrections_effect.txt      figures before and after Finance's corrections
    fix_impact.txt              what each data problem does to the results
    promotion_results.txt       every promotion next to ordinary days
    break_even.txt              below which cost each promotion paid
    tuning_trial_round_1.txt    Spark settings and layouts, first round
    tuning_trial.txt            second round
    speed_changes.txt           every timing behind the speed changes
    rebuild_limit.txt           what the rebuild waits for
    rebuild_longest_stage.png
                                Spark UI: the longest stage of the last timed rebuild
    repeat_runs.txt             the final timings
    uneven_work.txt             a question with and without guests
    uneven_work_with_guests.png Spark UI, with guests
    uneven_work_without_guests.png
                                Spark UI, without guests
    triple_volume.txt           making three times the data
    rebuild_triple.txt          the pipeline at three times the volume
    check_triple.txt            those tables, checked a second way
    duckdb_rebuild_dev.txt      DuckDB builds the tables: practice data
    duckdb_rebuild_history.txt  the full history
    duckdb_rebuild_history_compared.txt
                                its rows against the pipeline
    duckdb_rebuild_history_laptop.txt
                                with a laptop's limits
    duckdb_rebuild_history_laptop_compared.txt
                                its rows against the pipeline
    duckdb_rebuild_triple.txt   three times the volume
    duckdb_rebuild_triple_compared.txt
                                its rows against the pipeline
    duckdb_rebuild_triple_laptop.txt
                                with a laptop's limits: out of memory
    duckdb_rebuild_triple_laptop_compared.txt
                                so there is nothing to compare
```

`run.py` also writes `logs/run.log` on your computer: one line per command with its start time (GMT), duration
in seconds and outcome. The reports themselves are written to `src/<engine>_report_<dataset>.csv`. Git ignores
both, because no data file is ever committed.

## Stop, restart, remove

```bash
docker compose -f environment/docker-compose.yml stop
```

Run `python run.py setup` to start again. Your data is kept.

The next command also deletes the raw data and every table. You would have to generate them again.

```bash
docker compose -f environment/docker-compose.yml down --volumes
```

## Troubleshooting

| You see | Do this |
|---|---|
| `set JUPYTER_TOKEN in .env` | add your token to `environment/.env` and save the file |
| `FileNotFoundError` from `run.py` | install Docker, or Git if the command was `clean-clone`. Then open a new terminal |
| `port is already allocated` | change that port in `environment/.env` |
| `No module named 'pandas'` in the notebook | it is running on your computer's Python. Open it in JupyterLab at http://127.0.0.1:8888 instead |
| files are locked, and the repository is inside OneDrive | pause OneDrive syncing while you work |

For any other failure, fix the reported cause and run the same command again.
