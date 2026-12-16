# Kloud Kart promotion history

Kloud Kart is an online retailer in Ghana. Its Head of Growth needs to know what two years of
promotions (1 October 2024 to 30 September 2026) did to sales before setting the next budget.
The analyst's script runs out of memory on the full history. This project measures whether the
job needs distributed processing, and will build a history that can be corrected and queried.

**Status:** the environment and the raw data are ready, and the analyst's report has been
measured in its original form, in Spark and in DuckDB. The raw data has been profiled, and the
problems found are listed in [docs/data_findings.md](docs/data_findings.md). The clean tables
are designed in [docs/how_it_works.md](docs/how_it_works.md). The pipeline is
not built yet. This README describes only what exists today.

## What you need

| Requirement | Tested with |
|---|---|
| Windows 11 Pro, macOS or Linux | Windows 11 Pro only |
| Docker with at least 4 CPUs and 8 GB of memory | Docker Engine 29.10.1, Compose v5.8.1 |
| Python 3.10 or later on your computer, to run `run.py` | Python 3.15.2 |
| About 15 GB of free disk | the image takes 7 GB, the raw data 2.2 GB |

`run.py` uses only the Python standard library, so you install nothing with `pip` yourself.
Everything else runs inside one container image, pinned by tag in
[environment/docker-compose.yml](environment/docker-compose.yml). The one extra package is pinned
in [src/requirements.txt](src/requirements.txt), and `run.py` installs it inside the container.

| Inside the container | Version |
|---|---|
| Image | `quay.io/jupyter/pyspark-notebook:2026-07-13` |
| Python | 3.13.14 |
| Spark | 4.1.2 |
| Java | 21.0.11 |
| Iceberg | 1.11.0 |
| DuckDB (installed by `duckdb-report`) | 2.0.1 |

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

JupyterLab is now at `http://localhost:8888`. Log in with the token from your `.env`.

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
2026 on a laptop with 8 logical CPUs and 31.8 GB of memory, so expect yours to differ.

- **Same cohort, same data.** The generator uses `COHORT` in `environment/.env` as its seed. The
  template sets it to `cohort_1`. To use another cohort, change it before `setup`. If data already
  exists, remove it first (see [Stop, restart, remove](#stop-restart-remove)), because a finished
  dataset is kept whatever cohort made it.
- **Safe to run again.** A finished dataset is left alone. An unfinished one is removed and
  started again.
- **Read-only.** The files are write-protected once complete, because the raw exports are evidence.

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

Run `python run.py spark-report history` first, because check 5 reads the report it creates. The
notebook took between 26 and 35 minutes on the test laptop. Before you run it, shut down any notebook left open in
JupyterLab (**Kernel > Shut Down All Kernels**), because two copies of Spark may not fit in 6 GB.

## Compare file layouts

```bash
python run.py layout-trial
```

This stores three real months of events in three ways, in a temporary table, and measures each one. It took
about 13 minutes on the test laptop. You should see `All layouts gave the same answers` near the end. The
results are saved in `evidence/layout_trial.txt`, and
[ADR-002](decisions/ADR-002-table-layout.md) explains the choice.

## Test the comparison with ordinary days

```bash
python run.py comparison-trial
```

This tests four ways to choose the ordinary days a promotion is compared with. It took about 5 minutes on the
test laptop. You should see a table of errors for the four methods. The results are saved in
`evidence/comparison_trial.txt`, and [ADR-005](decisions/ADR-005-comparable-ordinary-days.md) explains the
choice.

## Try the corrections

```bash
python run.py correction-trial
```

This tries how Finance's corrections are applied, published and kept, on a temporary table of three rows. It took
about a minute on the test laptop. You should see eleven steps and `All steps behaved as expected`. The results
are saved in `evidence/correction_trial.txt`, and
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
  .gitattributes                keeps line endings the same on every system
  .gitignore                    keeps secrets, data and logs out of git
  environment/                  files provided with the lab
    .env.example                settings template (edited: cohort, project name, code folder)
    docker-compose.yml          the containers and their limits
    spark-defaults.conf         Spark and Iceberg settings
    generate_history.py         creates the raw data
    analyst_promo_report.py     the analyst's original script
  src/                          code that runs inside the container
    requirements.txt            packages added to the image, with exact versions
    checks/check_environment.py checks the limits, the versions and Iceberg
    checks/compare_reports.py   checks that two promotion reports agree
    experiments/measure_command.py
                                measures the time and peak memory of any command
    experiments/spark_promo_report.py
                                the analyst's report, same logic, run by Spark
    experiments/duckdb_promo_report.py
                                the analyst's report, same logic, run by DuckDB
    experiments/stage_metrics.py
                                prints the Spark UI's figures for each stage
    experiments/layout_trial.py compares monthly and daily files for the events table
    experiments/comparison_trial.py
                                tests which ordinary days a promotion is compared with
    experiments/correction_trial.py
                                tries how corrections are applied, on three rows
    profiling/profile_sources.ipynb
                                looks at every raw source, one check per section
  docs/data_findings.md         every problem in the raw data, ranked by risk to the decision
  docs/how_it_works.md          the design: the workflow, the clean tables and their checks
  docs/workflow.drawio          the workflow diagram, to edit at app.diagrams.net
  docs/workflow.svg             the same diagram as a picture
  docs/fix_records/             one record per problem: before, change, result, proof
    01_laptop_runs_out_of_memory.md
                                why the analyst's report is killed, and what finishes
  decisions/                    one record per design decision
    ADR-002-table-layout.md     how the tables are split into files
    ADR-003-duplicates-and-corrections.md
                                which copy is kept, and how corrections are applied
    ADR-005-comparable-ordinary-days.md
                                which days a promotion is compared with
  evidence/                     saved measurements
    README.md                   index, with the results in tables
    pandas_scale_1pct.txt       the analyst's script at 1% of the real volume
    pandas_dev.txt              at 2%
    pandas_scale_2_5pct.txt     at 2.5%
    pandas_scale_3pct.txt       at 3%
    pandas_history.txt          at 100%
    spark_dev.txt               the same report in Spark at 2%
    spark_history.txt           at 100%
    spark_vs_pandas_dev.txt     Spark's numbers against the analyst's at 2%
    duckdb_dev.txt              the same report in DuckDB at 2%
    duckdb_history.txt          at 100%
    duckdb_vs_pandas_dev.txt    DuckDB's numbers against the analyst's at 2%
    duckdb_vs_spark_dev.txt     DuckDB's numbers against Spark's at 2%
    duckdb_vs_spark_history.txt DuckDB's numbers against Spark's at 100%
    layout_trial.txt            three file layouts compared on three months
    comparison_trial.txt        four ways to choose ordinary days, tested
    correction_trial.txt        corrections applied, published and kept, step by step
```

`run.py` also writes `logs/run.log` on your computer: one line per command with its start time
(GMT), duration in seconds and outcome. The reports themselves are written to
`src/<engine>_report_<dataset>.csv`. Git ignores both, because no data file is ever committed.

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
| `FileNotFoundError` from `run.py` | install Docker, then open a new terminal |
| `port is already allocated` | change that port in `environment/.env` |
| `No module named 'pandas'` in the notebook | it is running on your computer's Python. Open it in JupyterLab at http://127.0.0.1:8888 instead |
| files are locked, and the repository is inside OneDrive | pause OneDrive syncing while you work |

For any other failure, fix the reported cause and run the same command again.
