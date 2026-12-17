# Fix record 01: the promotion report runs out of memory

**Status:** done. The failure is measured, two engines finish the same report, and the pipeline now gives the
trusted figures.

**Related decisions:** [ADR-001](../../decisions/ADR-001-distributed-processing.md)

## The problem

Kloud Kart's analyst runs a script on her laptop to see whether a promotion worked. It handled a few
months of data. On the two-year history it is killed before it writes a single number, so nobody can
answer the question from the full history.

## Before

The script is [environment/analyst_promo_report.py](../../environment/analyst_promo_report.py), kept
exactly as it was given. Its loading function reads everything (lines 28 to 32):

```python
def load_folder(path):
    files = sorted(glob.glob(os.path.join(path, "**", "*.parquet"), recursive=True))
    print(f"reading {len(files):,} files from {path}", flush=True)
    frames = [pd.read_parquet(f) for f in files]
    return pd.concat(frames, ignore_index=True)
```

- Line 31 reads every column of every file. The report uses three clickstream columns:
  `product_id`, `event_type` and `event_ts`.
- All the files stay in memory together. `pd.concat` on line 32 then copies them into one more table.
- The first filter by promotion dates is on line 60, after everything has been loaded.

Under the laptop's limits (2 CPUs, 2,048 MiB of memory, no swap):

| Share of real volume | Clickstream rows | Result | Peak memory (MiB) |
|---|---|---|---|
| 1% | 1,074,825 | finished | 883 |
| 2% | 2,165,073 | finished | 1,557 |
| 2.5% | 2,701,380 | finished | 1,827 |
| 3% | not reached | killed, out of memory | 2,109 |
| 100% | not reached | killed, out of memory | 2,107 |

Memory grew with the number of rows, though not at a steady rate:

- From 1% to 2%: (1,557 - 883) / (2.165073 - 1.074825) = 618 MiB per million rows.
- From 2% to 2.5%: (1,827 - 1,557) / (2.701380 - 2.165073) = 503 MiB per million rows.

At those rates the full 107,923,388 rows would need between 53 GiB (107.923 x 503 / 1,024) and 65 GiB
(107.923 x 618 / 1,024). This is an estimate for this script only, not a measurement.

## What we changed

We ran the same report, with the same logic, in two engines that read only the columns they need and
work through the files in pieces. This is the DuckDB version of the clickstream step, from
[src/experiments/duckdb_promo_report.py](../../src/experiments/duckdb_promo_report.py):

```sql
events AS (
    SELECT product_id::INTEGER AS product_id, event_type::VARCHAR AS event_type,
           event_ts::TIMESTAMP AS event_ts
    FROM read_parquet($clickstream, hive_partitioning = false)
),
```

It names three columns, so the others are never read. Rows are joined to the promotions and counted
as they arrive, so only running totals stay in memory.

## Where the solution lives

| File | Function or block |
|---|---|
| [src/experiments/duckdb_promo_report.py](../../src/experiments/duckdb_promo_report.py) | `REPORT_SQL` |
| [src/experiments/spark_promo_report.py](../../src/experiments/spark_promo_report.py) | `build_report` |

Both are measurements, not the final solution. The trusted figures come from the pipeline, in the table
`promo_performance` ([fix record 03](03_promotion_lift_not_visible.md)).

## After

On the full history:

| Measure | Before: analyst's script | After: DuckDB | After: Spark |
|---|---|---|---|
| Limits | 2 CPUs, 2,048 MiB | 2 CPUs, 2,048 MiB | 4 CPUs, 6,144 MiB |
| Result | killed, out of memory | finished | finished |
| Time (s) | 35.8, then killed | 74.1 | 141.1 |
| Peak memory (MiB) | 2,107 | 336 | 1,634 |
| Promotions reported | 0 | 74 | 74 |

## How we know it's right

- On 2% of the volume, all 592 values (74 promotions x 8 columns) from each engine match the
  analyst's report.
- On the full history, DuckDB and Spark match each other on all 592 values.
- **The engines agreeing does not make the figures correct.** Both copy the analyst's logic, and [the data
  findings](../data_findings.md) show that it gives wrong numbers. For example, 43 of the 74 promotions show zero
  views. Do not use these figures for a decision.
- Spark's peak is its largest process. It also runs a small Python process that is not included.
- DuckDB ran after Spark, so some files may already have been in the computer's memory.
- Each figure comes from one run on one laptop on 15 December 2026. Small differences are noise.
- This record covers one report only. It does not decide between DuckDB and Spark for building the clean
  tables. [ADR-001](../../decisions/ADR-001-distributed-processing.md) does.

## How to reproduce

Set up the environment and create the raw data first, as the main [README](../../README.md) explains.

```bash
python run.py baseline-scales          # before: finishes up to 2.5%, killed at 3%
python run.py baseline history         # before: "killed by Linux for running out of memory"
python run.py spark-report dev         # after: "592 values: 0 differences"
python run.py spark-report history     # after: "wrote 74 promotions"
python run.py duckdb-report dev        # after: "592 values: 0 differences", twice
python run.py duckdb-report history    # after: "592 values: 0 differences" against Spark
```

## Evidence

[evidence/README.md](../../evidence/README.md) explains every file and how it was measured.

- Before: [pandas_scale_1pct.txt](../../evidence/pandas_scale_1pct.txt),
  [pandas_dev.txt](../../evidence/pandas_dev.txt),
  [pandas_scale_2_5pct.txt](../../evidence/pandas_scale_2_5pct.txt),
  [pandas_scale_3pct.txt](../../evidence/pandas_scale_3pct.txt),
  [pandas_history.txt](../../evidence/pandas_history.txt)
- After: [duckdb_history.txt](../../evidence/duckdb_history.txt),
  [spark_history.txt](../../evidence/spark_history.txt)
- Same numbers: [spark_vs_pandas_dev.txt](../../evidence/spark_vs_pandas_dev.txt),
  [duckdb_vs_pandas_dev.txt](../../evidence/duckdb_vs_pandas_dev.txt),
  [duckdb_vs_spark_history.txt](../../evidence/duckdb_vs_spark_history.txt)
