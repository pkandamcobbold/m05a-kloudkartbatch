# Evidence

Saved output of the project's own commands. Every file holds counts, timings and messages only,
never customer rows. Times are GMT. All runs used the test laptop described in the main
[README](../README.md#create-the-raw-data).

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
- **Where it fails:** both killed runs stopped while loading the clickstream files. Neither printed
  the `loaded` line that comes after the orders are read.
- **Rows:** "not reached" means the script was killed before it counted its rows. The full
  history has 107,923,388 clickstream rows, counted from the Parquet file footers.
- **Peak above the limit:** the killed runs show about 60 MiB more than the 2,048 MiB limit. Peak
  memory is what the process held, including shared library code (about 61 MiB when measured
  separately) that Linux does not charge to this container.
- **Time and memory vary between runs.** Two earlier runs at 2% took 38.4 s and 1,554 MiB, and at
  1% took 35.8 s and 878 MiB.
