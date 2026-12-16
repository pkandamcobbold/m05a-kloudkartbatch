# Fix record 05: the rebuild and one month were too close to their time limits

**Status:** done.

**Related decisions:** [ADR-001](../../decisions/ADR-001-distributed-processing.md),
[ADR-002](../../decisions/ADR-002-table-layout.md)

## The problem

The brief wants all 24 months rebuilt in under 20 minutes (1,200 s), and one month processed again in under 3 minutes (180 s).
The first version met both, but only just: 1,115.2 s was its slowest rebuild in the comparison. The same job can take longer on another
day, so a result that close to the limit is not safe.

## Before

The slowest step looks for events that arrived twice. It compared the full text id of all 107.9 million events, and then read all of
them again to find the 429,495 repeated ones. This was the code, in `find_rows_to_leave_out` of
[src/pipeline/transform.py](../../src/pipeline/transform.py) (commit 65f1ff6):

```python
repeated = F.broadcast(rows.groupBy(*key).count().where("count > 1").select(*key))
```

| Measure | First version |
|---|---|
| Full rebuild, 2 runs | 1,115.2 s and 1,065.6 s |
| December 2025, the busiest month, median of 3 runs | 150.8 s |

## What we changed

Three changes. Each one was timed, and all tables kept exactly the same rows.

**1. Compare numbers, not texts, and read less the second time.** Every id is first turned into a number, because
numbers are faster to compare. The repeated rows lie close together in time, so only that time is read in full:

```python
rows = rows.withColumn("key_number", F.xxhash64(*key))
repeated = (rows.groupBy("key_number")
            .agg(F.count("*").alias("copies"), F.min(time_column).alias("first"),
                 F.max(time_column).alias("last"))
            .where("copies > 1").localCheckpoint())
```

Think of looking for a double entry in a guest book. You first note only a short number for each guest. Then you open only the
pages between the first and the last double number. Two guests can have the same number by chance, so the full names
are compared at the end.

**2. Add up only the hours that a promotion needs.** Most promotions last two hours, but whole days were added up.

**3. Let Java free memory in another way.** Java regularly stops to throw away data that is no longer needed. Its "parallel" method
costs less processor time in total.

## Where the solution lives

| File | Function or block |
|---|---|
| [src/pipeline/transform.py](../../src/pipeline/transform.py) | `find_rows_to_leave_out` |
| [src/pipeline/promotions.py](../../src/pipeline/promotions.py) | `hours_of`, `measure_promotions` |
| [run.py](../../run.py) | `JAVA_SETTINGS` |

## After

| Measure | Before | After |
|---|---|---|
| Full rebuild, mean of 2 runs in turns | 1,090.4 s | 831.4 s (-24%) |
| December 2025, median of 3 runs | 150.8 s | 124.5 s (-17%) |

The final version was then measured on a quiet laptop, with one cold and 5 warm runs of each job:

| Job | Median of the warm runs | Worst of the 6 runs | Limit |
|---|---|---|---|
| Full rebuild | 828.4 s | 879.7 s | 1,200 s |
| December 2025 | 124.2 s | 133.7 s | 180 s |
| March 2026 | 123.3 s | 132.0 s | 180 s |

## How we know it's right

- All seven tables had the same rows after each change (compared by a checksum of every column, not saved).
- Every timed run passed all checks of the pipeline.
- **Two single runs were slower** on the same evening: 990.5 s for a rebuild and 160.8 s for December. Both are inside the limits.
- **A limit:** the code cannot promise these times on a busy computer. While a meeting and a browser were in use, a rebuild took
  1,428.7 s. [The runtime report](../runtime_report.md#the-laptop-matters-as-much-as-the-code) has the details.
- **Not kept:** a fourth change, fewer pieces of work after a shuffle, saved only about 4 seconds. The report says why.

## How to reproduce

```bash
python run.py repeat-runs    # you should see "6 of 6" for all three jobs (109 minutes, leave the laptop alone)
```

## Evidence

[speed_changes.txt](../../evidence/speed_changes.txt),
[repeat_runs.txt](../../evidence/repeat_runs.txt),
[rebuild_limit.txt](../../evidence/rebuild_limit.txt)
