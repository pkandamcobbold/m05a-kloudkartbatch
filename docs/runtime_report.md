# Runtime report: rebuild, one month, and what made them faster

**In short:** both limits were met in every measured run on a quiet laptop. The full rebuild takes 828.4 s (13.8
minutes) and December 2025, the busiest month, 124.2 s (2.1 minutes). On a laptop that was also used for other work,
the version of that afternoon missed both limits. It had all the speed changes below, but not yet the split by
category.

## Target

The brief sets two limits, measured on the lab machine inside the container:

| Job | Limit | Our own goal, with time to spare |
|---|---|---|
| Rebuild all 24 months | under 20 minutes (1,200 s) | 960 s (1,200 ÷ 1.25) |
| Process one month again, without touching the others | under 3 minutes (180 s) | 144 s (180 ÷ 1.25) |

The goal of 25% to spare is our judgement, not part of the brief. The same run can take longer on another day, and a
result just under the limit would not survive that.

## Method

- **Laptop:** i7-10510U, 4 cores, 31.8 GB of memory, Windows 11, on mains power, balanced power plan.
- **Container:** 4 CPUs and 6,144 MiB, as pinned in [docker-compose.yml](../environment/docker-compose.yml). Spark
  4.1.2, Java 21, Iceberg 1.11.0.
- **Data:** the full history, 107,923,388 raw events and 5,310,290 raw order lines.
- **What is timed:** from the start of the command until it ends. This includes the start of Spark, every check and the
  publishing of the tables.
- **Runs:** one cold run and 5 warm runs of each job, which take turns. Before a cold run, Linux is asked to forget the data
  files, so they are read from the disk. The Windows computer below it may still remember them.
- **Months:** March 2026, and December 2025, which has the most events.
- **Figures:** the median of the 5 warm runs. With 5 runs, p95 is an estimate between the two slowest runs, so it says
  little more than the worst run.
- **How to reproduce:** `python run.py repeat-runs` (1 hour 49 minutes).

## Results

All 18 runs finished with every check passed, on 16 December 2026 from 18:34 to 20:23 GMT. No other program was in use
([repeat_runs.txt](../evidence/repeat_runs.txt)). Times are in seconds.

| Job | Cold | Warm: fastest | **Median** | p95 | Worst | Limit | Inside the limit | Inside our goal |
|---|---|---|---|---|---|---|---|---|
| March 2026 | 130.9 | 121.4 | **123.3** | 130.3 | 132.0 | 180 | 6 of 6 | 6 of 6 |
| December 2025 | 133.7 | 121.0 | **124.2** | 129.4 | 129.9 | 180 | 6 of 6 | 6 of 6 |
| Full rebuild | 879.7 | 814.7 | **828.4** | 846.6 | 848.5 | 1,200 | 6 of 6 | 6 of 6 |

- **Time to spare:** the slowest run of this series, cold or warm, left 320 s for the rebuild (1,200 - 879.7) and 46 s
  for a month (180 - 133.7).
- **"Without touching the others" is checked in every run.** A month stops before it publishes if one file of
  another month would change. March kept all files of the other 23 months
  ([month_2026-03_history.txt](../evidence/month_2026-03_history.txt)).
- **Single runs on the same evening were sometimes slower.** One rebuild before the series took 990.5 s, and one
  December run after it 160.8 s ([rebuild_history.txt](../evidence/rebuild_history.txt),
  [month_2025-12_history.txt](../evidence/month_2025-12_history.txt)). Both are inside the limits, but outside
  our own goal. We do not know why. The laptop's speed is the likely reason, because the code and the rows were
  the same.
- **Peak memory** was at most 5,151 of 6,144 MiB in this series, in a full rebuild.
- **Four more months** were run because their exports are unusual, twice each on 17 December 2026. The saved second
  runs took 135.5 to 163.0 s, inside the limit. Two of them were outside our own goal of 144 s ([October
  2024](../evidence/month_2024-10_history.txt), [July 2025](../evidence/month_2025-07_history.txt), [November
  2025](../evidence/month_2025-11_history.txt), [September 2026](../evidence/month_2026-09_history.txt)).

### Three times the volume

One run each, on the same evening. The decision is in [ADR-001](../decisions/ADR-001-distributed-processing.md).

| Job | Today | Three times the volume | Times as long |
|---|---|---|---|
| Full rebuild, Spark | 828.4 s (median of 5) | 2,225.7 s, over the 1,200 s | 2.7 |
| The same tables as plain files, DuckDB with 4 CPUs | 221.8 s | 700.3 s | 3.2 |

### The laptop matters as much as the code

The limits hold only if the container really gets its 4 CPUs. On 16 December, in the early afternoon, a meeting and a
browser used about 2 of the laptop's 4 cores. The pipeline, with all speed changes below, then missed both limits:

| Job, laptop in use | Time | Limit | Target met? |
|---|---|---|---|
| Full rebuild, one run | 1,428.7 s | 1,200 s | **no** |
| December 2025, median of the 3 runs below | 315.1 s | 180 s | **no** |

In that rebuild the same work needed 74% more processor time than in the morning (4,143 ÷ 2,376 s). So the laptop's
processor ran slower, and was not only shared ([rebuild_limit.txt](../evidence/rebuild_limit.txt)).

The tables were right in these runs too. A busy computer makes the job late, not wrong. We checked that the load is the
reason, and not the new code, by running old and new code in turns during that afternoon:

| December 2025, laptop in use | Run 1 | Run 2 | Run 3 | Median |
|---|---|---|---|---|
| Old code | 398.9 s | 364.0 s | 377.9 s | 377.9 s |
| New code | 315.1 s | 296.9 s | 336.4 s | 315.1 s |

The new code needs 17% less time here (315.1 ÷ 377.9), and also 17% less when the laptop has less to do (124.5 ÷ 150.8). The
second pair is from the same morning, but those new-code runs came after the old ones and not in turns.

## Before / after

Each change was timed against the version before it, on the same day and in turns. Only the last row of the December
table was timed after the others. The rows of all seven tables stayed exactly the same (compared with checksums at the
time; `python run.py check history` compares the finished tables with the raw files). These runs are from before the
events were also split by category ([ADR-006](../decisions/ADR-006-recent-days-and-reasons.md)). The final results
above include that split. All runs are in [speed_changes.txt](../evidence/speed_changes.txt).

**December 2025**, median of 3 runs:

| Change | Before | After | Change | Kept? |
|---|---|---|---|---|
| Find repeated rows by a number made from the key, and read only their time in full. Cut file names with a cheaper function | 150.8 s | 144.8 s | -4% | yes |
| Add up only the hours that a promotion needs, not whole days | 144.8 s | 139.2 s | -4% | yes |
| 32 pieces of work after a shuffle, not 200 | 139.2 s | 135.4 s | -3% | no |
| Java's parallel memory cleaner, not its default (G1), with the change above | 135.4 s | 119.6 s | -12% | yes |
| The same memory cleaner, without the change above: **the version that was kept** | 139.2 s | 124.5 s | -11% | yes |

**Full rebuild**, 2 runs each:

| Version | Run 1 | Run 2 | Mean | Change |
|---|---|---|---|---|
| Before the changes | 1,115.2 s | 1,065.6 s | 1,090.4 s | |
| With the first two changes | 932.2 s | 983.5 s | 957.9 s | -12% |
| With the memory cleaner too | 822.6 s | 840.2 s | 831.4 s | -24% |

- **Why the pieces of work stayed at 200:** 4 seconds do not justify one more setting. It was also the only change that
  could hurt the full rebuild, where fewer pieces are larger pieces.
- **What limited the rebuild** (measured before the split by category, and not repeated since): cleaning and
  writing the events took 612 of 822.6 s (74%). In its two longest stages the 4 workers were busy for 95 to 100%
  of the time, and they computed for 87 to 88% of that. So the job waited for the processor, not for the disk
  ([rebuild_limit.txt](../evidence/rebuild_limit.txt)).
- **The longest stage is even.** It writes all 107,493,310 events. In the last timed rebuild its middle task
  took 53 s and its longest 57 s, so no single part of the data holds the others up ([Spark
  UI](../evidence/rebuild_longest_stage.png)). It received 6.4 GiB from the stage before it and spilled 5.1 GiB
  to disk.

### Spark settings that were tried and not kept

The most expensive step, on the full history. Two rounds, because the first ran out of memory in its sixth
variant ([round 1](../evidence/tuning_trial_round_1.txt), [round 2](../evidence/tuning_trial.txt)). Times are for finding
repeats plus writing. "As built" means the version of that day, which split the events by day only.

| Setting | Round | With it | As built, same round | Verdict |
|---|---|---|---|---|
| No adaptive execution (200 tasks, not 22) | 1 | 657 s | 699 s | one run, inside the normal spread |
| Writing tasks of 64 MiB | 1 | 644 s | 699 s | looked 8% faster |
| Writing tasks of 64 MiB | 2 | 742 and 930 s | 721 and 861 s | slower in both pairs, so not kept |
| Files compressed with snappy, not zstd | 2 | 807 s | 721 and 861 s | not faster, and files 37% larger |

Two equal runs in round 2 differ by 19% (861 ÷ 721). A smaller gain than that cannot be trusted from one run. This is
why the first round's promising result was tried again, and it did not hold.

Smaller writing tasks did stop the spill to disk (5,388 MiB to 0). It made no difference to the time, because the disk is not
what the job waits for.

### File layout

How the files are cut decides how much a question has to read. One run each, all 24 months
([tuning_trial_round_1.txt](../evidence/tuning_trial_round_1.txt)). The decision is in
[ADR-002](../decisions/ADR-002-table-layout.md). Since then the days are also split by category, which
[ADR-006](../decisions/ADR-006-recent-days-and-reasons.md) measures on the last 90 days.

| Measure | By day (kept) | By month | By month, 8 MiB blocks |
|---|---|---|---|
| Files | 730 | 25 | 25 |
| Middle file size | 1.8 MiB | 56.1 MiB | 60.3 MiB |
| Total size | 1,393 MiB | 1,347 MiB | 1,454 MiB |
| Clean and write everything | 699 s | 714 s | 814 s |
| Find a two-hour period | 0.23 s, 1.0 MiB read | 0.34 s, 13.8 MiB read | 0.25 s, 3.6 MiB read |
| Count one month | 0.98 s, 17.8 MiB read | 1.85 s, 13.8 MiB read | 1.01 s, 19.9 MiB read |
| Count two years | 16.60 s, 174.3 MiB read | 20.50 s, 167.5 MiB read | 18.09 s, 169.7 MiB read |

### The analyst's report, in three engines

The report that started this project, on the full history. Why it fails is in
[fix record 01](fix_records/01_laptop_runs_out_of_memory.md).

| Engine | Limits | Result | Time | Peak memory |
|---|---|---|---|---|
| Pandas, the analyst's script | 2 CPUs, 2,048 MiB | killed, out of memory. It survives up to 2.5% of the history | not finished | 2,107 MiB |
| DuckDB | 2 CPUs, 2,048 MiB | finished | 74.1 s | 336 MiB |
| Spark | 4 CPUs, 6,144 MiB | finished | 141.1 s | 1,634 MiB |

## Caveats

- **No code can promise these limits on a slow or busy computer.** The rebuild needs 4 CPUs for itself. Run it at a quiet
  time or on a computer of its own.
- The "before" version of the full rebuild has 2 runs, not 5. The gap (about 260 s) is five times the difference between two
  equal runs (about 50 s), so the direction is safe. The exact percentage is not.
- December's changes were compared with 3 runs each.
- The tuning trial ran one more test at the end, which ran out of memory. Its own layout results were complete by then.
