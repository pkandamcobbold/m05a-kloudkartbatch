# ADR-001: Do not rent a group of computers; run the pipeline on one

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Paapa Andam-Cobbold

## Context

Adwoa's report runs out of memory on her laptop. Someone suggested renting a cluster, a group of computers that share
one job. Someone else suggested a bigger laptop. Nana wants to know which of them is right, today and if the shop
grows to three times its size.

The brief sets the limits: one container with 4 CPUs and 6 GB, a full rebuild in under 20 minutes, and no budget for
the cloud.

The rule for this decision was written down before the first full test. Several computers are justified only if one
computer runs out of memory or disk, or is too slow in a way that a larger single computer cannot fix.

## Decision

Kloud Kart does not need several computers, today or at three times the volume. The pipeline stays on one computer, with
Spark as its engine, because of its safe publishing and not because of the amount of data.

## What I measured

**Why the script fails.** It loads every column of every file at once. The same report, reading only three
columns and working in pieces, finishes inside the laptop's own limits of 2 CPUs and 2 GB:

| Engine | Limits | Result | Time | Peak memory |
|---|---|---|---|---|
| Pandas, Adwoa's script | 2 CPUs, 2,048 MiB | killed. It survives up to 2.5% of the history | not finished | 2,107 MiB |
| DuckDB, a single-computer engine | 2 CPUs, 2,048 MiB | finished | 74.1 s | 336 MiB |
| Spark on one computer | 4 CPUs, 6,144 MiB | finished | 141.1 s | 1,634 MiB |

So the report needs neither a cluster nor a bigger laptop. It needs a better way to read the files.

**Building all clean tables**, which is far more work than the report. Both engines gave exactly the same rows:

| Volume | Engine | Time | Peak memory | Under 20 minutes? |
|---|---|---|---|---|
| Today: 107.9 million events | Spark, 4 CPUs | 828.4 s (median of 5, 814.7 to 848.5) | 5,151 MiB | yes |
| Today | DuckDB, 4 CPUs | 221.8 s | 5,277 MiB | yes |
| Today | DuckDB, 2 threads and 1.5 GB | 319.7 s | 1,742 MiB | yes |
| Triple: 323.8 million events | Spark, 4 CPUs | 2,225.7 s (37 minutes) | 5,286 MiB | **no** |
| Triple | DuckDB, 4 CPUs | 700.3 s | 5,325 MiB | yes |
| Triple | DuckDB, 2 threads and 1.5 GB | **out of memory** after 19 s | 1,529 MiB | no result |

- **All runs were made on one evening**, on a quiet laptop and one at a time. Apart from Spark today, each is a single
  run, so small differences mean little.
- **"Exactly the same rows"** covers every column of `events` and `order_lines`. Of the promotion results, DuckDB calculates
  three measures (views, orders and net revenue), and all 148 values of each are equal.
- **The limits of 2 threads and 1.5 GB are set inside DuckDB.** They stand for a laptop. The container itself kept its
  4 CPUs and 6 GB, and DuckDB used at most 1,742 MiB.
- **The engines do not do the same amount of work.** Spark also runs the checks, keeps versions and publishes all
  tables safely. DuckDB only writes files.
- **The triple data** is the original shop plus two copies with their own ids, and Finance's corrections for all
  three. So the right answer is known, and the tables have it: 322,479,930 events are 3 × 107,493,310
  ([check_triple.txt](../evidence/check_triple.txt)).

## The volume where the answer changes

- **Spark on these 4 CPUs passes 20 minutes at about 1.45 times today's volume** (1,200 ÷ 828.4 s = 1.45). This is a
  careful estimate. It assumes that the time grows as fast as the rows. The triple run grew a little slower (2,225.7 ÷
  828.4 = 2.7 times as long).
- **That is still no reason for a cluster.** Memory hardly grew: 5,286 MiB at the triple volume, and 5,151 today
  (the highest of the 6 timed runs). The time goes to computing, with all 4 workers busy
  ([rebuild_limit.txt](../evidence/rebuild_limit.txt), measured before the events were also split by category).
  So one computer with more CPUs is the next step. How much faster it would be is not measured.
- **The volume that needs several computers was not reached.** Up to 324 million events, one computer was enough.

## Alternatives considered

### Alternative A: rent a cluster

- **How it would work:** several rented computers run the same Spark code and share storage.
- **Why it is attractive:** the code would hardly change, and it can grow to any volume.
- **Why rejected:** no limit was reached that needs it. It costs money every month, and somebody must look after it.
  The brief has no cloud budget.

### Alternative B: a bigger laptop for the same script

- **How it would work:** Adwoa runs her script on a computer with more memory.
- **Why it is attractive:** nothing has to be built.
- **Why rejected:** the script would need an estimated 53 to 65 GiB ([fix record
  01](../docs/fix_records/01_laptop_runs_out_of_memory.md)). Its figures would still be wrong, because it counts
  November 2025 twice.

### Alternative C: DuckDB for the whole pipeline

- **How it would work:** one small program on one computer writes the clean tables as plain files.
- **Why it is attractive:** it gave the same rows, and finished the triple volume inside 20 minutes.
- **Why rejected:** plain files have no versions. Finance's corrections, going back to an older run, replacing one month
  while others read it, and showing all changes at once would have to be built and tested by us. The brief also asks for
  Spark and Iceberg tables. **If speed were the only need, this would be the better choice.**

### Alternative D: Spark on one computer (chosen)

- **Why it is attractive:** Iceberg gives versions, corrections in place and publishing in one step. Module 5B can read the
  same tables.
- **What speaks against it:** it is slower to start, uses more memory for small questions, and misses 20 minutes
  at the triple volume on these 4 CPUs.

## Consequences

- **What this buys:** no monthly bill and no cluster to look after. The tables can be corrected, checked and rolled back.
- **What this costs:** a full rebuild takes 37 minutes at three times the volume. It is needed only when a rule changes. A
  normal correction needs one month.
- **What it costs the client if I am wrong:** some hours of slower rebuilds, until the same code runs on a larger computer.
  No data and no code are lost.
- **What would make me revisit this:**
  - A full rebuild must finish in 20 minutes at more than about 1.45 times today's volume. Then try one computer with
    more CPUs first, then DuckDB for the heavy step.
  - A rebuild runs out of memory or disk on one computer.
  - Module 5B must process events as they arrive, faster than one computer can.

## What this survives

- **Triple volume:** built and checked. Memory stayed nearly the same, only the time grew.
- **A larger computer:** only the limits in [docker-compose.yml](../environment/docker-compose.yml) should have to
  change. That has not been tried.
- **A later move to several computers:** Spark code and Iceberg tables work there too, but the tables would first have
  to move to storage that all computers share. That has not been tried.
- **Another engine:** the tables are Parquet files with an open description, so a later engine can read them.

Evidence: [repeat_runs.txt](../evidence/repeat_runs.txt), [rebuild_triple.txt](../evidence/rebuild_triple.txt),
[check_triple.txt](../evidence/check_triple.txt),
[duckdb_rebuild_history.txt](../evidence/duckdb_rebuild_history.txt),
[duckdb_rebuild_history_laptop.txt](../evidence/duckdb_rebuild_history_laptop.txt),
[duckdb_rebuild_history_compared.txt](../evidence/duckdb_rebuild_history_compared.txt),
[duckdb_rebuild_triple_compared.txt](../evidence/duckdb_rebuild_triple_compared.txt),
[duckdb_rebuild_triple.txt](../evidence/duckdb_rebuild_triple.txt),
[duckdb_rebuild_triple_laptop.txt](../evidence/duckdb_rebuild_triple_laptop.txt).
