# ADR-004: Give guests an empty customer number, and add no code that spreads work

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Paapa Andam-Cobbold

## Context

Spark divides work into tasks. A stage ends when its longest task ends, so one very large task can make the
other processors wait. I looked for uneven work in three places.

**1. The pipeline's most expensive step is even.** It writes the events by day. The middle task took 37.5 s and the
longest 42.1 s (first of two equal runs, [tuning_trial.txt](../evidence/tuning_trial.txt)).

**2. Reading the raw clickstream looks very uneven, and costs almost nothing.** In the first Spark report, the
middle task took 0.45 s and the longest 16.20 s, which is 36 times as long
([spark_history.txt](../evidence/spark_history.txt), stage 5). The cause is the size of the files: the old
platform sent 30 files of about 30.4 MiB, and the new one 9,199 files of about 33 KiB (middle sizes). The
longest task read 5,112,323 rows and the middle one 43,057. But the small tasks filled the gaps:

| Stage 5 of that report, 303 tasks | Seconds |
|---|---|
| All task times added up | 343.369 |
| The least it can take on 4 processors (343.369 ÷ 4) | 85.8 |
| What it took, from its first task to its last | 87.7 |
| Lost (87.7 - 85.8) | 1.9 |

Even that loss has another cause. During the first 2 to 3 seconds, three processors were still finishing the
stage before. (The file sizes, rows and added times come from Spark's event log of that run. The log stays in
the container, not in this repository.)

**3. A question per customer is uneven, and it does cost time.** The new platform writes customer number `0` for
every guest: 22,725,749 of 107,923,388 raw events, or 21%. **The pipeline has no step per customer**, so this does not
slow it down. But Module 5B may ask, for example, how long after their previous action each customer acted
again. Then all actions of one customer are sorted in one task. With the guests of both platforms counted as one
customer, that customer has 33,639,479 of the 107,493,310 clean events, or 31% (107,493,310 - 73,853,831 with a number).

I timed that question on the whole history, five times with and five times without guests, in turns:

| Middle of 5 runs | Time | Range | Middle task | Longest task | Wasted |
|---|---|---|---|---|---|
| Guests counted as customer `0` | 74.7 s | 70.1 to 89.5 s | 11.77 s | 56.53 s | 10.5 s |
| Guests left out | 50.8 s | 46.0 to 61.7 s | 11.10 s | 13.70 s | 2.9 s |

"Wasted" is the time of the sorting stage minus the least it can take, worked out as in the table above. That
least time assumes perfectly even work and no overhead between tasks, so it is an estimate and not a hard lower
bound: "wasted" also holds the time Spark needs to start and end tasks. The results are in
[uneven_work.txt](../evidence/uneven_work.txt), with a screenshot of [one run with
guests](../evidence/uneven_work_with_guests.png) and [one without](../evidence/uneven_work_without_guests.png).
To repeat them, run `python run.py uneven-work` (about 14 minutes).

## Decision

1. **Guests get an empty customer number.** The pipeline turns the misleading `0` into empty (finding F-10).
2. **A question per customer must skip the guests itself**, with `WHERE customer_id IS NOT NULL`. Spark puts all
   empty values into one group too, so the empty number alone does not make the work even. Guests stay in
   `events` and still count in the promotion results. To study them, group by `session_id`, which is never
   empty. [how_it_works.md](../docs/how_it_works.md#checks-that-protect-the-design) tells readers this.
3. **Small tables are copied to every task** (a broadcast join), so the large tables are never sent around by category or
   promotion. Spark's own handling of uneven work (adaptive execution) stays on, with its default settings.
4. **No code that spreads rows**, because no step of the pipeline needs it.

## Alternatives considered

### Alternative A: spread the guests with a random number (salting)

- **How it would work:** add a random number to customer `0`, so that its rows go to several tasks, and combine the
  partial results afterwards.
- **Why it is attractive:** it is the usual answer, and it works for totals when the large group is real.
- **Why rejected:** "guest" is not one person, so it would only make a wrong group faster. For a question about order
  in time it also gives a wrong answer, because the actions are no longer sorted together.

### Alternative B: trust adaptive execution alone

- **How it would work:** leave `0` in the table, and let Spark split the large piece.
- **Why it is attractive:** no code at all.
- **Why rejected:** it was on in all ten runs. It splits uneven pieces in joins, but not the rows of one
  customer when they must be sorted together.

### Alternative C: split the large raw files first

- **How it would work:** copy the 30 large files into many small ones before reading them.
- **Why it is attractive:** the tasks that read raw files would be alike.
- **Why rejected:** there is almost no lost time to win back, and the raw files must not be changed.

## Consequences

- **What this buys:** a question per customer took 32% less time ((74.7 - 50.8) ÷ 74.7), part of it simply because there
  are fewer rows to sort. Counts per customer are right. The pipeline has no special code for uneven work.
- **What this costs:** every reader must remember the rule in point 2. Nothing enforces it.
- **What it costs the client if I am wrong:** slow queries. A reader who forgets the rule could also count all guests
  as one person.
- **What would make me revisit this:** uneven tasks that waste more than 10% of a run's time, measured as above. The 10%
  is a judgement. A ratio between the longest and the middle task is a poor signal: the harmless stage above has a
  ratio of 36.

**What this does not prove:** the question is one that Module 5B may ask, not one it has asked. Other programs were open
on the laptop during the timings. Taking turns spreads that over both sides.

## What this survives

- **Triple volume:** if the share of guests stays the same, so do the cause and the remedy.
- **A very active new customer:** one person makes thousands of actions, not millions.
