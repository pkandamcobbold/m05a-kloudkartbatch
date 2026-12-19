# ADR-006: Split events by category too, and give every corrected line its reason

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Paapa Andam-Cobbold

## Context

Two needs arrived after the tables were in use:

- **Adwoa:** most of her questions now look at the last 90 days, by day and by category.
- **Finance:** every corrected order line must say why it was corrected.

Both must change the tables that exist, without building two years of history again. The last 90 days of the history
are 3 July to 30 September 2026.

`events` was split by day only, and `order_lines` by month ([ADR-002](ADR-002-table-layout.md)). Finance's reason was
stored in the table `corrections`, but not on the order line.

## Decision

| Table | Change | What is written again |
|---|---|---|
| `order_lines` | a new column, `correction_reason`, empty for lines that Finance never corrected | 1 of 24 files: all 1,884 corrected lines are in March 2026 |
| `events` | split by day **and category** | the last 90 days only. The 640 files of older days stay as they were |
| `order_lines` | still split by month | nothing |

- If Finance corrected a line twice, it shows the reason of the latest correction, because that one counts.
- `python run.py upgrade history` makes both changes. It took 138.8 s, and running it again changes nothing.
- The changes are written to hidden branches, checked, and then shown to readers. If it fails, readers keep the old
  version, and the same command is run again. The new column itself appears at once, still empty.
- The run that was timed still wrote directly to the tables. The branches were added after a review. That
  version is rehearsed on practice tables in the older form: one upgrade is killed, and the next one finishes
  ([rehearse.txt](../evidence/rehearse.txt)).
- New files follow the new split. An older month changes to it when it is redone, and all months after a full rebuild.
  Iceberg reads both kinds together.

## What I tested

I wrote the last 90 days in each layout, twice, the second time in the opposite order. Each cell shows both results. Each
question groups the rows by day and category ([recent_days_trial.txt](../evidence/recent_days_trial.txt)).

| `events`, 16,034,761 rows | By day | By day, sorted by category | By day and category (chosen) |
|---|---|---|---|
| Files, middle size | 90, 2.1 MiB | 90, 2.1 MiB | 450, 0.4 MiB |
| Question about one category | 1.52 s, 0.91 s | 0.86 s, 0.69 s | **0.50 s, 0.45 s** |
| Data read for it | 46.4 MiB | 44.4 MiB, 44.5 MiB | **8.0 MiB** |
| Question about every category | 3.50 s, 1.73 s | **1.73 s, 1.46 s** | 2.64 s, 2.26 s |
| Data read for it | 40.5 MiB | 38.7 MiB | 55.3 MiB |
| Write the 90 days | 51.9 s, 37.8 s | 50.9 s, 43.0 s | 43.0 s, 40.0 s |

There are 5 files a day, one for each of the 4 categories and one for searches, which have no category.

**The split helps one kind of question and slows another.** One category reads 83% less (8.0 and not 46.4 MiB). A
question about all categories at once opens five times as many files, and took up to about a second longer than the
sorted layout.

| `order_lines`, 759,730 rows | By month (kept) | By day | By day and category |
|---|---|---|---|
| Files, middle size | 3, 3.8 MiB | 90, 0.1 MiB | 360, 0.04 MiB |
| Question about one category | 0.61 s, 0.44 s | 0.80 s, 0.66 s | 0.50 s, 0.50 s |
| Question about every category | 1.33 s, 1.21 s | 1.62 s, 1.03 s | 2.19 s, 1.81 s |

Order lines are so few that no split helps. Smaller parts only make more files.

## How I know the upgrade is right

| Check | Result |
|---|---|
| Corrected lines that show Finance's reason, compared with Finance's own file | 1,884 of 1,884 |
| Other lines that show a reason | 0 |
| `events` of the last 90 days, before and after | 16,034,761 rows, the same content |
| Files of older days | 640 of 640 kept |
| Views by day and category over 120 days, from old and new files together | the same as in the version before |

Evidence: [upgrade_history_first_run.txt](../evidence/upgrade_history_first_run.txt) and
[check_history.txt](../evidence/check_history.txt).

**A trap found on the practice data.** The first `python run.py maintain dev` after the upgrade wrote the older files
again, split by category. Iceberg treats every file in an older layout as work to do. Maintenance no longer
joins the files of a table that holds two layouts. It still removes old versions. `python run.py rehearse` checks, on
tables with one layout and with two, that the files of other months stay ([rehearse.txt](../evidence/rehearse.txt)).

## Alternatives considered

### Alternative A: sort each daily file by category

- **How it would work:** 90 files as before, with the rows of a category next to each other.
- **Why it is attractive:** it was the fastest for a question about all categories, and makes no extra files.
- **Why rejected:** a file this small is read as one block, so a question about one category still reads nearly everything
  (44.4 to 44.5 MiB). At three times the volume that cost grows three times. It was close. **If most of Adwoa's questions compare
  all categories at once, this is the better choice.**

### Alternative B: a small table with one row for each day and category

- **How it would work:** the pipeline adds up views, orders and revenue in advance.
- **Why it is attractive:** every such question would be answered from a few hundred rows.
- **Why rejected:** it answers only the questions it was built for, and it is one more table to keep right. All
  questions already take less than 4 seconds.

### Alternative C: show the reason through a view, or only in `corrections`

- **How it would work:** a view joins the order lines to the corrections.
- **Why it is attractive:** no file changes.
- **Why rejected:** whoever reads the table itself would not see the reason, and Finance asked for it on every line.

### Alternative D: write small files with the changes instead of a new March file

- **How it would work:** Iceberg's "merge on read" keeps the old file and adds the changed rows beside it.
- **Why it is attractive:** it would pay off if the corrections were spread over many months.
- **Why rejected:** they are in one file of about 4 MiB. Every reader would have to combine the files for no gain.

## Consequences

- **What this buys:** a question about one category over 90 days reads a sixth of the data. An auditor sees the reason
  next to the figure.
- **What this costs:** five files a day and not one. A fully rebuilt history has 3,649 event files (730 days × 5, less one
  that would be empty) of about 0.4 MiB, which is small. A question about all categories is slower.
- **What it costs the client if I am wrong:** about a second for each question. The split can be changed back in the
  same way.
- **What would make me revisit this:** Adwoa mostly compares all categories, or the number of categories grows well beyond 4.

## What this survives

- **Triple volume:** the files grow to about 1.2 MiB, which is healthier.
- **Another change of layout:** the same steps work again, for the recent days only.
- **Time travel:** older versions stay readable. They were made before the column existed, so a question about the
  reason cannot be answered from them.
