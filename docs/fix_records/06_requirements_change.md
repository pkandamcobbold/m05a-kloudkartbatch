# Fix record 06: new questions about recent days, and a reason on every correction

**Status:** done.

**Related decisions:** [ADR-006](../../decisions/ADR-006-recent-days-and-reasons.md)

## The problem

Two wishes came after the tables were in use. Adwoa's questions now look at the last 90 days, by day and by
category. Finance wants every corrected line to say why it was corrected. Building two years again for this would take
far longer than the change deserves.

## Before

- `events` was split by day. A question about Groceries still opened all 90 daily files and read 46.4 MiB.
- An order line showed a corrected discount, but not the reason. The reason was only in the table `corrections`.

## What we changed

Both changes are made on the existing tables, in [src/pipeline/upgrade.py](../../src/pipeline/upgrade.py):

```sql
ALTER TABLE order_lines ADD COLUMN correction_reason STRING   -- only the table's description changes
ALTER TABLE events ADD PARTITION FIELD category               -- counts for files written from now on
```

Then two small parts are written again:

1. The 1,884 corrected lines get their reason. They are all in one monthly file, so 23 of 24 files stay.
2. The last 90 days of `events` are written in the new split. All 640 files of older days stay.

Both are first written to a hidden version of the tables. Readers see them only after every check has passed. Only the
new column appears at once, still empty.

Think of a filing cabinet. The new drawers are labelled by day and category, the recent papers move
into them, and the old drawers stay where they are. Whoever looks something up can use both.

For example, for two made-up order lines:

| Order | Discount | `correction_reason` |
|---|---|---|
| o1 | 50.00 | promo discount not recorded on app orders |
| o2 | 20.00 | (empty: never corrected) |

## Where the solution lives

| File | Function or block |
|---|---|
| [src/pipeline/upgrade.py](../../src/pipeline/upgrade.py) | `describe_new_form`, `add_reasons`, `split_recent_days` |
| [src/pipeline/corrections.py](../../src/pipeline/corrections.py) | `apply_corrections`, `count_not_applied`, `count_wrongly_marked` |
| [src/pipeline/contracts.py](../../src/pipeline/contracts.py) | the column and the split, for tables that are made new |
| [src/pipeline/load.py](../../src/pipeline/load.py) | `require_current_form`, which stops a run on tables that were not upgraded |

## After

| Measure | Before | After |
|---|---|---|
| Data read for one category, last 90 days | 46.4 MiB | 8.0 MiB |
| Time for that question, two runs | 1.52 s, 0.91 s | 0.50 s, 0.45 s |
| Data read for every category | 40.5 MiB | 55.3 MiB |
| Time for that question, two runs | 3.50 s, 1.73 s | 2.64 s, 2.26 s |
| Corrected lines that say why | 0 | 1,884 |
| Time to change the tables | | 138.8 s |

A question about all categories reads more data than before, because the same rows are in more and smaller files.

## How we know it's right

- The reasons were compared with Finance's own file: 1,884 of 1,884 are the same, and no other line has one.
- The 90 days hold the same 16,034,761 rows with the same content.
- A question over 120 days uses old and new files together, and gives the same answer as the version before.
- **A limit:** the 138.8 s are one run, made before the hidden version was added to this command. The command as it is
  now was rehearsed on the practice data, also with a kill in the middle. The speed was measured on a copy of the 90
  days, not on the table itself.

## How to reproduce

```bash
python run.py recent-days-trial    # you should see the times of every layout (about 10 minutes)
python run.py upgrade history      # on upgraded tables, you should see "changed 0" and "split by category already"
python run.py check history        # you should see "every corrected line gives Finance's reason" marked ok
```

## Evidence

[recent_days_trial.txt](../../evidence/recent_days_trial.txt),
[upgrade_history_first_run.txt](../../evidence/upgrade_history_first_run.txt),
[upgrade_history.txt](../../evidence/upgrade_history.txt) (the same command again: nothing changes),
[rehearse.txt](../../evidence/rehearse.txt), [check_history.txt](../../evidence/check_history.txt)
