# ADR-003: Keep every correction in its own table, apply it in place, and publish in one step

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Paapa Andam-Cobbold

## Context

Some rows arrive more than once, and Finance sends corrections for rows that are already stored.
[data_findings.md](../docs/data_findings.md) counts them:

| What arrives | Rows | Finding |
|---|---|---|
| Events sent again, word for word | 429,495 | F-08 |
| Order lines exported again, with newer statuses | 220,811 | F-01 |
| Corrections that match an order line | 1,884 | F-05 |
| Corrections listed twice | 2 | F-11 |
| Corrections that match no order | 5 | F-11 |

Four needs matter:

- Everyone who queries the tables must get the corrected figures, without knowing about the corrections.
- An auditor must be able to see the figures before and after, also years later.
- Running the same month or the same list again must give the same result.
- Nobody may see a half-finished month.

Finance's list gives the **correct** discount, not the difference. So applying it twice does no harm.

## Decision

**Duplicates**

| Source | Which row is kept |
|---|---|
| `events` | one row per `event_id`; the copies are the same |
| `order_lines` | the row with the latest `exported_at`, per `order_id` and `line_no` |
| `corrections` | one row per `order_id`, `line_no` and `raised_on` |

Every row that is not kept goes to `quarantine` with its reason. If two corrections for the same line and day ask for
different discounts, the run stops, because nothing in the data says which is right.

**Corrections**

1. A table `corrections` keeps each matched correction for good: the line, the old discount, the correct
   discount, the reason and the date. If Finance corrects a line again later, that is a new row.
2. `order_lines` is updated from that table with `MERGE`, which changes `discount_ghs` and `net_amount_ghs`
   together (and `correction_reason`, since [ADR-006](ADR-006-recent-days-and-reasons.md)). The latest
   correction of a line counts.
3. A full rebuild names the version just before the update with a tag, `before_corrections`. It does so when it
   publishes, so a failed rebuild never moves the tag. The tag keeps that version when old ones are removed.
   A rollback moves the tag back as well, so that "before" and "after" always come from the same run. For this, the run log
   notes which version the tag showed each time it moves.
4. A run works on a branch, a hidden version of the table. After loading, correcting and checking, it publishes
   the branch in one step. A branch left behind by a failed run is removed when the next one starts.

## What I tested

`python run.py correction-trial` tries this on a table of three rows. The results are in
[correction_trial.txt](../evidence/correction_trial.txt).

| Test | Result |
|---|---|
| A correction that is listed twice | the update stops with an error and changes nothing, so repeats must be removed first |
| A load that stopped halfway, started again | the unfinished rows are gone |
| The same correction applied again | nothing changes |
| Two corrections of one line, with different dates | the latest one counts |
| A month loaded again on a branch | readers keep seeing the corrected figures until the branch is published |
| Another month's file after that | not touched |
| Old versions removed | the tag still shows the old figures |
| Tag removed as well | the old figures are gone |
| A view in the catalog `lake` | not supported |

## Alternatives considered

### Alternative A: update in place, and rely only on saved versions

- **How it would work:** the decision without the `corrections` table.
- **Why it is attractive:** it is the smallest solution, and saved versions show the figures before and after.
- **Why rejected:** the audit trail would disappear when someone removes a tag. A version also shows that a figure
  changed, but not why.

### Alternative B: old and new discount in two columns of `order_lines`

- **How it would work:** one more column, filled only for corrected lines.
- **Why it is attractive:** both figures are side by side, and no join or saved version is needed.
- **Why rejected:** it remembers one change. A second correction of the same line would overwrite the first. The
  column would be empty on 5,087,595 of 5,089,479 lines (5,089,479 - 1,884).

### Alternative C: a corrections table, joined at every query

- **How it would work:** `order_lines` is never changed. Each query combines it with `corrections`.
- **Why it is attractive:** nothing is overwritten, and any number of corrections fits.
- **Why rejected:** a query that forgets the join gives wrong revenue without an error. A view would hide the join, but
  the catalog does not support views.

## Consequences

- **What this buys:** one correct figure for everybody, a permanent reason for each change, and no visible
  half-finished month.
- **What this costs:** one more table, and one more step in each run. A tag keeps old files on disk.
- **What it costs the client if I am wrong:** revenue for `FS2603A` would be too high by up to GHS 347,582.51, the total
  of the corrections, or an auditor's question would have no answer.
- **What would make me revisit this:** corrections that arrive every day, corrections of other columns, or two jobs
  that must write at the same time.

**Rehearsed on the practice data** ([rehearse.txt](../evidence/rehearse.txt)):

- A rollback returns the tag `before_corrections` together with the tables, also after maintenance.
- A run killed while it writes leaves the readers' tables unchanged, and the same command then finishes.
- A second run refuses to start while the first holds the lock.
- A month processed again gives the same rows, and the other months keep their files.

**Limits:**

- A branch protects one table. The tables are published one after the other, so for a few seconds one can be newer than
  another. If a run dies in those seconds, the pipeline refuses any other month until the same command, or a full
  rebuild, has finished. This was rehearsed as well.
- A correction that Finance withdraws by leaving it out of the next list stays applied. Finance must send a new
  correction with a later date. If that is not possible, a person removes it from Finance's file as well as from the table
  `corrections`, and runs the month again. If it stayed in the file, the next run would add it again.

## What this survives

- **A second list from Finance:** it adds rows to `corrections`, and the same update applies them. A shorter list
  removes nothing.
- **A month processed again:** the update runs again after the load. The tag is not moved, because only a full rebuild
  has no corrected month in it.
- **A request to show the reason on each order line:** the reason is already stored, so the column can be filled from
  `corrections` without reading the exports again. **Update, 16 December 2026:** this request came, and
  [ADR-006](ADR-006-recent-days-and-reasons.md) filled the column in this way.
