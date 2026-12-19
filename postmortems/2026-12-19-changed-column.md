# 2026-12-19: a new export with a renamed column

- **Drill:** 2 of the brief, "change a column in a new export dropped beside the history"
- **Who ran it:** the project owner, not the instructor. The instructor's drill had not been confirmed, so it was run
  as practice on the full history. The person on call and the person who caused the failure were therefore the same.
- **When:** 19 December 2026, 20:54 to 21:06 GMT
- **Result:** the pipeline stopped loudly, 32 s after the export arrived, and named the file and the column. Readers
  saw no change. The runbook had no way to move the bad export out of the way. That step was added.
- **Evidence:** every screen, in the order it was taken, in [evidence/drill_2/](../evidence/drill_2/). The script is
  [drills/drill_2.sh](../drills/drill_2.sh).

## What was done to the system

The script copied the newest export of orders (`export_date=2026-10-02`, all of September 2026) into a new folder,
`orders/export_date=2026-12-19`, with today's export time and one changed column. Because its export time is the
newest, the pipeline would prefer its rows to the earlier ones. So a change that slipped through would reach Nana's
figures. The script chose the change at random from three: a renamed column, a changed type and an added column. It
chose the renamed column: `discount_ghs` became `discount`, with the same values (`04_new_export.txt`). Then it ran
`python run.py month 2026-09 history`.

## Timeline

All times GMT. Each time is the "Captured" line of the file named, unless the row says otherwise. All files are in
[evidence/drill_2/](../evidence/drill_2/).

| Time | What happened | File |
|---|---|---|
| 20:54:10 to 20:54:53 | the state before: runs, versions and Nana's promotion figures saved | `01_runs_before.txt`, `02_versions_before.txt`, `03_promotion_results_before.txt` |
| 20:56:18 | the new export is dropped: 256,672 rows, with `discount` in place of `discount_ghs` | `04_new_export.txt` |
| 20:56:21 | the month run starts, and logs its start at 20:56:38 | `05_month_run.txt` |
| 20:56:50 | it stops before it reads any row: `1 of 26 files in orders cannot be used: ...export_date=2026-12-19/part-00000.parquet has no column 'discount_ghs' and has an unknown column 'discount'` | `05_month_run.txt` |
| 20:56:52 | runbook section 1: the run list says `stopped in extract, readers saw no change`, with the same message under it | `06_runs_after.txt` |
| 20:57:09 | the tables' own history: no curated table has a new version. Only the run log has, as intended | `07_versions_after.txt` |
| 20:57:27 | runbook section 2 says "do not edit the file". To let the month run again, the export is moved aside. The first command fails: `Permission denied` | `08_set_aside_first_attempt.txt` |
| 20:58:07 | a corrected command moves it to `/home/jovyan/data/set_aside/`. It was later moved by hand to `set_aside/orders/` and noted in `set_aside/README.txt`, as section 8 now does (see 21:15:40) | `08_set_aside.txt` |
| 20:58:07 | runbook section 3: the month again. It checks 25 files of orders, not 26, and is `complete` at 21:00:13 (its own line) | `09_month_again.txt` |
| 21:00:14 | runbook section 2, step 4: `check history` starts. After 222.1 s, at about 21:03:57: all checks passed, 2,220 values and 0 differ | `10_check.txt` |
| 21:03:57 | Nana's promotion figures, compared with those of 20:54: identical | `11_promotion_results_after.txt` |
| 21:05:34 | the run list after the recovery | `12_runs_after.txt` |
| 21:15:22 to 21:15:40 | captured after the drill, with no run in between: the versions, the folders and the note in `set_aside/`, and Nana's figures compared with the saved ones | `13_versions_after.txt`, `14_set_aside.txt`, `15_compare_with_saved_results.txt` |

The changed export was stopped 32 s after it was dropped (20:56:18 to 20:56:50). The month was complete again 3 minutes
23 seconds after the stop (20:56:50 to 21:00:13), and the second way of checking, `check history`, had confirmed it
7 minutes 7 seconds after the stop (to about 21:03:57: the check's measurement started at 21:00:15, plus 222.1 s).

## Effect on Nana's numbers

None.

- **No wrong figure was made.** The run compared the columns of every file with the known versions of the export, in
  stage `extract`, and stopped before it read a single row. Had the file been read anyway, its September lines would
  have had no discount, and the promotions of that month would have looked more profitable (inferred, not tested).
- **Readers saw no change.** Between `02_versions_before.txt` and `07_versions_after.txt`, no curated table has a new
  version. The run log gained two, as it records every run. After the recovery (`13_versions_after.txt`), each curated
  table has one new version from the run of the month again, with the same number of rows as before.
- **The recovered figures are the same.** Between `--- output of the command` and `--- measurement`, the output of
  `python run.py promotion-results` at 21:03 is identical to the one at 20:54, for all 74 promotions. The same part is
  also identical to [promotion_results.txt](../evidence/promotion_results.txt) in the repository
  (`15_compare_with_saved_results.txt`).

## How it was noticed

By the pipeline itself, at once: the run stopped and printed the message, and the run list repeated it. The person
on call would see `stopped in extract` and the message, without opening any file.

## The runbook

**What worked:**

- Section 1 gave the state and the reason in one command.
- Section 2 found the row at once: `has no column`, `has an unknown column`. It said what it means, and not to edit the
  file.
- Section 3 and section 2, step 4 brought back the same figures, as shown above.

**What was wrong:**

- **It did not say how to get past a bad export.** A run checks every file before it reads one, so one bad export
  stops every month, not only the month it holds. The row said only "ask the team that sent it". Until they answer,
  no month could run.
- **The first command to move the export failed.** The raw folders are write-protected, so that nothing changes them.
  Moving a folder needs write permission on the folder itself and on the one that holds it. The first command opened
  only the folder `orders`, and Linux refused (`08_set_aside_first_attempt.txt`). Nothing changed, because the export
  stayed where it was.

## Why it could happen

The column was changed on purpose, so the question is why the recovery stalled. Three conditions came together:

1. The pipeline checks every file of a source before it reads any, so that no month uses a file of unknown shape.
   This is what stopped the wrong figures, and it is kept. It also means that one bad file blocks every month.
2. The raw folders are write-protected, so that nobody changes an export by mistake. That also blocks a careful move.
3. The rehearsals test a changed column only on a copy, in a temporary folder that is removed afterwards
   ([rehearse.txt](../evidence/rehearse.txt)). So the question of what to do with a bad export inside the history had
   never come up.

## Actions

All of them done on 19 December 2026:

1. **The runbook has a new section 8, "Set a bad export aside"**, with a command that opens both folders, moves the
   export, protects them again and notes what was set aside, and when and why:
   [runbooks/recovery.md](../runbooks/recovery.md). It says what the next run should show (one file less).
2. **The three rows for a bad file point to it:** an unreadable file, a missing, new or changed column, and prices in
   another unit (section 2).
3. **The drill can be repeated:** [drills/drill_2.sh](../drills/drill_2.sh), with the same command as section 8. That
   command was tested after the drill on test folders, not in the drill itself
   ([set_aside_command_test.txt](../evidence/set_aside_command_test.txt)). The script stops
   if the pipeline accepts the changed export, if its message does not name the export or the column, if a step of the
   recovery fails, or if Nana's figures differ.
4. **Kept as it is: one bad file stops every month.** Skipping the file and running on would hide it. A stop with the
   file's name is safer, and section 8 now gets every month running again within minutes.

Not tested in this drill: the two other changes the script can choose, a changed type and an added column. The
rehearsal refuses both on a copy, with the messages in [rehearse.txt](../evidence/rehearse.txt).
