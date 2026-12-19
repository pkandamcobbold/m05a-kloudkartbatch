# 2026-12-19: a month run killed while it wrote

- **Drill:** 1 of the brief, "stop one of your jobs part-way through a write to a curated table"
- **Who ran it:** the project owner, not the instructor. The instructor's drill had not been confirmed, so it was run
  as practice on the full history. The person on call and the person who caused the failure were therefore the same.
- **When:** 19 December 2026. Three tries: 19:08 to 19:23, 20:16 to 20:29 and 20:30 to 20:45 GMT. This report is about
  the third, the only one whose kill left a half-written table on disk. The first two are summed up at the end.
- **Result:** readers never saw a half-written table. The tables were recovered to the same figures. The first try
  found a wrong message in the run list, which was fixed.
- **Evidence:** every screen, in the order it was taken, in [evidence/drill_1/](../evidence/drill_1/). The earlier
  tries are in its folders `first_try/` and `second_try/`. The script that made the third try is
  [drills/drill_1.sh](../drills/drill_1.sh). It gained more checks after that try, and has not been run since.

## What was done to the system

The script started `python run.py month 2025-11 history`. November 2025 holds the Black Friday promotions, so a mistake
there would show in Nana's most important figures. It looked every second for data files of `events` that were newer
than the start of the run. When it saw the first one, it killed the pipeline inside the container with signal 9. Spark writes
many files at once, and each look takes about a second, so 51 files were on disk by then.
Signal 9 ends a program at once, as Linux does when memory runs out, so the pipeline could not clean up. The program
that measures the run was spared, so that it could record the failure.

## Timeline

All times GMT. Each time is the "Captured" line of the file named, unless the row says otherwise. All files are in
[evidence/drill_1/](../evidence/drill_1/).

| Time | What happened | File |
|---|---|---|
| 20:30:36 to 20:31:16 | the state before: runs, versions and Nana's promotion figures saved | `01_runs_before.txt`, `02_versions_before.txt`, `03_promotion_results_before.txt` |
| 20:32:29 | the command starts. The run gets the id `20261219T203241Z-8661` and logs its start at 20:32:45 | `04_killed_run.txt` |
| 20:33:10 | its last check before any write passes: "every product keeps its stored category" | `04_killed_run.txt` |
| 20:34:16 | its first file of `events` is seen, and the run is killed: 2 processes ended | `05_kill.txt` |
| 20:34:16 | runbook section 1: the run list says `stopped without a message after extract, readers saw no change` | `06_runs_after_kill.txt` |
| 20:34:41 | the tables' own history: no curated table has a new version. Only the run log has, as intended | `07_versions_after_kill.txt` |
| 20:35:03 | 51 data files of `events` were written by the dead run | `08_files_written_before_the_kill.txt` |
| 20:35:05 | runbook section 5: `clean-up history` removes what the run left | `09_clean_up.txt` |
| 20:36:05 | the history again: the hidden branch is gone | `10_versions_after_clean_up.txt` |
| 20:36:26 | runbook section 3: the same month again, `complete` at 20:39:20 (its own line) | `11_month_again.txt` |
| 20:39:21 | runbook section 2, step 4: `check history` starts. After 198.5 s, at about 20:42:40: all checks passed, 2,220 values and 0 differ | `12_check.txt` |
| 20:42:40 | Nana's promotion figures, compared with those of 20:31: identical | `13_promotion_results_after.txt` |
| 20:43:54 to 20:44:17 | the run list and the history, after the recovery | `14_runs_after.txt`, `15_versions_after.txt` |

The month was complete again 5 minutes 4 seconds after the kill (20:34:16 to 20:39:20). The second way of checking,
`check history`, had confirmed it 8 minutes 24 seconds after the kill (20:34:16 to about 20:42:40: the check's measurement
started at 20:39:22, plus 198.5 s).

Each file except `05_kill.txt` and `08_files_written_before_the_kill.txt` starts with two time lines: "Captured", when
the script began the command, and "Started", when the measurement began, up to a second later.

## Effect on Nana's numbers

None. Readers saw the tables of the previous complete run the whole time, and their figures are the correct ones.

- **The table was half written on disk.** The dead run had written 51 data files of `events`
  (`08_files_written_before_the_kill.txt`). A complete run of one month adds 150 (`15_versions_after.txt`, column
  "files added").
- **No half result was visible.** Those files belonged to no version, because only the run's last step would have
  committed them. After the kill, `events` still showed version `7927109452092821235` as `yes, now`, as before it. The
  mark `(work)` means that the run's hidden branch pointed at that same version: the run had committed nothing. The
  same holds for `order_lines` and `quarantine`, and the other four curated tables had no new version
  (`07_versions_after_kill.txt`).
- **The recovered figures are the same.** Between `--- output of the command` and `--- measurement`, the output of
  `python run.py promotion-results` at 20:42 is identical to the one at 20:31, for all 74 promotions. Only the start
  time, the duration and the memory differ. The same part is also identical to
  [promotion_results.txt](../evidence/promotion_results.txt) in the repository.
- **Adwoa could have seen one thing:** the run log, which records every run as it goes, showed the run as unfinished.
  That is intended.

## How it was noticed

By a person, at once, because the person on call had caused the failure. In a real night, the sign would have been a
missing `run        complete` line, or a run list whose newest run is not `complete`. Nothing raises an alarm on its
own: no run is scheduled, so a person always starts it and sees its end ([recovery.md](../runbooks/recovery.md), first
paragraph).

## The runbook

**What worked:**

- Section 1 told the state within a minute of the kill (the command took 24.3 s), and the tables' own history proved it,
  without our log.
- Section 2, step 3 sent a run with no message straight to "run it again". The runbook needs no clean-up first. It was
  done first here because the brief asks to clean up what the failed run left.
- Section 5 (`clean-up`) removed the hidden branch and the files of the dead run. It deleted 57 lost files of `events`:
  the dead run's 51, and 6 others. It also deleted 6 of `order_lines`, 7 of `quarantine` and 14 of the run log. The
  second try, whose run wrote no file, deleted exactly the same 6, 6, 7 and 14
  (`second_try/08_files_written_before_the_kill.txt`, `second_try/09_clean_up.txt`). Between the two clean-ups, the
  only complete run was the month run of the second try's recovery. So a complete month run seems to leave these
  files itself (inferred from the equal counts, not measured). They hold no rows that readers see.
- Section 3 and section 2, step 4 brought back the same figures, as shown above.

**What was wrong:**

- **The run list named the wrong stage**, found in the first try. It said `stopped in load`, but that run died in
  `correct`. The run log saves its lines once per stage, when the stage ends. A run that is killed never saves the
  stage it was in, so the list named the last stage that had saved its lines. At night it points the person on call to
  the wrong part of the run. Fixed during the first try (actions 1 to 3).
- **The clean-up's count includes files that the failed run did not write**, and the runbook did not say so. It now
  does. It also said that the next run removes what a failed one left. The next run replaces the hidden branch, but
  the files stay until a clean-up or maintenance. The runbook now says so.
- **Found in the first try, during its recovery:** the fix of the message went in at 19:13, before that try's clean-up
  (`first_try/08_runs_with_new_message.txt`).

## Why it could happen

The kill was planned, so the question is why the run list was wrong. Three conditions came together:

1. The run log is written once per stage, not once per line, to keep the number of small files down.
2. The run list took the last stage it found in the log as the stage the run stopped in. That is true when a run
   writes down why it stops, a failed check or an error, if that stage had already logged a line. It is not true when
   the run is killed.
3. The rehearsal of a killed run checked only `readers saw no change`, not the name of the stage. So that rehearsal,
   one of 19, passed with the wrong wording.

## Actions

Actions 1 to 4 were done on 19 December 2026. Action 5 is open, and action 6 was accepted without a change:

1. **The run list now tells the two cases apart.** A run that wrote down why it stopped still says
   `stopped in <stage>`. A run with no message says `stopped without a message after <stage>`:
   [src/pipeline/recover.py](../src/pipeline/recover.py). The second and third try show the new wording.
2. **The rehearsal checks the exact wording**, so this cannot come back silently:
   [src/checks/rehearse_failures.py](../src/checks/rehearse_failures.py). All 19 rehearsals passed again
   ([rehearse.txt](../evidence/rehearse.txt)).
3. **The runbook explains both messages**, and that the clean-up's count includes older files:
   [runbooks/recovery.md](../runbooks/recovery.md), sections 1, 2 and 5.
4. **The drill can be repeated:** [drills/drill_1.sh](../drills/drill_1.sh). It stops if the run ends early, if the
   kill finds no process, if the run was not stopped or wrote no file, if a step of the recovery fails, or if Nana's
   figures differ. It puts back the evidence files that `run.py` overwrites.
5. **Open, not done: why a complete month run leaves 33 files that belong to no version** (6 + 6 + 7 + 14). They cost
   only disk space, and every clean-up removes them.
6. **No alarm: accepted, not changed.** No run is scheduled, so the person who starts a run sees its end. If runs are
   ever scheduled, an alarm on a run without `complete` is needed.

## The two earlier tries

Both ran the same recovery, and both ended with all checks passed and Nana's figures identical to before.

| Try | When the kill came | What it showed | Why it was not enough |
|---|---|---|---|
| first, 19:08 to 19:23 | 0 to 29 s after the last line of `transform`, chosen at random (22) | the wrong stage in the run list. The run had written its versions to the hidden branch: three marked `never (work)` and one `never`, none seen by readers | the kill came 9 s after the run's last write (19:11:51 to 19:12:00), during the checks of `correct` |
| second, 20:16 to 20:29 | 10 to 49 s after the last check, chosen at random (28 after it was seen) | the new wording, `stopped without a message after extract` | the run was writing `events`, but no file was on disk yet: 0 files |

The first try ran an earlier copy of the script, and its kill command used the container name `kloudkart-spark-1`.
Its file `first_try/04_killed_run.txt` ends with `Exit code 0`, although its measurement says
`Result failed (exit code -9)`: that copy waited for the run without naming it, and such a wait always returns 0. The
script now names the run, which `04_killed_run.txt` of the third try shows as `Exit code 1`.
