# Recovery: what to do when a run fails

For the person who gets the call when a run fails, also at night. A person starts every run: nothing is scheduled. You
need a terminal in the repository folder and Docker running. You do not need to know how the pipeline works. Every
command here is the same in PowerShell and bash, except the block of several lines in section 8: run that one in
bash, or on Windows in Git Bash. On macOS or Linux, type `python3` if `python` is not found. Times are
GMT.

**Rules that keep you safe:**

- The raw exports are never changed, so every table can always be built again.
- Readers see new data only when all checks have passed. A failed run normally changes nothing for them.
- Never delete files by hand inside the Docker volumes.

## 1. Did the run finish?

```bash
python run.py runs history
```

You see the latest runs, with the newest first. Read the last column.

| The last column says | What readers see | What to do |
|---|---|---|
| `complete` | the new tables | nothing |
| `stopped in <stage>, readers saw no change` | the tables as they were before the run. The line under it says why: a failed check or an error. The stage is the last one that saved its lines | [section 2](#2-recover-from-a-failed-run) |
| `stopped without a message after <stage>, readers saw no change` | the tables as they were before the run. The run was killed, or the computer stopped, in a later stage, which the list cannot name | [section 2](#2-recover-from-a-failed-run) |
| `PUBLISHED, BUT THE LAST COUNT FAILED: do not rely on the tables` | the new tables, but some rows are missing or double | [roll back](#4-go-back-to-an-older-version) **now**, then call a developer |
| `STOPPED WHILE PUBLISHING: tables may not match` | some new tables and some old ones | run the same command again **now**, or [roll back](#4-go-back-to-an-older-version) |

**To prove what readers saw, ask the tables themselves.** This list comes from Iceberg's own records, not from our log:

```bash
python run.py versions history
```

| The last column says | Meaning |
|---|---|
| `yes, now` | the version that readers see |
| `earlier, from 2026-12-16 09:14:02` | readers saw it from that time until the next one |
| `never (work)` | a failed run wrote it to its hidden branch, and nobody could see it |
| `never` | a step on the way to the version above it |
| `(before_corrections)` | the version kept to show the figures before Finance's corrections |

Each table changes in one step. So readers see the old version or the new one of a table, never half of it. The tables change
one after the other, within a few seconds. Only a run that is marked `STOPPED WHILE PUBLISHING` can leave them different.

A run that is still working also looks stopped. On a quiet laptop, a full rebuild takes about
14 minutes and one month 2 to 3. While other programs were in use, they took 24 and 5 minutes. To be sure,
start your command anyway: if another run is active, it answers `Another run is active` and changes nothing.

If the command itself fails, Docker or the container is not running. Run `python run.py setup`, then try again.

## 2. Recover from a failed run

1. Read the result of the failed run, and the line under it. That line names the check or the file that stopped it.
   A run that was killed has no line under it.
2. Find it in this table. Use the first row that fits.

   | The message contains | Meaning | What to do |
   |---|---|---|
   | `stopped without a message` | the program was killed, or the computer stopped | go to step 3 |
   | `cannot be read` | a file is missing, damaged or only partly copied, or a value in a CSV file does not fit its column, such as a word where a number belongs. The message names the file | get the file again from the team that sent it. If it is a new export, set it aside meanwhile ([section 8](#8-set-a-bad-export-aside)) |
   | `has no column`, `has an unknown column`, or one type `instead of` another | an export has a missing, new or changed column. The message names the file and the column | **do not edit the file.** Set it aside ([section 8](#8-set-a-bad-export-aside)), so that every month can run again. Ask the team that sent it for a corrected export. If the change is meant, a developer adds a version in `src/pipeline/contracts.py` |
   | `files would be ignored`, `unexpected file` or `no files in` | an export lies in the wrong folder, has an unusual name, or is missing. The message names the file or the folder | move it to the right folder: [section 7](#7-add-a-new-export) |
   | `every paid price is near the catalogue price` | prices arrived in another unit, for example pesewas in a column for cedis | **do not edit the file.** If it is a new export, set it aside ([section 8](#8-set-a-bad-export-aside)). Ask the team that sent it, then call a developer |
   | `every discount is the promised one, or Finance's` | an export lacks discounts, or gives them in another unit | ask the order team which, and Finance for corrections |
   | a message that ends with ``Run `upgrade` first`` | the tables are older than the code | run `python run.py upgrade history` once, then your command |
   | `other months keep their files` | a mistake in our code | call a developer. Readers saw no change |
   | `is outside the history` | the month is before October 2024 or after September 2026 | check the month. If you need a later one, call a developer: [section 7](#7-add-a-new-export) |
   | `No file of ... holds rows of ...` | the export of that month has not arrived | wait for it |
   | `no line has two different corrections on one day` | Finance sent two answers for one order line | ask Finance which one is right, and for a new list. If the wrong one was already used in an earlier run, the right one needs a later date in `raised_on`, or a developer follows [section 6](#6-remove-a-wrong-correction) |
   | `every discount is between 0 and the full price` | most likely a typing mistake in Finance's list | ask Finance for a new list |
   | `every promotion names a known category and product` | a spelling mistake in marketing's calendar | ask marketing for a new calendar |
   | `no value is empty in the ...` | a cell is empty in the catalogue, marketing's calendar or Finance's list. The message names which | ask the team that sent it for a complete file |
   | `every product keeps its stored category` | the new catalogue lacks a product, or moved one to another category. Past sales would change | ask the catalogue team if it is meant. If not, get a corrected catalogue. If it is, call a developer, because old sales need a decision |
   | `every order is recorded within a minute of its purchase` | a clock is wrong again, as in finding F-03 | call a developer. Do not work around it |
   | `No space left on device` | the disk is full | free space on the computer. Then run `python run.py maintain history` |
   | another failed check | the data breaks a rule that always held before | call a developer, and send the message |

3. Run the same command again, from the start. You do not need to clean up first: the next run replaces the hidden
   branch of the failed one. The files that the failed run wrote stay on disk, seen by nobody, until a clean-up or
   maintenance removes them (section 5).

   ```bash
   python run.py rebuild history
   ```

   For one month, use the command in section 3 instead. The last line of the pipeline's output should say
   `run        complete`.

4. Check the result a second way. This takes 3 to 4 minutes.

   ```bash
   python run.py check history
   ```

   Every line should start with `ok`.

## 3. Run one month again

Use this when a newer export of a month arrives, or when you want to be sure that a month is right. Type the month as
year and month, for example March 2026:

```bash
python run.py month 2026-03 history
```

- The other months keep their data files. Only Finance's corrections can change a line of another month.
- Running it twice does no harm. The second run gives the same rows.
- If it answers `stopped while it was publishing`, an earlier run left the tables half published. The
  message names that run. Run the same command again first, or a full rebuild.

## 4. Go back to an older version

Use this when a run finished, but its numbers turn out to be wrong.

1. Find the last good run with `python run.py runs history`. It must say `complete`.
2. Return all tables to it. Replace the example with the name in the first column.

   ```bash
   python run.py rollback 20261216T014420Z-1a2b history
   ```

   You see the list of runs again, with `roll back to ...` at the top, marked `complete`.

3. Tell Adwoa which run the tables now show, because figures that were copied after the bad run are wrong.

- **All tables go back together.** One table alone would no longer match the others. The version `before_corrections`
  goes back too, so the figures before and after Finance's corrections still come from the same run.
- **Nothing is lost.** The bad version stays until maintenance removes it. To undo the rollback, roll back to
  the newer run.
- **How far back you can go:** `python run.py maintain history` keeps the tables of the last two complete runs. If a
  version is gone, the command says so and changes nothing. Use a full rebuild instead.

## 5. Clean up

Nothing has to be cleaned before the next run. Files of failed runs only take disk space. To remove them at
once:

```bash
python run.py clean-up history
```

- It deletes the hidden branch, the versions that nobody saw, and the files that belong to no version. Each line says
  how many. The count of files includes files that the failed run did not write, so it can be larger than what that
  run wrote. In [drill 1](../postmortems/2026-12-19-killed-month-run.md), 6 of the 57 files of `events` it deleted were
  not the failed run's.
- It is safe on the same day, because it refuses to start while a run is active. It changes no row and no version that
  readers saw.

`python run.py maintain history` is the larger, regular job. It also joins small files and removes old versions, but it
leaves lost files alone until they are a day old.

## 6. Remove a wrong correction

Corrections are kept for good, so leaving one out of the next list does not undo it. If Finance sent a wrong one, the
normal way is a new correction with a later date. If that is not possible, a developer does this, in this order:

1. Ask Finance for a list without the wrong row. If it stays in the list, the next run adds it again.
2. Make sure that no run is active, because this command does not check it (`python run.py runs history`). Then delete the
   row from the table `corrections`. Replace the three values with those of the wrong row:

   ```bash
   docker compose -f environment/docker-compose.yml exec spark /usr/local/spark/bin/spark-sql -e "DELETE FROM lake.kk.corrections WHERE order_id = 'ORDER' AND line_no = 1 AND raised_on = DATE'2026-09-18'"
   ```

3. Run the month of that order again.

## 7. Add a new export

The pipeline reads only these places, inside the folder of the dataset:

| What arrived | Where it belongs |
|---|---|
| events | `/home/jovyan/data/history/clickstream/`, in a folder named after the day it arrived |
| order lines | `/home/jovyan/data/history/orders/`, in a folder named after the day it was exported |
| Finance's newest list | it replaces `/home/jovyan/data/history/corrections/finance_corrections.csv` |

1. Look for the file. This lists every export that is younger than a day, wherever it was put:

   ```bash
   docker compose -f environment/docker-compose.yml exec spark find /home/jovyan/data -type f -mtime -1
   ```

2. If it is inside `history` but in another folder, the next run stops and names it.
   **If it is outside `history`, no run sees it.** Ask whoever sent it to put it in the right place.
3. If you received the file yourself, copy it from your computer. The folders inside the container are write-protected, but
   this command may still add to them. This example adds the orders of September 2026,
   exported a second time on 3 November 2026. Give a new export a new folder, so that it never replaces an old one:

   ```bash
   docker compose -f environment/docker-compose.yml cp export_date=2026-11-03 spark:/home/jovyan/data/history/orders/
   ```

4. Run the month it belongs to (section 3). The first lines should say one file more than last time, as in
   `orders: every file has known columns  (26 files checked, ...)` after the example above.

**A month after September 2026 cannot be added yet.** The pipeline covers the two years of the brief, and a full rebuild sets
later rows aside in `quarantine`. A developer first moves `PERIOD_END` in [config.py](../src/pipeline/config.py).

**What is checked:** names and types of all columns, units of prices and discounts, and clocks. **What is not checked:** new
spellings of a city, a device or a referrer. They would pass, and no promotion figure depends on them.

## 8. Set a bad export aside

Use this when a new export stops every run, and the team that sent it must look at it first. The run refuses all
months while the file lies in the history, because it checks every file before it reads one. Moving the export out
of `history` lets the other months run. Nothing is deleted, and the export can be moved back once it is corrected.

1. Find the source and the folder of the export in the message, for example `orders` and `export_date=2026-12-19`.
2. Move it to `/home/jovyan/data/set_aside/<source>/`. The raw folders are write-protected, and moving a folder needs
   write permission on the folder itself and on the one that holds it. So the command opens both, moves the folder
   and protects them again. It writes one line in `set_aside/README.txt`, with the date, the folder and the reason,
   so that what was left out stays on record. Set `source`, `folder` and `why` on the second line:

   ```bash
   docker compose -f environment/docker-compose.yml exec spark sh -c '
     source=orders folder=export_date=2026-12-19 why="discount_ghs renamed to discount"
     cd /home/jovyan/data && mkdir -p "set_aside/$source" &&
       chmod u+w "history/$source" "history/$source/$folder" &&
       mv "history/$source/$folder" "set_aside/$source/"; moved=$?
     chmod a-w "history/$source"
     [ $moved -eq 0 ] || chmod a-w "history/$source/$folder" 2>/dev/null
     if [ $moved -eq 0 ]; then
       chmod -R a-w "set_aside/$source/$folder"
       echo "$(date -u +%F) $source/$folder: $why" >> set_aside/README.txt
     fi
     exit $moved'
   ```

   It prints nothing when it works. `No such file or directory` means the source or the folder is wrong: nothing
   moved and nothing was written down. `cannot move ... Directory not empty` or `Permission denied` after `mv` means
   a folder of that name is already set aside: add a suffix to the old one, for example `export_date=2026-12-19_1`,
   with the same `chmod u+w` and `mv`. Either way the export stays protected where it was. The command was tested on
   19 December 2026 twice in a row on empty test folders, and once with a wrong folder name:
   [set_aside_command_test.txt](../evidence/set_aside_command_test.txt).
3. Run the month again (section 3). The first lines should say one file less than in the failed run, for example
   `orders: every file has known columns  (25 files checked, ...)` after `1 of 26 files`.
4. When a corrected export arrives, add it as a new export (section 7).

## After the incident

Write a post-mortem within a day. [postmortems/README.md](../postmortems/README.md) says what goes in it. Then add to
this page what you missed.

| Date | What happened | Post-mortem | What changed on this page |
|---|---|---|---|
| 19 December 2026 | drill 1: a month run killed while it wrote, run as practice by the project owner with [drills/drill_1.sh](../drills/drill_1.sh), in three tries | [2026-12-19-killed-month-run.md](../postmortems/2026-12-19-killed-month-run.md) | the two messages of a stopped run in sections 1 and 2, and the count of the clean-up in section 5 |
| 19 December 2026 | drill 2: a new export with a renamed column, run as practice by the project owner with [drills/drill_2.sh](../drills/drill_2.sh) | [2026-12-19-changed-column.md](../postmortems/2026-12-19-changed-column.md) | section 8, how to set a bad export aside, and links to it from three rows of section 2 |

## What was rehearsed

`python run.py rehearse` runs sections 1 to 5 on the practice data: a killed run, the table's own history, the
clean-up, a half published run, a rollback, maintenance, a stopped upgrade and three changed exports. The result
is in [rehearse.txt](../evidence/rehearse.txt). A file in the wrong folder, a file that cannot be read, prices
in another unit and an empty cell are only tested with made-up rows ([test.txt](../evidence/test.txt)). Deleting a
correction (section 6) was tried by hand on the practice data on 17 December 2026. The next run added it again,
because it was still in Finance's list. Drill 2 set an export aside on the full history with an earlier, simpler form of
the section 8 command ([08_set_aside.txt](../evidence/drill_2/08_set_aside.txt)). The command in section 8 was
tested afterwards on empty test folders only
([set_aside_command_test.txt](../evidence/set_aside_command_test.txt)). A full disk was not rehearsed.
