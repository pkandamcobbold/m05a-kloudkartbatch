# Recovery: what to do when a run fails

For the person who gets the call at night. You need a terminal in the repository folder and Docker running. You do
not need to know how the pipeline works. Every command here is the same in PowerShell and bash. On macOS or Linux, type
`python3` if `python` is not found. Times are GMT.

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
| `stopped in <stage>, readers saw no change` | the tables as they were before the run | [section 2](#2-recover-from-a-failed-run) |
| `STOPPED WHILE PUBLISHING: tables may not match` | some new tables and some old ones | run the same command again **now**, or [roll back](#4-go-back-to-an-older-version) |

**To prove what readers saw, ask the tables themselves.** This list comes from Iceberg's own records, not from our log:

```bash
python run.py versions history
```

| The last column says | Meaning |
|---|---|
| `yes, now` | the version that readers see |
| `earlier, from 09:14:02` | readers saw it from that time until the next one |
| `never (work)` | a failed run wrote it to its hidden branch, and nobody could see it |
| `never` | a step on the way to the version above it |
| `(before_corrections)` | the version kept to show the figures before Finance's corrections |

Each table changes in one step. So readers see the old version or the new one of a table, never half of it. The tables change
one after the other, within a few seconds. Only a run that is marked `STOPPED WHILE PUBLISHING` can leave them different.

A run that is still working also looks stopped. On a quiet laptop, a full rebuild takes about
14 minutes and one month about 2. While other programs were in use, they took 24 and 5 minutes. To be sure,
start your command anyway: if another run is active, it answers `Another run is active` and changes nothing.

If the command itself fails, Docker or the container is not running. Run `python run.py setup`, then try again.

## 2. Recover from a failed run

1. Read the line under the failed run. It names the check or the file that stopped it.
2. Find it in this table. Use the first row that fits.

   | The message contains | Meaning | What to do |
   |---|---|---|
   | no message, and the run stopped in the middle | the program was killed, or the computer stopped | go to step 3 |
   | `cannot be read` | a file is damaged or was only partly copied | get the file again from the team that sent it |
   | `has no column`, `has an unknown column`, or one type `instead of` another | an export has a missing, new or changed column. The message names the file and the column | **do not edit the file.** Ask the team that sent it. If the change is meant, a developer adds a version in `src/pipeline/contracts.py` |
   | `files would be ignored` | an export lies in the wrong folder. The message names the file | move it to the right folder: [section 7](#7-add-a-new-export) |
   | `every paid price is near the catalogue price` | prices arrived in another unit, for example pesewas in a column for cedis | **do not edit the file.** Ask the team that sent it, then call a developer |
   | `every discount is the promised one, or Finance's` | an export lacks discounts, or gives them in another unit | ask the order team which, and Finance for corrections |
   | a message that ends with ``Run `upgrade` first`` | the tables are older than the code | run `python run.py upgrade history` once, then your command |
   | `other months keep their files` | a mistake in our code | call a developer. Readers saw no change |
   | `No file of ... holds rows of ...` | the export of that month has not arrived | wait for it |
   | `no line has two different corrections on one day` | Finance sent two answers for one order line | ask Finance which one is right, and for a new list |
   | `every discount is between 0 and the full price` | most likely a typing mistake in Finance's list | ask Finance for a new list |
   | `every promotion names a known category and product` | a spelling mistake in marketing's calendar | ask marketing for a new calendar |
   | `every order is recorded within a minute of its purchase` | a clock is wrong again, as in finding F-03 | call a developer. Do not work around it |
   | `No space left on device` | the disk is full | free space on the computer. Then run `python run.py maintain history` |
   | another failed check | the data breaks a rule that always held before | call a developer, and send the message |

3. Run the same command again, from the start. You do not need to clean up first: the next run removes what the failed
   one left behind.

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
- If it answers `stopped while it was publishing`, an earlier run left the tables half published. Run the month that
  the message names first.

## 4. Go back to an older version

Use this when a run finished, but its numbers turn out to be wrong.

1. Find the last good run with `python run.py runs history`. It must say `complete`.
2. Return all tables to it. Replace the example with the name in the first column.

   ```bash
   python run.py rollback 20261216T014420Z-1a2b history
   ```

   You see the list of runs again, with `roll back to ...` at the top, marked `complete`.

3. Tell Adwoa which run the tables now show, because figures that were copied after the bad run are wrong.

- **All tables go back together.** One table alone would no longer match the others.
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

- It deletes the hidden branch, the versions that nobody saw, and the files that belong to no version. Each line says how many.
- It is safe on the same day, because it refuses to start while a run is active. It changes no row and no version that readers saw.

`python run.py maintain history` is the larger, regular job. It also joins small files and removes old versions, but it
leaves lost files alone until they are a day old.

## 6. Remove a wrong correction

Corrections are kept for good, so leaving one out of the next list does not undo it. If Finance sent a wrong one, the
normal way is a new correction with a later date. If that is not possible, a developer deletes the row from the table
`corrections` and runs the month of that order again.

## 7. Add a new export

The pipeline reads only these places, inside the folder of the dataset:

| What arrived | Where it belongs |
|---|---|
| events | `/home/jovyan/data/history/clickstream/`, in a folder named after the day it arrived |
| order lines | `/home/jovyan/data/history/orders/`, in a folder named after the day it was exported |
| Finance's newest list | it replaces `/home/jovyan/data/history/corrections/finance_corrections.csv` |

1. Look for the file. This lists every export that is younger than a day, wherever it was put:

   ```bash
   docker exec kloudkart-spark-1 find /home/jovyan/data -type f -mtime -1
   ```

2. If it is inside `history` but in another folder, the next run stops and names it.
   **If it is outside `history`, no run sees it.** Ask whoever sent it to put it in the right place.
3. Run the month it belongs to (section 3). The first lines should say one file more than last time, as in
   `clickstream: every file has known columns  (9,230 files checked, ...)`.

**What is checked:** names and types of all columns, units of prices and discounts, and clocks. **What is not checked:** new
spellings of a city, a device or a referrer. They would pass, and no promotion figure depends on them.

## After the incident

Write a post-mortem within a day. [postmortems/README.md](../postmortems/README.md) says what goes in it. Then add to
this page what you missed.

## What was rehearsed

`python run.py rehearse` runs sections 1 to 5 on the practice data: a killed run, the table's own history, the clean-up, a half
published run, a rollback, maintenance, a stopped upgrade and three changed exports. The result is in
[rehearse.txt](../evidence/rehearse.txt). A file in the wrong folder and prices
in another unit are only tested with made-up rows ([test.txt](../evidence/test.txt)). These were not rehearsed: a full disk, a
damaged file, and section 6.
