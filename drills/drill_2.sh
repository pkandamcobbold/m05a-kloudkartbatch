#!/usr/bin/env bash
# Drill 2: drop a new export with one changed column beside the history, run the pipeline, and
# recover with runbooks/recovery.md. The pipeline must stop loudly, or handle the change correctly.
# Producing figures from the changed column without a word is the failure that is tested.
#
# Run from the repository folder, with bash (on Windows: Git Bash), after a complete full rebuild:
#     bash drills/drill_2.sh
# On macOS or Linux, if `python` is not found:  PYTHON=python3 bash drills/drill_2.sh
# About 12 minutes: the drill of 19 December 2026 ran from 20:54:10 to 21:05:34 GMT.
# Each screen goes to evidence/drill_2/, numbered in the order it was taken.
# Spark's own messages on the error channel are dropped: the pipeline prints its results and
# errors on the normal one.
#
# The new export repeats the newest export of orders (all of September 2026) with today's export
# time. Being the newest, its rows would replace the earlier ones, so a change that slipped
# through would reach Nana's figures. One of three changes is chosen at random, or the one named
# in CHANGE, for example:  CHANGE=type bash drills/drill_2.sh
#   rename   discount_ghs is called discount
#   type     unit_price_ghs arrives as a floating-point number instead of an exact decimal
#   add      a new column voucher_code appears
# The new folder is named after today's date (UTC), or after NEW_DAY=YYYY-MM-DD. The script
# refuses to start if that folder is already in the history or set aside: on a second run the
# same day, give another NEW_DAY. At the end the export stays in
# /home/jovyan/data/set_aside/orders/, noted in set_aside/README.txt, as runbook section 8 says.
#
# The drill of 19 December 2026 differed from this script:
# - Its command to set the export aside opened only the folder `orders` and failed with
#   "Permission denied". Its screen was renamed by hand to 08_set_aside_first_attempt.txt.
#   Steps 08 to 12 were then run by a copy of this script's lines from step 08 on, with a command
#   that moved the export to set_aside/ without a source folder and wrote no note. The export
#   was moved to set_aside/orders/ and noted by hand afterwards.
# - It had no CHANGE, no NEW_DAY, no check at the start, no check of the column in the message,
#   no check that steps 11 and 12 succeeded, and no `Exit code` line in 04_new_export.txt.
# - Steps 13 to 15 were run by hand at 21:15 GMT, with the same commands as below.
# The set-aside command below is the one of runbook section 8. It was tested after the drill on
# test folders, not in this script (evidence/set_aside_command_test.txt).

set -u
PYTHON=${PYTHON:-python}
COMPOSE=(docker compose -f environment/docker-compose.yml)
FOLDER=evidence/drill_2
MONTH=2026-09                                   # the month the new export holds
DATA=/home/jovyan/data
SOURCE_EXPORT=$DATA/history/orders/export_date=2026-10-02/part-00000.parquet
NEW_DAY=${NEW_DAY:-$(date -u +%Y-%m-%d)}
NEW_EXPORT=$DATA/history/orders/export_date=$NEW_DAY
CHANGES=(rename type add)
change=${CHANGE:-${CHANGES[$((RANDOM % ${#CHANGES[@]}))]}}
case $change in  # the column the pipeline's message must name for each change
    rename) column=discount_ghs ;;
    type) column=unit_price_ghs ;;
    add) column=voucher_code ;;
    *) echo "drill 2: CHANGE must be rename, type or add" >&2; exit 1 ;;
esac
# The files that run.py overwrites with each successful command on the full history
OVERWRITTEN=(runs_history versions_history promotion_results "month_${MONTH}_history"
             check_history)

dropped=no  # yes once the new export is in the history, until it is set aside
fail() {
    echo "drill 2: $*" >&2
    if [ "$dropped" = yes ]; then
        echo "drill 2: the changed export is still in the history and stops every run." \
             "Set it aside with runbooks/recovery.md section 8: orders, export_date=$NEW_DAY" >&2
    fi
    exit 1
}
"${COMPOSE[@]}" exec -T spark sh -c \
    "[ ! -e $NEW_EXPORT ] && [ ! -e $DATA/set_aside/orders/export_date=$NEW_DAY ]" ||
    fail "export_date=$NEW_DAY is already in the history or set aside (or the container is not" \
         "running): give another day, for example NEW_DAY=2099-01-01"

kept=$(mktemp -d)
finish() {  # on every exit: put the evidence files back
    for name in "${OVERWRITTEN[@]}"; do
        if [ -e "$kept/$name.txt" ]; then
            cp "$kept/$name.txt" "evidence/$name.txt"
        else
            rm -f "evidence/$name.txt"
        fi
    done
    rm -rf "$kept"
}
trap finish EXIT
trap 'exit 1' INT TERM
for name in "${OVERWRITTEN[@]}"; do
    [ -e "evidence/$name.txt" ] && cp "evidence/$name.txt" "$kept/"
done
mkdir -p "$FOLDER"

save() {  # file name, then the arguments of run.py: keep the screen in the drill folder
    local name=$1
    shift
    {
        echo "\$ python run.py $*"  # always written as `python`, also with PYTHON=python3
        echo "Captured $(date -u '+%Y-%m-%d %H:%M:%S') GMT"
        "$PYTHON" run.py "$@" 2>/dev/null
        echo "Exit code $?"
    } > "$FOLDER/$name.txt"
}
succeeded() {  # file name: stop the drill if that step failed
    grep -q "^Exit code 0" "$FOLDER/$1.txt" || fail "the step in $FOLDER/$1.txt failed"
}
in_container() {  # a command in the container; its output is saved with its own header
    local name=$1 command=$2
    {
        echo "\$ docker compose -f environment/docker-compose.yml exec -T spark sh -c '$command'"
        echo "Captured $(date -u '+%Y-%m-%d %H:%M:%S') GMT"
        "${COMPOSE[@]}" exec -T spark sh -c "$command" 2>&1 | tr -d '\r'
        echo "Exit code ${PIPESTATUS[0]}"
    } > "$FOLDER/$name.txt"
}

# Part A: the state before, then the new export.
save 01_runs_before runs history
save 02_versions_before versions history
save 03_promotion_results_before promotion-results

{
    echo "New export with one changed column: $change"
    echo "Captured $(date -u '+%Y-%m-%d %H:%M:%S') GMT"
    "${COMPOSE[@]}" exec -T spark sh -c "
        chmod u+w $DATA/history/orders && mkdir $NEW_EXPORT; made=\$?
        chmod a-w $DATA/history/orders
        [ \$made -eq 0 ] &&
        python - '$SOURCE_EXPORT' '$NEW_EXPORT/part-00000.parquet' '$change' <<'PYTHON'
import sys
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

source, target, change = sys.argv[1:]
table = pq.read_table(source)
now = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
table = table.set_column(table.schema.get_field_index('exported_at'), 'exported_at',
                         pa.array([now] * table.num_rows, pa.timestamp('us')))
table = table.drop_columns(['export_date'])  # the folder name gives it
if change == 'rename':
    table = table.rename_columns(['discount' if name == 'discount_ghs' else name
                                  for name in table.schema.names])
elif change == 'type':
    position = table.schema.get_field_index('unit_price_ghs')
    table = table.set_column(position, 'unit_price_ghs', table['unit_price_ghs'].cast(pa.float64()))
else:
    table = table.append_column('voucher_code', pa.nulls(table.num_rows, pa.string()))
pq.write_table(table, target)
print(f'{target}: {table.num_rows:,} rows, exported at {now} GMT')
print(table.schema)
PYTHON
        chmod -R a-w $NEW_EXPORT" 2>&1 | tr -d '\r'
    echo "Exit code ${PIPESTATUS[0]}"
} > "$FOLDER/04_new_export.txt"
grep -q "^Exit code 0" "$FOLDER/04_new_export.txt" ||
    { dropped=yes; fail "the new export was not made (part of it may be in the history)"; }
dropped=yes

# The run that meets it. It must stop, and name the file and the column.
save 05_month_run month "$MONTH" history
if grep -q "^Exit code 0" "$FOLDER/05_month_run.txt"; then
    fail "THE PIPELINE ABSORBED THE CHANGED EXPORT. See $FOLDER/05_month_run.txt"
fi
grep -q "export_date=$NEW_DAY" "$FOLDER/05_month_run.txt" ||
    fail "the run stopped, but its message does not name the new export"
grep -q "'$column'" "$FOLDER/05_month_run.txt" ||
    fail "the run stopped, but its message does not name the column $column"

# Part B: the runbook. Section 1, the message in section 2, then set the export aside, run
# the month again, and check.
save 06_runs_after runs history
save 07_versions_after versions history
# Runbook section 8: moving a folder needs write permission on the folder itself and on the one
# that holds it. Both are opened for the move and protected again after it, and the move is noted.
in_container 08_set_aside "
  source=orders folder=export_date=$NEW_DAY why='drill 2, change: $change'
  cd $DATA && mkdir -p \"set_aside/\$source\" &&
    chmod u+w \"history/\$source\" \"history/\$source/\$folder\" &&
    mv \"history/\$source/\$folder\" \"set_aside/\$source/\"; moved=\$?
  chmod a-w \"history/\$source\"
  [ \$moved -eq 0 ] || chmod a-w \"history/\$source/\$folder\" 2>/dev/null
  if [ \$moved -eq 0 ]; then
    chmod -R a-w \"set_aside/\$source/\$folder\"
    echo \"\$(date -u +%F) \$source/\$folder: \$why\" >> set_aside/README.txt
  fi
  exit \$moved"
succeeded 08_set_aside
dropped=no
save 09_month_again month "$MONTH" history
succeeded 09_month_again
save 10_check check history
succeeded 10_check
grep -q "All checks passed" "$FOLDER/10_check.txt" || fail "the second check did not pass"
save 11_promotion_results_after promotion-results
succeeded 11_promotion_results_after
save 12_runs_after runs history
succeeded 12_runs_after

save 13_versions_after versions history
succeeded 13_versions_after
in_container 14_set_aside \
    "cd $DATA && ls -l history/orders set_aside/orders && cat set_aside/README.txt"
succeeded 14_set_aside
{
    echo "Nana's figures after the recovery compared with evidence/promotion_results.txt," \
         "from --- output to --- measurement"
    echo "Captured $(date -u '+%Y-%m-%d %H:%M:%S') GMT"
    diff <(sed -n '/--- output/,/--- measurement/p' "$FOLDER/11_promotion_results_after.txt") \
         <(sed -n '/--- output/,/--- measurement/p' "$kept/promotion_results.txt") &&
        echo "No difference."
    echo "Exit code $?"
} > "$FOLDER/15_compare_with_saved_results.txt"
succeeded 15_compare_with_saved_results

if diff <(sed -n '/--- output/,/--- measurement/p' "$FOLDER/03_promotion_results_before.txt") \
        <(sed -n '/--- output/,/--- measurement/p' "$FOLDER/11_promotion_results_after.txt"); then
    echo "Nana's figures are the same before and after."
else
    fail "Nana's figures differ: see the lines above"
fi
