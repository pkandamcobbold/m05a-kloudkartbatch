#!/usr/bin/env bash
# Drill 1: kill a run of one month while it writes the events table, then recover it with
# runbooks/recovery.md and check that Nana's figures are the same as before.
#
# Run from the repository folder, with bash (on Windows: Git Bash), after a complete full rebuild:
#     bash drills/drill_1.sh
# On macOS or Linux, if `python` is not found:  PYTHON=python3 bash drills/drill_1.sh
# It changes the full history's tables and restores them to the same figures. About 15 minutes.
# Each screen goes to evidence/drill_1/, numbered in the order it was taken. Spark's own messages
# on the error channel are dropped: the pipeline prints its results and errors on the normal one.
#
# This script made the third try of 19 December 2026. After it, the script gained the checks that
# each step of the recovery succeeded, the comparison with evidence/promotion_results.txt, a check
# that the file count is a number, and TZ=UTC for `find`. It has not been run since.
# Two earlier copies made the first and the
# second try, whose screens are in evidence/drill_1/first_try/ and second_try/.
# The second copy killed 10 to 49 s after the last check, chosen at random. It hit the write of
# the events, but before any file was on disk
# (evidence/drill_1/second_try/08_files_written_before_the_kill.txt). It also did not stop when a
# step of the recovery failed. Otherwise it was this script.
# The first copy differed in six ways:
# - It killed 0 to 29 s after the last line of `transform`. That came after the run's last
#   write, during the checks of `correct`, so it did not hit a write.
# - It did not check that the kill hit a process, or that the run then failed.
# - It waited for the killed run without naming it. Such a wait always returns 0, so
#   first_try/04_killed_run.txt ends with "Exit code 0", although the run failed.
# - It killed through `docker exec kloudkart-spark-1`, a name that holds only for the project
#   name `kloudkart`, and the first time line in every file of run.py output was labelled "Started".
# - It did not put back the evidence files that run.py overwrites.
# - Its file 08 was the run list again, after the message was fixed during that try
#   (08_runs_with_new_message.txt), not a count of files.

set -u
PYTHON=${PYTHON:-python}
COMPOSE=(docker compose -f environment/docker-compose.yml)
FOLDER=evidence/drill_1
MONTH=2025-11                                  # the month of the Black Friday promotions
SECONDS_TO_WAIT=600
SECONDS_BETWEEN_LOOKS=1
EVENTS_DATA=/home/jovyan/lake/warehouse/kk/events/data
# The files that run.py overwrites with each successful command on the full history
OVERWRITTEN=(runs_history versions_history promotion_results "month_${MONTH}_history"
             check_history clean_up_history)

fail() { echo "drill 1: $*" >&2; exit 1; }

kept=$(mktemp -d)
run=""
finish() {  # on every exit: stop run.py if it still runs, and put the evidence files back.
            # A pipeline that it started may still run in the container: `runs history` shows it.
    [ -n "$run" ] && kill "$run" 2>/dev/null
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

# Part A: the state before, then the kill.
save 01_runs_before runs history
save 02_versions_before versions history
save 03_promotion_results_before promotion-results

killed_run=$FOLDER/04_killed_run.txt
started=$(date -u '+%Y-%m-%d %H:%M:%S')
{ echo "\$ python run.py month $MONTH history"; echo "Captured $started GMT"; } > "$killed_run"
"$PYTHON" run.py month "$MONTH" history 2>/dev/null >> "$killed_run" &
run=$!
new_event_files() {  # data files of events written since the run started. TZ=UTC: $started is UTC
    local count
    count=$("${COMPOSE[@]}" exec -T spark sh -c \
        "TZ=UTC find $EVENTS_DATA -name '*.parquet' -newermt '$started' | wc -l" | tr -d '\r')
    case $count in
        ''|*[!0-9]*) fail "could not count the files of events: is the container running?" ;;
    esac
    echo "$count"
}
# Wait until the run has written its first file of events: from then on the table is half
# written on disk, and only the run's final commit would make the files part of a version.
deadline=$((SECONDS + SECONDS_TO_WAIT))
until [ "$(new_event_files)" -gt 0 ]; do
    kill -0 "$run" 2>/dev/null || fail "the run ended before it wrote. See $killed_run"
    [ "$SECONDS" -lt "$deadline" ] || fail "the run wrote no file of events in time"
    sleep "$SECONDS_BETWEEN_LOOKS"
done
# Signal 9 ends the pipeline at once, as Linux does when memory runs out. The program that
# measures the run is spared, so that it can record the failure. It prints how many it ended.
ended=$("${COMPOSE[@]}" exec -T spark sh -c \
    'n=0; for p in $(pgrep -f "pipeline/main.py"); do
         grep -q measure_command /proc/$p/cmdline || { kill -9 $p && n=$((n + 1)); }
     done; echo $n' | tr -d '\r')
[ "${ended:-0}" -gt 0 ] || fail "the kill found no process of the pipeline"
echo "$(date -u +%H:%M:%S)  killed $ended processes of the run with signal 9, as soon as its" \
     "first file of events was seen" > "$FOLDER/05_kill.txt"
wait "$run"
echo "Exit code $?" >> "$killed_run"
run=""
grep -q "^Result *failed" "$killed_run" || fail "the run was not stopped by the kill"

# What it left: the history of every table, and the files of events it wrote before it died.
save 06_runs_after_kill runs history
save 07_versions_after_kill versions history
written=$(new_event_files)
{
    echo "Files of events that were written after the run started, $started GMT"
    echo "Captured $(date -u '+%Y-%m-%d %H:%M:%S') GMT"
    echo "$written"
} > "$FOLDER/08_files_written_before_the_kill.txt"
[ "$written" -gt 0 ] || fail "the run wrote no file before it died"

# Part B: the runbook, sections 5 and 3, then section 2, step 4, and the figures again.
succeeded() {  # file name: stop the drill if that step of the recovery failed
    grep -q "^Exit code 0" "$FOLDER/$1.txt" || fail "the step in $FOLDER/$1.txt failed"
}
save 09_clean_up clean-up history
succeeded 09_clean_up
save 10_versions_after_clean_up versions history
save 11_month_again month "$MONTH" history
succeeded 11_month_again
save 12_check check history
succeeded 12_check
grep -q "All checks passed" "$FOLDER/12_check.txt" || fail "the second check did not pass"
save 13_promotion_results_after promotion-results
save 14_runs_after runs history
save 15_versions_after versions history

if diff <(sed -n '/--- output/,/--- measurement/p' "$FOLDER/03_promotion_results_before.txt") \
        <(sed -n '/--- output/,/--- measurement/p' "$FOLDER/13_promotion_results_after.txt"); then
    echo "Nana's figures are the same before and after."
else
    fail "Nana's figures differ: see the lines above"
fi
if diff <(sed -n '/--- output/,/--- measurement/p' "$FOLDER/13_promotion_results_after.txt") \
        <(sed -n '/--- output/,/--- measurement/p' "$kept/promotion_results.txt"); then
    echo "They are also the same as in evidence/promotion_results.txt."
else
    fail "Nana's figures differ from evidence/promotion_results.txt"
fi
