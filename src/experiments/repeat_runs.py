"""Time the full rebuild and two months several times, and report the middle and the worst run.

Run through `python run.py repeat-runs`. Every run starts a Spark of its own, as it does in real
use. In a cold run the data files are first dropped from the computer's memory, so they come
from the disk. The warm runs take turns (month, month, rebuild, month, ...), so a laptop that
becomes slower during the test slows all three jobs alike.
"""

import argparse
import os
import re
import statistics
import subprocess
import sys
from datetime import datetime
from pathlib import Path

WARM_RUNS = 5
SHOWN = 3000  # characters: the end of a run's output, shown when it fails
DATA_FOLDERS = [Path("/home/jovyan/data"), Path("/home/jovyan/lake/warehouse")]
JOBS = {  # name: (arguments of the pipeline, limit in seconds from the brief)
    "month 2026-03": (["--month", "2026-03"], 3 * 60),
    "month 2025-12": (["--month", "2025-12"], 3 * 60),  # the month with the most events
    "full rebuild": ([], 20 * 60),
}
STAGES = ("extract", "load", "correct", "measure", "publish", "reconcile")
LOG_LINE = re.compile(r"^(\d\d:\d\d:\d\d)  ok +(\w+) ", re.MULTILINE)


def drop_from_memory(folders):
    """Ask Linux to forget the contents of these files, so the next run reads the disk."""
    os.sync()  # only contents that are already on the disk can be forgotten
    for folder in folders:
        for path in folder.rglob("*"):
            if path.is_file():
                file = os.open(path, os.O_RDONLY)
                try:
                    os.posix_fadvise(file, 0, 0, os.POSIX_FADV_DONTNEED)
                finally:
                    os.close(file)


def seconds_per_stage(started, output):
    """Return how long each stage took. The log shows when its last check ended.

    The first stage also holds the time that Spark needs to start.
    """
    ended = {stage: at for at, stage in LOG_LINE.findall(output)}
    durations, previous = [], started
    for stage in STAGES:
        clock = datetime.strptime(ended[stage], "%H:%M:%S")
        durations.append((clock - previous).seconds)  # also right when midnight passes
        previous = clock
    return durations


def run_once(job, kind, dataset):
    arguments, _ = JOBS[job]
    part = subprocess.run(
        ["python", "experiments/measure_command.py", "--must-finish",
         "spark-submit", "pipeline/main.py", "--dataset", dataset, *arguments],
        capture_output=True, encoding="utf-8")
    if part.returncode != 0:
        sys.exit(f"{job} failed:\n{part.stdout[-SHOWN:]}\n{part.stderr[-SHOWN:]}")
    started = re.search(r"^Started +\S+ (\S+) GMT", part.stdout, re.MULTILINE)[1]
    seconds = float(re.search(r"^Time +([\d,.]+) s", part.stdout, re.MULTILINE)[1].replace(",", ""))
    peak = re.search(r"^Peak memory +(\S+) MiB", part.stdout, re.MULTILINE)[1]
    stages = seconds_per_stage(datetime.strptime(started, "%H:%M:%S"), part.stdout)
    print(f"{started}  {kind:<5} {job:<15}{seconds:>9.1f}{peak:>8}"
          + "".join(f"{value:>10}" for value in stages), flush=True)
    return seconds


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=["history", "dev"], default="history")
    dataset = parser.parse_args().dataset

    print("Seconds per run and per stage, peak memory in MiB. 'load' includes the cleaning.\n")
    print(f"{'GMT':<10}{'kind':<6}{'job':<15}{'seconds':>9}{'peak':>8}"
          + "".join(f"{stage:>10}" for stage in STAGES), flush=True)
    cold, warm = {}, {job: [] for job in JOBS}
    for job in JOBS:
        drop_from_memory(DATA_FOLDERS)
        cold[job] = run_once(job, "cold", dataset)
    for _ in range(WARM_RUNS):
        for job in JOBS:
            warm[job].append(run_once(job, "warm", dataset))

    print(f"\n{WARM_RUNS} warm runs of each job, in seconds. p95 is interpolated between runs.")
    print(f"{'job':<15}{'cold':>9}{'fastest':>9}{'median':>9}{'p95':>9}{'worst':>9}{'limit':>7}"
          "  all runs inside the limit")
    for job, (_, limit) in JOBS.items():
        times = warm[job]
        p95 = statistics.quantiles(times, n=20, method="inclusive")[-1]
        inside = sum(seconds < limit for seconds in [cold[job], *times])
        print(f"{job:<15}{cold[job]:>9.1f}{min(times):>9.1f}{statistics.median(times):>9.1f}"
              f"{p95:>9.1f}{max(times):>9.1f}{limit:>7}  {inside} of {WARM_RUNS + 1}")


if __name__ == "__main__":
    main()
