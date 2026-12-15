"""Run a command inside a container and report its time, peak memory and how it ended.

Usage: python measure_command.py <command> [arguments...]

The command may be killed for using too much memory. That is a result to report,
so this script itself still ends normally.
This script is to measure the data as the resources are limited. This is for the baseline measurement.
"""

import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

CGROUP = Path("/sys/fs/cgroup")  # where Linux publishes a container's limits
KIB = 1024
MIB = 1024**2


def out_of_memory_kills():
    """Return how many processes Linux has killed in this container for lack of memory."""
    for line in (CGROUP / "memory.events").read_text().splitlines():
        name, count = line.split()
        if name == "oom_kill":
            return int(count)
    raise RuntimeError("memory.events has no oom_kill counter")


def describe_ending(exit_code, kills):
    if exit_code == 0:
        return "finished"
    if exit_code == -signal.SIGKILL and kills > 0:
        return "killed by Linux for running out of memory (exit code 137)"
    return f"failed (exit code {exit_code})"


def main():
    command = sys.argv[1:]
    if not command:
        sys.exit("usage: python measure_command.py <command> [arguments...]")

    quota, period = (CGROUP / "cpu.max").read_text().split()
    memory_limit = int((CGROUP / "memory.max").read_text())
    print(f"Command      {' '.join(command)}")
    print(f"Started      {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} GMT")
    print(f"Limits       {int(quota) / int(period):g} CPUs, {memory_limit / MIB:,.0f} MiB memory")
    print("--- output of the command", flush=True)

    start = time.monotonic()
    process = subprocess.Popen(command, stderr=subprocess.STDOUT)
    # wait4 also returns the kernel's own record of the process's peak memory,
    # which is exact and survives even when the process is killed.
    _, status, usage = os.wait4(process.pid, 0)
    seconds = time.monotonic() - start
    ending = describe_ending(os.waitstatus_to_exitcode(status), out_of_memory_kills())

    print("--- measurement")
    print(f"Result       {ending}")
    print(f"Time         {seconds:,.1f} s")
    print(f"Peak memory  {usage.ru_maxrss * KIB / MIB:,.0f} MiB")


if __name__ == "__main__":
    main()
