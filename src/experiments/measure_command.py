"""Run a command inside a container and report its time, peak memory and how it ended.

Usage: python measure_command.py [--must-finish] <command> [arguments...]

The command may be killed for using too much memory. In an experiment that is a result to
report, so this script then ends normally. Any other failure makes this script fail too.
With --must-finish, which the pipeline uses, a killed command is a failure as well.
It is used for all three engines, because each container has limited resources.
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


def main():
    command = sys.argv[1:]
    must_finish = command[:1] == ["--must-finish"]
    if must_finish:
        command = command[1:]
    if not command:
        sys.exit("usage: python measure_command.py [--must-finish] <command> [arguments...]")

    quota, period = (CGROUP / "cpu.max").read_text().split()
    memory_limit = int((CGROUP / "memory.max").read_text())
    print(f"Command      {' '.join(command)}")
    print(f"Started      {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} GMT")
    print(f"Limits       {int(quota) / int(period):g} CPUs, {memory_limit / MIB:,.0f} MiB memory")
    print("--- output of the command", flush=True)

    kills_before = out_of_memory_kills()
    start = time.monotonic()
    process = subprocess.Popen(command)
    # wait4 also returns the kernel's own record of peak memory, which survives even
    # when the process is killed. If the command starts other processes, this is the
    # peak of the largest one, not their sum.
    # Python repeats a wait that a signal interrupted (PEP 475). Ctrl-C raises
    # KeyboardInterrupt instead: then stop the command too, so it does not run on unmeasured.
    try:
        _, status, usage = os.wait4(process.pid, 0)
    except KeyboardInterrupt:
        process.kill()
        process.wait()
        print("--- measurement\nResult       stopped by Ctrl-C, not measured", flush=True)
        raise
    seconds = time.monotonic() - start
    exit_code = os.waitstatus_to_exitcode(status)
    out_of_memory = exit_code == -signal.SIGKILL and out_of_memory_kills() > kills_before
    if exit_code == 0:
        ending = "finished"
    elif out_of_memory:
        ending = "killed by Linux for running out of memory (exit code 137)"
    else:
        ending = f"failed (exit code {exit_code})"

    print("--- measurement")
    print(f"Result       {ending}")
    print(f"Time         {seconds:,.1f} s")
    print(f"Peak memory  {usage.ru_maxrss * KIB / MIB:,.0f} MiB")
    sys.exit(0 if exit_code == 0 or (out_of_memory and not must_finish) else 1)


if __name__ == "__main__":
    main()
