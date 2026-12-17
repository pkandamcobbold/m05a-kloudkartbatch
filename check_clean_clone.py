"""Check that a fresh copy of this repository works from nothing, as its README says.

Run through `python run.py clean-clone`. It copies the last commit into a temporary folder and
gives it Docker containers, volumes, ports and a token of its own. So it neither uses nor
changes your tables. Everything it made is removed at the end, also when a step fails.
"""

import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

PROJECT_FOLDER = Path(__file__).resolve().parent
# `setup` and `generate dev` come back at the end, because repeating them must be safe.
STEPS = ("setup", "generate dev", "rebuild dev", "check dev", "test", "month 2026-03 dev",
         "check dev", "maintain dev", "setup", "generate dev")
TESTED = ("run.py", "check_clean_clone.py", "environment", "src")
PORTS = ("JUPYTER_PORT", "SPARK_UI_PORT", "SPARK_UI_PORT_2", "HISTORY_PORT")


def free_ports(count):
    """Ask the system for ports that nothing uses."""
    sockets = [socket.create_server(("127.0.0.1", 0)) for _ in range(count)]
    ports = [opened.getsockname()[1] for opened in sockets]
    for opened in sockets:
        opened.close()
    return ports


def require_committed_code():
    """Only committed files reach the clone, so a change that is not committed is not tested."""
    changed = subprocess.run(["git", "status", "--porcelain", "--", *TESTED], cwd=PROJECT_FOLDER,
                             stdout=subprocess.PIPE, encoding="utf-8", check=True).stdout
    if changed:
        sys.exit(f"Commit these changes first, or they are not tested:\n{changed}")


def write_settings(clone):
    """Fill in a copy of the template, and return the environment for the clone's commands.

    Docker Compose prefers a variable of the terminal over `.env`. The returned environment has
    none of these names, so that a COMPOSE_PROJECT_NAME set there cannot lead to your own tables.
    """
    values = dict(zip(PORTS, free_ports(len(PORTS))))
    values["COMPOSE_PROJECT_NAME"] = f"kkclone{secrets.token_hex(4)}"
    values["JUPYTER_TOKEN"] = secrets.token_urlsafe(32)
    template = (clone / "environment" / ".env.example").read_text(encoding="utf-8")
    lines = [f"{name}={values[name]}" if (name := line.partition("=")[0]) in values else line
             for line in template.splitlines()]
    (clone / "environment" / ".env").write_text("\n".join(lines) + "\n", encoding="utf-8")
    names = {line.partition("=")[0] for line in lines}
    return {name: value for name, value in os.environ.items()
            if name not in names and not name.startswith("COMPOSE_")}


@contextmanager
def fresh_clone():
    with tempfile.TemporaryDirectory(prefix="kloudkart-clone-") as folder:
        clone = Path(folder, "clone")
        subprocess.run(["git", "clone", "--quiet", str(PROJECT_FOLDER), str(clone)], check=True)
        environment = write_settings(clone)
        try:
            yield clone, environment
        finally:
            removed = subprocess.run(
                ["docker", "compose", "-f", "environment/docker-compose.yml", "down", "--volumes"],
                cwd=clone, env=environment)
            if removed.returncode:
                print("The containers and volumes of the clean clone could not be removed. "
                      "Their names start with kkclone.", file=sys.stderr)
        if removed.returncode:  # not inside `finally`, where it would hide why a step failed
            sys.exit(removed.returncode)


def check_clean_clone():
    """Run every step in a fresh clone. Return the lines of a summary, or stop at a failure."""
    require_committed_code()
    # The id of the folder src, because the id of the commit changes when this report is saved.
    code = subprocess.run(["git", "rev-parse", "--short", "HEAD:src"], cwd=PROJECT_FOLDER,
                          stdout=subprocess.PIPE, encoding="utf-8", check=True).stdout.strip()
    summary = [f"Clean clone on the practice data, {datetime.now(timezone.utc):%Y-%m-%d %H:%M} GMT",
               f"Code: {code}, the id that `git rev-parse --short HEAD:src` gives", "",
               f"{'run.py':<20}{'s':>6}"]
    with fresh_clone() as (clone, environment):
        for step in STEPS:
            start = time.monotonic()
            result = subprocess.run([sys.executable, "run.py", *step.split()], cwd=clone,
                                    env=environment)
            if result.returncode:
                sys.exit(f"The clean clone failed at: run.py {step}")
            summary.append(f"{step:<20}{time.monotonic() - start:>6.0f}  ok")
    return [*summary, "", "The clean clone works. Its containers, volumes and folder are removed."]
