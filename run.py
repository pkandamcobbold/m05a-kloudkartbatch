"""The one script that runs this project.

Usage: python run.py <command>

Commands:
  setup   start the containers and check that Spark and Iceberg work
"""

import argparse
import subprocess
import sys
from pathlib import Path

COMPOSE_FILE = Path(__file__).resolve().parent / "environment" / "docker-compose.yml"


def compose(*arguments):
    """Run one docker compose command and stop this script if it fails."""
    result = subprocess.run(["docker", "compose", "-f", str(COMPOSE_FILE), *arguments])
    if result.returncode != 0:
        sys.exit(result.returncode)


def setup():
    # Only the spark service is named: compose first runs iceberg-jar, which
    # spark depends on. Running this again is safe and changes nothing.
    compose("up", "--detach", "spark")
    # spark-submit, not python: only Spark's own launcher knows where pyspark is.
    compose("exec", "-T", "spark", "spark-submit", "work/checks/check_environment.py")


COMMANDS = {"setup": setup}


def main():
    parser = argparse.ArgumentParser(description="Run the Kloud Kart history project.")
    parser.add_argument("command", choices=COMMANDS)
    COMMANDS[parser.parse_args().command]()


if __name__ == "__main__":
    main()
