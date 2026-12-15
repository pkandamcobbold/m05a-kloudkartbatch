"""The one script that runs this project.

Usage: python run.py <command>

Commands:
  setup             start the containers and check that Spark and Iceberg work
  generate dev      create the practice data, about 2% of the real volume
  generate history  create the full two-year history
  baseline DATASET  run the analyst's script under the laptop's limits (2 CPUs,
                    2 GB) and save the measurement in evidence/
  baseline-scales   do the same at 1%, 2%, 2.5% and 3% of the real volume, to find
                    the largest one the script survives
  spark-report DATASET
                    run the same report in Spark (4 CPUs, 6 GB), save the
                    measurement, and compare it with the analyst's numbers

Every command adds one line to logs/run.log: when it started (GMT), how long it
took and how it ended.
"""

import argparse
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PROJECT_FOLDER = Path(__file__).resolve().parent
COMPOSE_FILE = PROJECT_FOLDER / "environment" / "docker-compose.yml"
COMMAND_LOG = PROJECT_FOLDER / "logs" / "run.log"
EVIDENCE_FOLDER = PROJECT_FOLDER / "evidence"
CODE_FOLDER = PROJECT_FOLDER / "src"  # the containers see it as /home/jovyan/work

# Dataset name (its folder under /home/jovyan/data) and the generator's volume scale.
DATASET_SCALES = {
    "dev": "0.02",
    "history": "1.0",
    "scale_1pct": "0.01",
    "scale_2_5pct": "0.025",
    "scale_3pct": "0.03",
}
# Smallest first. Trial runs at 3%, 4% and 6% were all killed, so 3% is the top.
BASELINE_SCALES = ["scale_1pct", "dev", "scale_2_5pct", "scale_3pct"]

# Runs inside the spark container with two arguments: dataset name and scale.
# The data gets its final name only when complete, so an interrupted run never
# looks finished. Running again removes the unfinished part and starts over.
GENERATE_SCRIPT = """
set -eu
final="data/$1"
partial="data/$1.partial"
if [ -e "$final" ]; then
    echo "$final already exists, nothing to do"
    exit 0
fi
if [ -e "$partial" ]; then
    chmod -R u+w "$partial"  # it may already be write-protected
    rm -rf "$partial"
fi
python -u tools/generate_history.py \\
    --cohort "${COHORT:?set COHORT in environment/.env}" --out "$partial" --scale "$2"
chmod -R a-w "$partial"  # raw exports are evidence: nothing may change them
mv "$partial" "$final"
echo "$final is ready: $(find "$final" -type f | wc -l) files, $(du -sh "$final" | cut -f1)"
"""


def compose(*arguments):
    """Run one docker compose command and stop this script if it fails."""
    result = subprocess.run(["docker", "compose", "-f", str(COMPOSE_FILE), *arguments])
    if result.returncode != 0:
        sys.exit(result.returncode)


def compose_to_evidence(file_name, *arguments):
    """Run one docker compose command, show its output and save it in evidence/."""
    process = subprocess.Popen(["docker", "compose", "-f", str(COMPOSE_FILE), *arguments],
                               stdout=subprocess.PIPE, encoding="utf-8")
    lines = []
    for line in process.stdout:
        print(line, end="", flush=True)
        lines.append(line)
    if process.wait() != 0:
        sys.exit(process.returncode)  # keep the previous evidence file, if any
    EVIDENCE_FOLDER.mkdir(exist_ok=True)
    (EVIDENCE_FOLDER / file_name).write_text("".join(lines), encoding="utf-8", newline="\n")


def setup():
    # Only the spark service is named: compose first runs iceberg-jar, which
    # spark depends on. Running this again is safe and changes nothing.
    compose("up", "--detach", "spark")
    # spark-submit, not python: only Spark's own launcher knows where pyspark is.
    compose("exec", "-T", "spark", "spark-submit", "work/checks/check_environment.py")


def generate(dataset):
    compose("exec", "-T", "spark", "sh", "-c", GENERATE_SCRIPT,
            "generate", dataset, DATASET_SCALES[dataset])


def baseline(dataset):
    compose_to_evidence(
        f"pandas_{dataset}.txt",
        "run", "--rm", "-T", "--entrypoint", "python", "pandas",
        "experiments/measure_command.py",
        "python", "/home/jovyan/baseline/analyst_promo_report.py",
        "--data", f"/home/jovyan/data/{dataset}",
        "--out", f"baseline_report_{dataset}.csv",
    )


def baseline_scales():
    for dataset in BASELINE_SCALES:
        generate(dataset)
        baseline(dataset)


def spark_report(dataset):
    in_spark = ["exec", "-T", "--workdir", "/home/jovyan/work", "spark"]
    analyst_csv = f"baseline_report_{dataset}.csv"
    spark_csv = f"spark_report_{dataset}.csv"
    compose_to_evidence(
        f"spark_{dataset}.txt", *in_spark, "python", "experiments/measure_command.py",
        "spark-submit", "experiments/spark_promo_report.py",
        "--data", f"/home/jovyan/data/{dataset}", "--out", spark_csv,
    )
    if (CODE_FOLDER / analyst_csv).exists():
        compose_to_evidence(f"spark_vs_pandas_{dataset}.txt", *in_spark,
                            "python", "checks/compare_reports.py", analyst_csv, spark_csv)
    else:
        print(f"No comparison: the analyst's script has no finished report for {dataset}")


def log_command(started_at, seconds, outcome):
    COMMAND_LOG.parent.mkdir(exist_ok=True)
    command = " ".join(sys.argv[1:])
    with COMMAND_LOG.open("a", encoding="utf-8") as log:
        log.write(f"{started_at:%Y-%m-%d %H:%M:%S} GMT | {command} | {seconds:,.0f} s | {outcome}\n")


def main():
    parser = argparse.ArgumentParser(description="Run the Kloud Kart history project.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("setup", help="start the containers and check them")
    generate_parser = commands.add_parser("generate", help="create one raw dataset")
    generate_parser.add_argument("dataset", choices=DATASET_SCALES)
    baseline_parser = commands.add_parser("baseline", help="measure the analyst's script")
    baseline_parser.add_argument("dataset", choices=DATASET_SCALES)
    commands.add_parser("baseline-scales", help="find the largest volume the script survives")
    spark_parser = commands.add_parser("spark-report", help="measure the same report in Spark")
    spark_parser.add_argument("dataset", choices=DATASET_SCALES)
    arguments = parser.parse_args()

    started_at = datetime.now(timezone.utc)
    start = time.monotonic()
    outcome = "stopped before finishing"  # stays this way after Ctrl+C or a crash
    try:
        if arguments.command == "setup":
            setup()
        elif arguments.command == "generate":
            generate(arguments.dataset)
        elif arguments.command == "baseline":
            baseline(arguments.dataset)
        elif arguments.command == "baseline-scales":
            baseline_scales()
        elif arguments.command == "spark-report":
            spark_report(arguments.dataset)
        outcome = "ok"
    except SystemExit as failure:
        outcome = f"failed (exit code {failure.code})"
        raise
    finally:
        log_command(started_at, time.monotonic() - start, outcome)


if __name__ == "__main__":
    main()
