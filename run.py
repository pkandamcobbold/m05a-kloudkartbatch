"""The one script that runs this project.

Usage: python run.py <command>

Commands:
  setup             start the containers and check that Spark and Iceberg work
  generate dev      create the practice data, about 2% of the real volume
  generate history  create the full two-year history
  rebuild DATASET   run the whole pipeline: raw exports to clean, published tables
  month YYYY-MM [DATASET]
                    process one month again, and leave the files of the others alone.
                    Without a dataset, this is the full history
  upgrade DATASET   bring tables of an older version of this code up to date, without a rebuild
  clean-up DATASET  remove at once what a killed run left behind
  maintain DATASET  join small files and remove old versions of the clean tables
  check DATASET     check the finished tables a second way
  test              test the cleaning rules on a few made-up rows
  rehearse          rehearse failures on the practice data: a killed run, two runs at
                    once, a changed column, a stopped upgrade
  runs DATASET      list the latest runs, and how each one ended
  versions DATASET  show from each table's own history what readers saw
  rollback RUN_ID DATASET
                    return all tables together to the version of an older run
  promotion-results show every promotion next to the same hours on ordinary days
  break-even        show below which cost of goods each promotion paid for itself
  corrections-effect
                    show the figures before and after Finance's corrections
  baseline DATASET  run the analyst's script under the laptop's limits (2 CPUs,
                    2 GB) and save the measurement in evidence/
  baseline-scales   do the same at 1%, 2%, 2.5% and 3% of the real volume, to find
                    the largest one the script survives
  spark-report DATASET
                    run the same report in Spark (4 CPUs, 6 GB), save the
                    measurement, and compare it with the analyst's numbers
  duckdb-report DATASET
                    the same again in DuckDB, under the laptop's limits, and
                    compare it with Spark's numbers too
  profile           run the profiling notebook from a fresh start and save its results
  layout-trial      compare monthly and daily files on three real months
  recent-days-trial compare layouts for questions about the last 90 days, by day and category
  tuning-trial      change one setting at a time in the slowest step, and measure
  uneven-work       show what one customer number shared by all guests does to a question
  repeat-runs       time the rebuild and two months: one cold run and five warm ones
  triple            make a dataset with three times the rows of the history
  duckdb-rebuild DATASET [--laptop]
                    build the same tables on a single-machine engine, and compare
  fix-impact        undo one fix at a time, and measure what it does to the promotions
  comparison-trial  find out which ordinary days a promotion should be compared with
  correction-trial  try how corrections are applied, published and kept, on three rows
  clean-clone       prove that a fresh copy of the last commit works from nothing

Every command adds one line to logs/run.log: when it started (GMT), how long it
took and how it ended.
"""

import argparse
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from check_clean_clone import check_clean_clone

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
PIPELINE_DATASETS = ["dev", "history", "triple"]  # the ones with clean tables
PIPELINE_COMMANDS = ("rebuild", "month", "upgrade", "clean-up", "maintain", "check", "runs",
                     "versions", "rollback", "test", "rehearse", "promotion-results",
                     "break-even", "corrections-effect", "repeat-runs", "fix-impact",
                     "tuning-trial", "uneven-work", "recent-days-trial")
# How Java frees memory. This way stops the work for a moment but costs less in total, which suits
# jobs that run for minutes. Measured in docs/runtime_report.md.
JAVA_SETTINGS = "JDK_JAVA_OPTIONS=-XX:+UseParallelGC"
# Smallest first. The script survives 2.5% and is killed at 3%, so 3% is the top.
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


def spark_submit(evidence_name, script, *arguments):
    """Run a script of src/ in Spark, with src/ as the place to import from.

    The output is saved in evidence/, except when it is about the practice data.
    """
    command = ["exec", "-T", "--workdir", "/home/jovyan/work",
               "--env", "PYTHONPATH=/home/jovyan/work", "--env", "PYTHONDONTWRITEBYTECODE=1",
               "--env", JAVA_SETTINGS,
               "spark", "python", "experiments/measure_command.py", "--must-finish",
               "spark-submit", script, *arguments]
    if "dev" in arguments:
        compose(*command)
    else:
        compose_to_evidence(f"{evidence_name}.txt", *command)


def pipeline_command(arguments):
    """Run one of the commands that work on the clean tables."""
    name, dataset = arguments.command, getattr(arguments, "dataset", None)
    if name == "rebuild":
        spark_submit(f"rebuild_{dataset}", "pipeline/main.py", "--dataset", dataset)
    elif name == "month":
        spark_submit(f"month_{arguments.month}_{dataset}", "pipeline/main.py", "--dataset", dataset,
                     "--month", arguments.month)
    elif name == "upgrade":
        spark_submit(f"upgrade_{dataset}", "pipeline/upgrade.py", "--dataset", dataset)
    elif name == "clean-up":
        spark_submit(f"clean_up_{dataset}", "pipeline/maintain.py", "--dataset", dataset,
                     "--after-failure")
    elif name == "maintain":
        spark_submit(f"maintain_{dataset}", "pipeline/maintain.py", "--dataset", dataset)
    elif name == "check":
        spark_submit(f"check_{dataset}", "checks/verify_tables.py", "--dataset", dataset)
    elif name == "runs":
        spark_submit(f"runs_{dataset}", "pipeline/recover.py", "--dataset", dataset)
    elif name == "versions":
        spark_submit(f"versions_{dataset}", "pipeline/recover.py", "--dataset", dataset,
                     "--versions")
    elif name == "rollback":
        spark_submit(f"rollback_{dataset}", "pipeline/recover.py", "--dataset", dataset,
                     "--roll-back-to", arguments.run_id)
    elif name == "test":
        spark_submit("test", "checks/test_pipeline.py")
    elif name == "rehearse":
        spark_submit("rehearse", "--driver-memory", "1g", "checks/rehearse_failures.py")
    elif name == "fix-impact":
        spark_submit("fix_impact", "experiments/fix_impact.py")
    elif name == "promotion-results":
        spark_submit("promotion_results", "reporting/promotion_results.py")
    elif name == "break-even":
        spark_submit("break_even", "reporting/break_even.py")
    elif name == "corrections-effect":
        spark_submit("corrections_effect", "reporting/corrections_effect.py")
    elif name == "tuning-trial":
        spark_submit("tuning_trial", "experiments/tuning_trial.py")
    elif name == "recent-days-trial":
        spark_submit("recent_days_trial", "experiments/recent_days_trial.py")
    elif name == "uneven-work":
        spark_submit("uneven_work", "experiments/uneven_work.py")
    elif name == "repeat-runs":
        repeat_runs()


def baseline(dataset):
    report_csv = new_report("pandas", dataset)
    compose_to_evidence(
        f"pandas_{dataset}.txt",
        "run", "--rm", "-T", "--entrypoint", "python", "pandas",
        "experiments/measure_command.py",
        "python", "/home/jovyan/baseline/analyst_promo_report.py",
        "--data", f"/home/jovyan/data/{dataset}",
        "--out", report_csv,
    )


def baseline_scales():
    for dataset in BASELINE_SCALES:
        generate(dataset)
        baseline(dataset)


def spark_report(dataset):
    report_csv = new_report("spark", dataset)
    compose_to_evidence(
        f"spark_{dataset}.txt",
        "exec", "-T", "--workdir", "/home/jovyan/work",
        "--env", "PYTHONPATH=/home/jovyan/work", "spark",
        "python", "experiments/measure_command.py",
        "spark-submit", "experiments/spark_promo_report.py",
        "--data", f"/home/jovyan/data/{dataset}", "--out", report_csv,
    )
    compare_reports("spark", "pandas", dataset)


def duckdb_report(dataset):
    report_csv = new_report("duckdb", dataset)
    # The install runs before measure_command.py starts, so it is not measured.
    command = (
        "pip install --quiet --no-cache-dir -r requirements.txt && "
        "python experiments/measure_command.py python experiments/duckdb_promo_report.py "
        f"--data /home/jovyan/data/{dataset} --out {report_csv}"
    )
    compose_to_evidence(f"duckdb_{dataset}.txt",
                        "run", "--rm", "-T", "--entrypoint", "sh", "pandas", "-c", command)
    compare_reports("duckdb", "pandas", dataset)
    compare_reports("duckdb", "spark", dataset)


def repeat_runs():
    # Not measured as a whole: the script measures each of its runs.
    compose_to_evidence("repeat_runs.txt",
                        "exec", "-T", "--workdir", "/home/jovyan/work",
                        "--env", "PYTHONPATH=/home/jovyan/work",
                        "--env", "PYTHONDONTWRITEBYTECODE=1", "--env", JAVA_SETTINGS,
                        "spark", "python", "experiments/repeat_runs.py")


def triple():
    compose_to_evidence("triple_volume.txt",
                        "exec", "-T", "--workdir", "/home/jovyan/work",
                        "--env", "PYTHONPATH=/home/jovyan/work",
                        "--env", "PYTHONDONTWRITEBYTECODE=1", "spark",
                        "python", "experiments/measure_command.py", "--must-finish",
                        "python", "experiments/triple_volume.py")


def duckdb_rebuild(dataset, laptop):
    """Build the same tables with DuckDB, on the same 4 CPUs or with a laptop's limits."""
    limits = "--threads 2 --memory 1500MB" if laptop else "--threads 4 --memory 5GB"
    out = f"/home/jovyan/lake/duckdb/{dataset}"
    name = f"duckdb_rebuild_{dataset}" + ("_laptop" if laptop else "")
    # DuckDB goes into a folder of its own, so the image's packages stay as they are.
    command = (
        "pip install --quiet --no-cache-dir --target /tmp/duckdb -r requirements.txt && "
        # start.sh tells Python where pyspark is, because the rules in src/pipeline import it.
        "PYTHONPATH=/tmp/duckdb:/home/jovyan/work start.sh "
        "python experiments/measure_command.py "
        f"python experiments/duckdb_rebuild.py --data /home/jovyan/data/{dataset} "
        f"--out {out} {limits}")
    compose_to_evidence(f"{name}.txt", "exec", "-T", "--workdir", "/home/jovyan/work", "spark",
                        "sh", "-c", command)
    spark_submit(f"{name}_compared", "experiments/compare_rebuilds.py",
                 "--dataset", dataset, "--other", out)


def profile():
    # Check 5 reads this report, about halfway through a long run, so look for it first.
    if not (CODE_FOLDER / "spark_report_history.csv").exists():
        sys.exit("The notebook needs a report first: python run.py spark-report history")
    # --inplace writes the results into the notebook, and only if every cell succeeds.
    # start.sh is the image's own start script. It tells Python where pyspark is.
    compose("exec", "-T", "--workdir", "/home/jovyan/work", "spark",
            "start.sh", "jupyter", "nbconvert", "--to", "notebook", "--execute", "--inplace",
            "--ExecutePreprocessor.record_timing=False", "profiling/profile_sources.ipynb")


def layout_trial():
    compose_to_evidence("layout_trial.txt",
                        "exec", "-T", "--workdir", "/home/jovyan/work", "spark",
                        "python", "experiments/measure_command.py",
                        "spark-submit", "experiments/layout_trial.py")


def comparison_trial():
    compose_to_evidence("comparison_trial.txt",
                        "exec", "-T", "--workdir", "/home/jovyan/work", "spark",
                        "python", "experiments/measure_command.py",
                        "spark-submit", "experiments/comparison_trial.py")


def correction_trial():
    compose_to_evidence("correction_trial.txt",
                        "exec", "-T", "--workdir", "/home/jovyan/work", "spark",
                        "python", "experiments/measure_command.py",
                        "spark-submit", "experiments/correction_trial.py")


def clean_clone():
    summary = "\n".join(check_clean_clone()) + "\n"
    print(summary)
    (EVIDENCE_FOLDER / "clean_clone.txt").write_text(summary, encoding="utf-8", newline="\n")


def new_report(engine, dataset):
    """Return the report's file name, after removing an earlier report and its comparisons.

    They go first, because a comparison that stays would describe a report that no longer exists.
    """
    report_csv = f"{engine}_report_{dataset}.csv"
    (CODE_FOLDER / report_csv).unlink(missing_ok=True)
    for comparison in EVIDENCE_FOLDER.glob(f"{engine}_vs_*_{dataset}.txt"):
        comparison.unlink()
    return report_csv


def compare_reports(engine, reference, dataset):
    """Compare an engine's new report with the one a reference engine wrote earlier."""
    report_csv = f"{engine}_report_{dataset}.csv"
    reference_csv = f"{reference}_report_{dataset}.csv"
    if not (CODE_FOLDER / report_csv).exists():
        sys.exit(f"{engine} wrote no report for {dataset}: see evidence/{engine}_{dataset}.txt")
    if not (CODE_FOLDER / reference_csv).exists():
        print(f"No comparison: {reference} has no finished report for {dataset}")
        return
    compose_to_evidence(f"{engine}_vs_{reference}_{dataset}.txt",
                        "exec", "-T", "--workdir", "/home/jovyan/work", "spark",
                        "python", "checks/compare_reports.py", reference_csv, report_csv)


def log_command(started_at, seconds, outcome):
    COMMAND_LOG.parent.mkdir(exist_ok=True)
    command = " ".join(sys.argv[1:])
    with COMMAND_LOG.open("a", encoding="utf-8") as log:
        log.write(f"{started_at:%Y-%m-%d %H:%M:%S} GMT | {command} | "
                  f"{seconds:,.0f} s | {outcome}\n")


def main():
    parser = argparse.ArgumentParser(description="Run the Kloud Kart history project.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("setup", help="start the containers and check them")
    generate_parser = commands.add_parser("generate", help="create one raw dataset")
    generate_parser.add_argument("dataset", choices=DATASET_SCALES)
    rebuild_parser = commands.add_parser("rebuild", help="run the whole pipeline")
    rebuild_parser.add_argument("dataset", choices=PIPELINE_DATASETS)
    month_parser = commands.add_parser("month", help="process one month again")
    month_parser.add_argument("month", metavar="YYYY-MM")
    month_parser.add_argument("dataset", nargs="?", choices=PIPELINE_DATASETS, default="history")
    upgrade_parser = commands.add_parser("upgrade", help="update tables of an older version")
    upgrade_parser.add_argument("dataset", choices=PIPELINE_DATASETS)
    clean_up_parser = commands.add_parser("clean-up", help="remove what a killed run left")
    clean_up_parser.add_argument("dataset", choices=PIPELINE_DATASETS)
    maintain_parser = commands.add_parser("maintain", help="tidy the clean tables")
    maintain_parser.add_argument("dataset", choices=PIPELINE_DATASETS)
    check_parser = commands.add_parser("check", help="check the finished tables a second way")
    check_parser.add_argument("dataset", choices=PIPELINE_DATASETS)
    commands.add_parser("test", help="test the cleaning rules")
    commands.add_parser("rehearse", help="rehearse failures on the practice data")
    runs_parser = commands.add_parser("runs", help="list the latest runs of the pipeline")
    runs_parser.add_argument("dataset", choices=PIPELINE_DATASETS)
    versions_parser = commands.add_parser("versions", help="show each table's own history")
    versions_parser.add_argument("dataset", choices=PIPELINE_DATASETS)
    rollback_parser = commands.add_parser("rollback", help="return all tables to an older run")
    rollback_parser.add_argument("run_id")
    rollback_parser.add_argument("dataset", choices=PIPELINE_DATASETS)
    commands.add_parser("triple", help="make a dataset with three times the rows")
    rebuild_duckdb_parser = commands.add_parser(
        "duckdb-rebuild", help="build the same tables on a single-machine engine")
    rebuild_duckdb_parser.add_argument("dataset", choices=PIPELINE_DATASETS)
    rebuild_duckdb_parser.add_argument("--laptop", action="store_true",
                                       help="2 threads and 1.5 GB instead of 4 and 5 GB")
    baseline_parser = commands.add_parser("baseline", help="measure the analyst's script")
    baseline_parser.add_argument("dataset", choices=DATASET_SCALES)
    commands.add_parser("baseline-scales", help="find the largest volume the script survives")
    spark_parser = commands.add_parser("spark-report", help="measure the same report in Spark")
    spark_parser.add_argument("dataset", choices=DATASET_SCALES)
    duckdb_parser = commands.add_parser("duckdb-report", help="measure the report in DuckDB")
    duckdb_parser.add_argument("dataset", choices=DATASET_SCALES)
    commands.add_parser("profile", help="rerun the profiling notebook")
    commands.add_parser("layout-trial", help="compare monthly and daily files")
    commands.add_parser("recent-days-trial", help="compare layouts for the last 90 days")
    commands.add_parser("promotion-results", help="show promotions and ordinary days")
    commands.add_parser("break-even", help="show below which cost each promotion paid")
    commands.add_parser("corrections-effect", help="show figures before and after Finance's list")
    commands.add_parser("tuning-trial", help="change one setting at a time, and measure")
    commands.add_parser("uneven-work", help="measure a question per customer with guests")
    commands.add_parser("repeat-runs", help="time the rebuild and two months several times")
    commands.add_parser("fix-impact", help="measure what each fix does to the results")
    commands.add_parser("comparison-trial", help="test how to choose comparable ordinary days")
    commands.add_parser("correction-trial", help="try how corrections are applied and kept")
    commands.add_parser("clean-clone", help="prove that a fresh copy works from nothing")
    arguments = parser.parse_args()

    started_at = datetime.now(timezone.utc)
    start = time.monotonic()
    outcome = "stopped before finishing"  # stays this way after Ctrl+C or a crash
    try:
        if arguments.command == "setup":
            setup()
        elif arguments.command == "generate":
            generate(arguments.dataset)
        elif arguments.command in PIPELINE_COMMANDS:
            pipeline_command(arguments)
        elif arguments.command == "baseline":
            baseline(arguments.dataset)
        elif arguments.command == "baseline-scales":
            baseline_scales()
        elif arguments.command == "spark-report":
            spark_report(arguments.dataset)
        elif arguments.command == "duckdb-report":
            duckdb_report(arguments.dataset)
        elif arguments.command == "triple":
            triple()
        elif arguments.command == "duckdb-rebuild":
            duckdb_rebuild(arguments.dataset, arguments.laptop)
        elif arguments.command == "profile":
            profile()
        elif arguments.command == "layout-trial":
            layout_trial()
        elif arguments.command == "comparison-trial":
            comparison_trial()
        elif arguments.command == "correction-trial":
            correction_trial()
        elif arguments.command == "clean-clone":
            clean_clone()
        outcome = "ok"
    except SystemExit as failure:
        # The code is a number from docker, or a message from this script.
        reason = f"exit code {failure.code}" if isinstance(failure.code, int) else failure.code
        outcome = f"failed ({reason})"
        raise
    finally:
        log_command(started_at, time.monotonic() - start, outcome)


if __name__ == "__main__":
    main()
