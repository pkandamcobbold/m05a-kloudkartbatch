"""Show what one customer number shared by all guests does to a question per customer.

Run through `python run.py uneven-work`. The question is one that Module 5B may ask: how long
after their previous action did each customer act again? All actions of one customer must be
sorted in one task. The pipeline itself has no step per customer, so this is not a measurement
of the pipeline. Both sides take turns, so a laptop that becomes slower slows both alike.
"""

import argparse
import statistics
from datetime import datetime

from pyspark.sql import SparkSession

from experiments.layout_trial import seconds_to_run
from experiments.stage_metrics import read_json
from pipeline.config import NAMESPACES

CPUS = 4
REPEATS = 5  # timed runs per side, after one untimed run of each to warm up
MIB = 1024**2
# Each side of the comparison: its label, and the SQL that gives each action its customer.
CUSTOMER_KEY_EXPRESSIONS = {"guests counted as customer 0": "coalesce(customer_id, 0)",
                            "guests left out": "customer_id"}
API_TIME = "%Y-%m-%dT%H:%M:%S.%f%Z"


def question(events, customer):
    return f"""
        SELECT event_ts - lag(event_ts) OVER (PARTITION BY customer ORDER BY event_ts) AS gap
        FROM (SELECT event_ts, {customer} AS customer FROM {events})
        WHERE customer IS NOT NULL"""


def sorting_stage(spark, description):
    """Return the figures of the stage that sorts each customer's actions."""
    context = spark.sparkContext
    base = f"{context.uiWebUrl}/api/v1/applications/{context.applicationId}"
    jobs = [job for job in read_json(f"{base}/jobs") if job.get("description") == description]
    ids = {stage for job in jobs for stage in job["stageIds"]}
    stage = max((stage for stage in read_json(f"{base}/stages?status=complete")
                 if stage["stageId"] in ids), key=lambda stage: stage["shuffleReadBytes"])
    median, longest = (milliseconds / 1000 for milliseconds in read_json(
        f"{base}/stages/{stage['stageId']}/{stage['attemptId']}/taskSummary?quantiles=0.5,1.0"
    )["duration"])
    started, ended = (datetime.strptime(stage[name], API_TIME)
                      for name in ("firstTaskLaunchedTime", "completionTime"))
    # An estimate, not a hard lower bound: it assumes perfectly even work and no overhead
    # between tasks, so "wasted" also holds the time Spark needs to start and end tasks.
    at_best = stage["executorRunTime"] / 1000 / CPUS
    wasted = (ended - started).total_seconds() - at_best
    return median, longest, stage["diskBytesSpilled"] / MIB, wasted


def ask(spark, events, name, number):
    description = f"{name}, run {number}"
    spark.sparkContext.setJobDescription(description)
    answer = spark.sql(question(events, CUSTOMER_KEY_EXPRESSIONS[name]))
    seconds = seconds_to_run(answer.write.format("noop").mode("overwrite").save)
    return (seconds, *sorting_stage(spark, description))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", choices=NAMESPACES, default="history")
    dataset = parser.parse_args().dataset
    events = f"{NAMESPACES[dataset]}.events"
    scope = "the whole history" if dataset == "history" else f"the dataset {dataset}"
    spark = (SparkSession.builder.appName("uneven_work")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    for name in CUSTOMER_KEY_EXPRESSIONS:
        ask(spark, events, name, "warm-up")
    print(f"Time since the previous action of the same customer, over {scope}.")
    print("Seconds, except the spill in MiB. 'wasted' is the sorting stage's time minus the sum")
    print(f"of its task times divided by {CPUS} CPUs.\n")
    print(f"{'':<32}{'run':>7}{'seconds':>9}{'middle task':>13}{'longest':>9}{'spill':>7}"
          f"{'wasted':>8}", flush=True)
    results = {name: [] for name in CUSTOMER_KEY_EXPRESSIONS}
    for number in range(1, REPEATS + 1):
        for name in CUSTOMER_KEY_EXPRESSIONS:
            result = ask(spark, events, name, number)
            results[name].append(result)
            show(name, number, result)
    print()
    for name, runs in results.items():
        show(name, "median", [statistics.median(values) for values in zip(*runs)])
    for name, runs in results.items():
        times = [run[0] for run in runs]
        print(f"{name}: {min(times):.1f} to {max(times):.1f} s over {REPEATS} runs")


def show(name, label, result):
    seconds, median, longest, spill, wasted = result
    print(f"{name:<32}{label:>7}{seconds:>9.1f}{median:>13.2f}{longest:>9.2f}{spill:>7,.0f}"
          f"{wasted:>8.1f}", flush=True)


if __name__ == "__main__":
    main()
