"""Print the Spark UI's figures for each stage of the current session as a text table.

Do not use the "input" column as bytes scanned. On these raw files it matched the size
of the Parquet footers only, not the column data (see evidence/README.md).
"""

import json
import urllib.request

MIB = 1024**2
# One format for the header and every row, so the columns line up.
ROW_FORMAT = "{:>5} {:>6} {:>9} {:>14} {:>13} {:>13} {:>10} {:>12} {:>9}"


def print_stage_metrics(spark):
    context = spark.sparkContext
    base = f"{context.uiWebUrl}/api/v1/applications/{context.applicationId}/stages"
    print("--- stages, from the Spark UI (MiB; task times in seconds)")
    print(ROW_FORMAT.format("stage", "tasks", "input", "input rows", "shuffle read",
                            "shuffle write", "disk spill", "median task", "max task"))
    stages = read_json(f"{base}?status=complete")
    for stage in sorted(stages, key=lambda stage: stage["stageId"]):
        tasks = read_json(
            f"{base}/{stage['stageId']}/{stage['attemptId']}/taskSummary?quantiles=0.5,1.0")
        median, longest = (milliseconds / 1000 for milliseconds in tasks["duration"])
        print(ROW_FORMAT.format(
            stage["stageId"],
            stage["numCompleteTasks"],
            f"{stage['inputBytes'] / MIB:,.1f}",
            f"{stage['inputRecords']:,}",
            f"{stage['shuffleReadBytes'] / MIB:,.3f}",
            f"{stage['shuffleWriteBytes'] / MIB:,.3f}",
            f"{stage['diskBytesSpilled'] / MIB:,.1f}",
            f"{median:,.2f}",
            f"{longest:,.2f}",
        ))


def read_json(url):
    with urllib.request.urlopen(url) as response:
        return json.load(response)
