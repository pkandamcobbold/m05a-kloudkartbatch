"""Check the Spark container: its limits, its versions, and one Iceberg round trip.

Run through `python run.py setup`. Any failed check stops with an error.
"""

import platform
from pathlib import Path

from pyspark.sql import SparkSession

# Limits fixed by the lab brief. Timings taken under other limits do not count.
EXPECTED_CPUS = 4
EXPECTED_MEMORY_BYTES = 6 * 1024**3

CGROUP = Path("/sys/fs/cgroup")  # where Linux publishes a container's limits
NAMESPACE = "lake.environment_check"
TABLE = f"{NAMESPACE}.sample"
SAMPLE_ROWS = 3


def require(condition, message):
    """Stop the check with a message. Unlike assert, this also runs under python -O."""
    if not condition:
        raise SystemExit(f"Environment check failed: {message}")


def check_limits():
    quota, period = (CGROUP / "cpu.max").read_text().split()
    memory = (CGROUP / "memory.max").read_text().strip()
    swap = (CGROUP / "memory.swap.max").read_text().strip()
    expected_quota = str(EXPECTED_CPUS * int(period))
    require(quota == expected_quota, f"CPU quota is {quota}, expected {expected_quota}")
    require(memory == str(EXPECTED_MEMORY_BYTES),
            f"memory limit is {memory} bytes, expected {EXPECTED_MEMORY_BYTES}")
    require(swap == "0", f"swap limit is {swap} bytes, expected 0")
    print(f"Limits   {EXPECTED_CPUS} CPUs, {EXPECTED_MEMORY_BYTES // 1024**3} GiB memory, no swap")


def print_versions(spark):
    java = spark.sparkContext._jvm.System.getProperty("java.version")
    iceberg = spark.sql("SELECT lake.system.iceberg_version()").first()[0]
    print(f"Python   {platform.python_version()}")
    print(f"Spark    {spark.version}")
    print(f"Java     {java}")
    print(f"Iceberg  {iceberg}")


def check_iceberg_round_trip(spark):
    """Write a tiny Iceberg table, read it back, and remove it."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    try:
        spark.range(SAMPLE_ROWS).writeTo(TABLE).using("iceberg").createOrReplace()
        rows = spark.table(TABLE).count()
        require(rows == SAMPLE_ROWS, f"wrote {SAMPLE_ROWS} rows, read {rows}")
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
        spark.sql(f"DROP NAMESPACE IF EXISTS {NAMESPACE}")
    print(f"Iceberg  wrote and read back {rows} rows, then removed the test table")


def main():
    check_limits()
    # Event logging is off so this check does not appear among the lab's job evidence.
    spark = (
        SparkSession.builder.appName("check_environment")
        .config("spark.eventLog.enabled", "false")
        .getOrCreate()
    )
    # Iceberg logs a long warning whenever it looks for a table that does not exist yet.
    spark.sparkContext.setLogLevel("ERROR")
    try:
        print_versions(spark)
        check_iceberg_round_trip(spark)
    finally:
        spark.stop()
    print("Environment check passed")


if __name__ == "__main__":
    main()
