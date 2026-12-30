"""SparkSession builder shared across local and Azure execution."""

import os
from pathlib import Path
import sys

from src.common.paths import ensure_local_dir, is_remote_uri, spark_event_logs_dir


def _require_java_home() -> str:
    """Verify JAVA_HOME is set and points to a valid JDK directory."""
    java_home = os.environ.get("JAVA_HOME", "").strip()
    if not java_home:
        raise RuntimeError(
            "JAVA_HOME is not set. Export OpenJDK 17 before starting Spark, e.g.:\n"
            "  macOS (Homebrew): export JAVA_HOME=/opt/homebrew/opt/openjdk@17\n"
            "  Linux: export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64"
        )

    java_bin = Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")
    if not java_bin.is_file():
        raise RuntimeError(
            f"JAVA_HOME='{java_home}' does not contain bin/java. "
            "Set JAVA_HOME to a valid OpenJDK 17 installation."
        )
    return java_home


def build_spark_session(
    app_name: str,
    config: dict,
    *,
    partitions: int | None = None,
    event_log_dir: str | Path | None = None,
    overrides: dict[str, str] | None = None,
):
    """Create a SparkSession configured from YAML config and optional overrides."""
    _require_java_home()

    # Ensure executors use the active virtual environment Python (respecting explicit env vars).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    from pyspark.sql import SparkSession

    spark_cfg = config.get("spark") or {}
    builder = SparkSession.builder.appName(app_name)
    builder = builder.master(str(spark_cfg.get("master", "local[*]")))

    driver_memory = spark_cfg.get("driver_memory")
    if driver_memory:
        builder = builder.config("spark.driver.memory", str(driver_memory))

    executor_memory = spark_cfg.get("executor_memory")
    if executor_memory:
        builder = builder.config("spark.executor.memory", str(executor_memory))

    executor_cores = spark_cfg.get("executor_cores")
    if executor_cores is not None:
        builder = builder.config("spark.executor.cores", str(executor_cores))

    effective_partitions = (
        partitions if partitions is not None else spark_cfg.get("default_partitions")
    )
    if effective_partitions is not None:
        part_str = str(effective_partitions)
        builder = builder.config("spark.sql.shuffle.partitions", part_str)
        builder = builder.config("spark.default.parallelism", part_str)

    if spark_cfg.get("event_log_enabled", True):
        raw_log_dir = (
            event_log_dir
            or config.get("spark_event_log_dir")
            or spark_event_logs_dir(config["storage_root"])
        )
        if is_remote_uri(raw_log_dir):
            log_dir_uri = str(raw_log_dir)
        else:
            local_log_dir = ensure_local_dir(raw_log_dir)
            log_dir_uri = local_log_dir.resolve().as_uri()
        builder = builder.config("spark.eventLog.enabled", "true")
        builder = builder.config("spark.eventLog.dir", log_dir_uri)

    for key, value in (config.get("spark_extra_conf") or {}).items():
        builder = builder.config(str(key), str(value))

    for key, value in (overrides or {}).items():
        builder = builder.config(str(key), str(value))

    return builder.getOrCreate()
