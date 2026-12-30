"""Unit, subprocess isolation, Spark event log, and FastKmer E2E tests (Phase 5)."""

import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from benchmarks.metrics import (
    EMPTY_SPARK_METRICS,
    compute_throughputs,
    discover_new_event_log,
    find_event_log_path,
    parse_spark_event_log,
)
from benchmarks.runner import (
    _execute_in_subprocess,
    classify_failure,
    expand_experiments,
    load_experiments_config,
    make_experiment_id,
    run_benchmark_suite,
    upsert_parquet_rows,
)
from src.common import paths
from src.common.config import load_config
from src.common.schemas import get_schema, validate_parquet_schema
from src.common.spark import build_spark_session
from tests.fixtures.generate_fixtures import DATASET_ID, generate_all_fixtures


def _write_jsonl(path: Path, events: list[dict], *, trailing_raw: str = "") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event) + "\n")
        if trailing_raw:
            handle.write(trailing_raw)
    return path


def _make_runtime_cfg(storage_root: Path, *, master: str = "local[*]") -> dict:
    return {
        "storage_root": str(storage_root),
        "spark_event_log_dir": None,
        "spark_extra_conf": {
            "spark.driver.host": "127.0.0.1",
            "spark.ui.showConsoleProgress": "false",
        },
        "spark": {
            "master": master,
            "driver_memory": "1g",
            "executor_memory": "1g",
            "executor_cores": None,
            "default_partitions": 2,
            "event_log_enabled": True,
        },
        "duckdb": {"threads": None, "memory_limit": "1GB"},
    }


def _write_yaml(path: Path, data: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


# --- Offline metrics & event log parser tests ---

def test_parse_spark_event_log_complete_and_partial_inprogress(tmp_path):
    complete_events = [
        {"Event": "SparkListenerApplicationStart", "App ID": "local-app-1"},
        {
            "Event": "SparkListenerStageSubmitted",
            "Stage Info": {
                "Stage ID": 0,
                "Stage Name": "parquet_scan",
                "Number of Tasks": 2,
                "Submission Time": 1000,
            },
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 0,
            "Task Info": {"Launch Time": 1000, "Finish Time": 1100, "Failed": False},
            "Task End Reason": {"Reason": "Success"},
            "Task Metrics": {
                "Shuffle Write Metrics": {"Shuffle Bytes Written": 500},
                "Disk Bytes Spilled": 10,
                "Memory Bytes Spilled": 20,
            },
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 0,
            "Task Info": {"Launch Time": 1000, "Finish Time": 1200, "Failed": False},
            "Task End Reason": {"Reason": "Success"},
            "Task Metrics": {
                "Shuffle Write Metrics": {"Shuffle Bytes Written": 700},
                "Disk Bytes Spilled": 0,
                "Memory Bytes Spilled": 30,
            },
        },
        {
            "Event": "SparkListenerStageCompleted",
            "Stage Info": {
                "Stage ID": 0,
                "Stage Name": "parquet_scan",
                "Number of Tasks": 2,
                "Submission Time": 1000,
                "Completion Time": 1250,
            },
        },
        {
            "Event": "SparkListenerStageSubmitted",
            "Stage Info": {
                "Stage ID": 1,
                "Stage Name": "count_bins",
                "Number of Tasks": 2,
                "Submission Time": 1260,
            },
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 1,
            "Task Info": {"Launch Time": 1260, "Finish Time": 1560, "Failed": False},
            "Task End Reason": {"Reason": "Success"},
            "Task Metrics": {
                "Shuffle Read Metrics": {
                    "Remote Bytes Read": 400,
                    "Local Bytes Read": 800,
                },
                "Disk Bytes Spilled": 100,
                "Memory Bytes Spilled": 200,
            },
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 1,
            "Task Info": {"Launch Time": 1260, "Finish Time": 1660, "Failed": True},
            "Task End Reason": {"Reason": "FetchFailed"},
        },
        {
            "Event": "SparkListenerStageCompleted",
            "Stage Info": {
                "Stage ID": 1,
                "Stage Name": "count_bins",
                "Number of Tasks": 2,
                "Submission Time": 1260,
                "Completion Time": 1700,
            },
        },
    ]
    complete_log = _write_jsonl(tmp_path / "local-app-1", complete_events)
    summary, stages = parse_spark_event_log(complete_log, "exp_1", "local-app-1")

    assert summary["stage_count"] == 2
    assert summary["task_count"] == 4
    assert summary["failed_tasks"] == 1
    assert summary["shuffle_write_bytes"] == 1200
    assert summary["shuffle_remote_read_bytes"] == 400
    assert summary["shuffle_read_bytes"] == 1200
    assert summary["disk_spill_bytes"] == 110
    assert summary["memory_spill_bytes"] == 250
    # Durations: [100, 200, 300, 400]
    assert summary["task_duration_min_ms"] == 100
    assert summary["task_duration_median_ms"] == pytest.approx(250.0)
    assert summary["task_duration_p95_ms"] == pytest.approx(385.0)
    assert summary["task_duration_max_ms"] == 400

    assert [s["stage_id"] for s in stages] == [0, 1]
    assert stages[0]["duration_ms"] == 250
    assert stages[1]["duration_ms"] == 440
    assert stages[1]["shuffle_read_bytes"] == 1200
    assert stages[1]["disk_spill_bytes"] == 100

    stages_file = tmp_path / "stages.parquet"
    upsert_parquet_rows(stages_file, stages, "stages")
    validate_parquet_schema(stages_file, "stages")

    # Partial .inprogress log: missing StageCompleted + truncated trailing JSON line.
    partial_log = _write_jsonl(
        tmp_path / "local-app-2.inprogress",
        [
            {"Event": "SparkListenerApplicationStart", "App ID": "local-app-2"},
            {
                "Event": "SparkListenerStageSubmitted",
                "Stage Info": {
                    "Stage ID": 0,
                    "Stage Name": "crashed_stage",
                    "Number of Tasks": 3,
                    "Submission Time": 2000,
                },
            },
            {
                "Event": "SparkListenerTaskEnd",
                "Stage ID": 0,
                "Task Info": {"Launch Time": 2000, "Finish Time": 2150, "Failed": False},
                "Task End Reason": {"Reason": "Success"},
                "Task Metrics": {
                    "Shuffle Write Metrics": {"Shuffle Bytes Written": 321},
                },
            },
        ],
        trailing_raw='{"Event":"SparkListenerTaskEnd","broken',
    )
    p_summary, p_stages = parse_spark_event_log(partial_log, "exp_crash")
    assert p_summary["stage_count"] == 1
    assert p_summary["task_count"] == 1
    assert p_summary["shuffle_write_bytes"] == 321
    assert p_stages[0]["spark_app_id"] == "local-app-2"
    assert p_stages[0]["duration_ms"] == 150
    assert p_stages[0]["num_tasks"] == 3


def test_metrics_helpers_empty_throughputs_and_failure_classification(tmp_path):
    assert EMPTY_SPARK_METRICS["stage_count"] == 0
    assert EMPTY_SPARK_METRICS["task_duration_median_ms"] == 0.0

    assert find_event_log_path(tmp_path, None) is None
    assert find_event_log_path("abfss://c@a.dfs.core.windows.net/logs", "app-1") is None
    assert find_event_log_path(tmp_path / "missing", "app-1") is None

    inprog = tmp_path / "app-42.inprogress"
    inprog.write_text(
        json.dumps({"Event": "SparkListenerApplicationStart", "App ID": "app-42"}) + "\n",
        encoding="utf-8",
    )
    assert find_event_log_path(tmp_path, "app-42") == inprog
    app_id, discovered = discover_new_event_log(tmp_path, set())
    assert app_id == "app-42"
    assert discovered == inprog
    assert discover_new_event_log(tmp_path, {"app-42.inprogress"}) == (None, None)

    manifest = {"total_uncompressed_bytes": 1000, "total_bases": 500}
    assert compute_throughputs(manifest, 250, 2.0) == (500.0, 250.0, 125.0)
    assert compute_throughputs(manifest, 250, None) == (0.0, 0.0, 0.0)
    assert compute_throughputs(manifest, 250, 0.0) == (0.0, 0.0, 0.0)

    assert classify_failure(-9, "") == "OOM"
    assert classify_failure(137, "") == "OOM"
    assert classify_failure(1, "java.lang.OutOfMemoryError: Java heap space") == "OOM"
    assert classify_failure(1, "MemoryError: cannot allocate") == "OOM"
    assert classify_failure(1, "RuntimeError: bad input file") == "ERROR"


# --- Offline YAML expansion & CLI dry-run tests ---

def test_experiments_yaml_expansion_dedup_and_cli_dry_run():
    runtime_cfg = load_config()
    exp_cfg = load_experiments_config("configs/experiments.yaml")
    expected_suites = {
        "dev_smoke",
        "engine_comparison",
        "dataset_scaling",
        "strong_scaling",
        "weak_scaling",
        "partitioning",
        "stress_test",
    }
    assert set(exp_cfg["suites"]) == expected_suites

    all_specs = expand_experiments(exp_cfg, runtime_cfg)
    assert len(all_specs) > 0
    ids = [spec["experiment_id"] for spec in all_specs]
    assert len(ids) == len(set(ids))

    # Non-FastKmer specs must normalize FastKmer-specific fields to None.
    for spec in all_specs:
        assert spec["experiment_id"] == make_experiment_id(spec)
        if spec["engine"] == "duckdb":
            assert spec["workers"] == 1
            assert spec["partitions"] == 1
        if spec["engine"] != "fastkmer":
            assert spec["m"] is None
            assert spec["partitioning_mode"] is None
            assert spec["use_numba"] is None
        else:
            assert spec["m"] is not None
            assert spec["partitioning_mode"] in ("lpt", "hash")

    # Dedup mixed-engine grid expansion when FastKmer-specific lists are present.
    dedup_cfg = {
        "defaults": {"repetitions": 1, "k": 21},
        "suites": {
            "mixed": {
                "runs": [
                    {
                        "engine": ["duckdb", "fastkmer"],
                        "dataset_id": "dev",
                        "partitioning_mode": ["lpt", "hash"],
                        "partitions": 4,
                    }
                ]
            }
        },
    }
    dedup_specs = expand_experiments(dedup_cfg, runtime_cfg)
    assert len(dedup_specs) == 3  # 1 duckdb + 2 fastkmer

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "benchmarks.runner",
            "--experiments",
            "configs/experiments.yaml",
            "--suite",
            "dev_smoke",
            "--engine",
            "fastkmer",
            "--dry-run",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert "Total planned experiments: 2" in proc.stdout
    assert "mode=lpt" in proc.stdout
    assert "mode=hash" in proc.stdout


# --- Offline runner contract tests (fixtures + injected engines) ---

def test_runner_ok_oom_error_idempotence_overwrite_and_cleanup(tmp_path):
    generate_all_fixtures(tmp_path, k=5)
    runtime_cfg = _make_runtime_cfg(tmp_path)
    cfg_file = _write_yaml(tmp_path / "runtime.yaml", runtime_cfg)

    exp_yaml = _write_yaml(
        tmp_path / "exp.yaml",
        {
            "defaults": {"repetitions": 1, "k": 5, "timeout_sec": 30},
            "suites": {
                "unit": {
                    "runs": [
                        {
                            "engine": "fastkmer",
                            "dataset_id": DATASET_ID,
                            "m": 3,
                            "partitioning_mode": "lpt",
                            "partitions": 2,
                        },
                        {
                            "engine": "spark_rdd",
                            "dataset_id": DATASET_ID,
                            "partitions": 2,
                        },
                        {
                            "engine": "duckdb",
                            "dataset_id": DATASET_ID,
                            "partitions": 1,
                        },
                    ]
                }
            },
        },
    )

    calls: list[str] = []

    def ok_fastkmer(seq_paths, k, out_path, *, spark=None, partitions=None, **kw):
        calls.append("fastkmer")
        time.sleep(0.15)
        table = pa.table(
            {"kmer": ["ATGAT"], "count": [50]}, schema=get_schema("kmer_counts")
        )
        out_dir = Path(out_path)
        out_dir.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, out_dir / "part-0.parquet")
        return {
            "total_kmers": 50,
            "distinct_kmers": 14,
            "output_path": str(out_dir),
            "spark_app_id": None,
            "extra_timings": {"jit_warmup_sec": 0.05, "sampling_time_sec": 0.02},
        }

    def oom_rdd(seq_paths, k, out_path, *, spark=None, partitions=None, **kw):
        calls.append("spark_rdd")
        out_dir = Path(out_path)
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "partial.bin").write_bytes(b"x")
        raise MemoryError("simulated heap exhaustion")

    def err_duckdb(seq_paths, k, out_path, *, spark=None, partitions=None, **kw):
        calls.append("duckdb")
        raise RuntimeError("simulated sql error")

    registry = {"fastkmer": ok_fastkmer, "spark_rdd": oom_rdd, "duckdb": err_duckdb}
    exp_file = Path(paths.experiments_path(tmp_path))
    stg_file = Path(paths.stages_path(tmp_path))
    initial_fixture_exp_count = len(pq.read_table(exp_file).to_pylist())
    initial_fixture_stg_count = len(pq.read_table(stg_file).to_pylist())

    results = run_benchmark_suite(
        exp_yaml,
        config_path=cfg_file,
        storage_root=tmp_path,
        engine_registry=registry,
    )
    assert len(results) == 3
    by_engine = {row["engine"]: row for row in results}

    ok_row = by_engine["fastkmer"]
    assert ok_row["status"] == "OK"
    assert ok_row["total_kmers"] == 50
    assert ok_row["distinct_kmers"] == 14
    assert ok_row["jit_warmup_sec"] == pytest.approx(0.05)
    assert ok_row["sampling_time_sec"] == pytest.approx(0.02)
    assert ok_row["execution_time_sec"] >= 0.08
    assert ok_row["throughput_kmers_sec"] == pytest.approx(
        50.0 / ok_row["execution_time_sec"]
    )
    assert ok_row["peak_driver_rss_mb"] > 0.0

    assert by_engine["spark_rdd"]["status"] == "OOM"
    assert by_engine["spark_rdd"]["execution_time_sec"] is None
    assert "MemoryError" in by_engine["spark_rdd"]["error_message"]

    assert by_engine["duckdb"]["status"] == "ERROR"
    assert by_engine["duckdb"]["execution_time_sec"] is None
    assert "RuntimeError" in by_engine["duckdb"]["error_message"]

    # Default cleanup removes kmer_counts output even on failed runs.
    assert not Path(paths.kmer_counts_dir(tmp_path, DATASET_ID, 5, "fastkmer")).exists()
    assert not Path(paths.kmer_counts_dir(tmp_path, DATASET_ID, 5, "spark_rdd")).exists()

    validate_parquet_schema(exp_file, "experiments")
    validate_parquet_schema(stg_file, "stages")
    all_rows = pq.read_table(exp_file).to_pylist()
    assert len(all_rows) == initial_fixture_exp_count + 3

    # Second run skips already-OK fastkmer row and retries only failed rows.
    calls.clear()
    second_results = run_benchmark_suite(
        exp_yaml,
        config_path=cfg_file,
        storage_root=tmp_path,
        engine_registry=registry,
    )
    assert "fastkmer" not in calls
    assert set(calls) == {"spark_rdd", "duckdb"}
    assert len(second_results) == 2

    # Insert a stale stage row for fastkmer, then overwrite with a failing run (0 stages).
    stale_stage = {
        "experiment_id": ok_row["experiment_id"],
        "spark_app_id": "stale-app",
        "stage_id": 0,
        "stage_name": "stale",
        "duration_ms": 100,
        "num_tasks": 1,
        "shuffle_read_bytes": 0,
        "shuffle_write_bytes": 0,
        "disk_spill_bytes": 0,
        "task_duration_median_ms": 100.0,
        "task_duration_max_ms": 100,
    }
    upsert_parquet_rows(stg_file, [stale_stage], "stages")

    def failing_fastkmer(*args, **kwargs):
        raise RuntimeError("overwrite failure")

    run_benchmark_suite(
        exp_yaml,
        config_path=cfg_file,
        storage_root=tmp_path,
        engines=["fastkmer"],
        overwrite=True,
        engine_registry={"fastkmer": failing_fastkmer},
    )
    stage_rows_after = pq.read_table(stg_file).to_pylist()
    assert len(stage_rows_after) == initial_fixture_stg_count
    assert not any(
        r["experiment_id"] == ok_row["experiment_id"] for r in stage_rows_after
    )

    # keep_outputs=True preserves kmer_counts directory.
    run_benchmark_suite(
        exp_yaml,
        config_path=cfg_file,
        storage_root=tmp_path,
        engines=["fastkmer"],
        overwrite=True,
        keep_outputs=True,
        engine_registry={"fastkmer": ok_fastkmer},
    )
    assert Path(paths.kmer_counts_dir(tmp_path, DATASET_ID, 5, "fastkmer")).is_dir()


# --- Offline subprocess timeout and OOM classification tests ---

def test_subprocess_timeout_and_oom_isolation(tmp_path):
    log_dir = tmp_path / "logs"
    log_dir.mkdir()

    timeout_res = _execute_in_subprocess(
        {"dummy": True},
        timeout_sec=0.4,
        event_log_dir=log_dir,
        poll_interval_sec=0.05,
        worker_cmd=[sys.executable, "-c", "import time; time.sleep(10)"],
    )
    assert timeout_res["status"] == "TIMEOUT"
    assert "timeout" in timeout_res["error_message"].lower()

    # Write >64 KB to stderr to ensure file redirection prevents pipe deadlocks.
    oom_res = _execute_in_subprocess(
        {"dummy": True},
        timeout_sec=5.0,
        event_log_dir=log_dir,
        poll_interval_sec=0.05,
        worker_cmd=[
            sys.executable,
            "-c",
            (
                "import sys; "
                "sys.stderr.write('x' * 200000 + '\\n'); "
                "sys.stderr.write('java.lang.OutOfMemoryError: Java heap space\\n'); "
                "sys.exit(1)"
            ),
        ],
    )
    assert oom_res["status"] == "OOM"
    assert "OutOfMemoryError" in oom_res["error_message"]


# --- Spark local[*] integration tests (require JAVA_HOME + loopback) ---

def test_spark_real_event_log_parsing(tmp_path):
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        active.stop()

    cfg = _make_runtime_cfg(tmp_path)
    event_dir = tmp_path / "events"
    spark = build_spark_session("phase5-event-log-test", cfg, partitions=2, event_log_dir=event_dir)
    try:
        app_id = spark.sparkContext.applicationId
        pairs = spark.sparkContext.parallelize([(f"k{i % 10}", 1) for i in range(500)], 4)
        totals = dict(pairs.reduceByKey(lambda a, b: a + b, numPartitions=2).collect())
        assert sum(totals.values()) == 500
    finally:
        spark.stop()

    log_path = find_event_log_path(event_dir, app_id)
    assert log_path is not None and log_path.is_file()

    summary, stage_rows = parse_spark_event_log(log_path, "exp_real_spark", app_id)
    assert summary["stage_count"] >= 1
    assert summary["task_count"] >= 1
    assert summary["shuffle_write_bytes"] > 0
    assert summary["shuffle_read_bytes"] > 0
    assert len(stage_rows) == summary["stage_count"]

    stages_file = tmp_path / "stages.parquet"
    upsert_parquet_rows(stages_file, stage_rows, "stages")
    validate_parquet_schema(stages_file, "stages")


def test_spark_fastkmer_subprocess_e2e_on_fixtures(tmp_path):
    if not os.environ.get("JAVA_HOME"):
        pytest.skip("JAVA_HOME is required for Spark subprocess E2E test")

    generate_all_fixtures(tmp_path, k=5)
    cfg_file = _write_yaml(tmp_path / "runtime.yaml", _make_runtime_cfg(tmp_path))
    exp_yaml = _write_yaml(
        tmp_path / "exp.yaml",
        {
            "defaults": {"repetitions": 1, "timeout_sec": 120, "cleanup_output": True},
            "suites": {
                "fk_e2e": {
                    "runs": [
                        {
                            "engine": "fastkmer",
                            "dataset_id": DATASET_ID,
                            "k": 5,
                            "m": 3,
                            "partitioning_mode": ["lpt", "hash"],
                            "use_numba": True,
                            "partitions": 2,
                        }
                    ]
                }
            },
        },
    )

    results = run_benchmark_suite(
        exp_yaml,
        config_path=cfg_file,
        storage_root=tmp_path,
    )
    assert len(results) == 2

    event_dir = Path(paths.spark_event_logs_dir(tmp_path))
    event_files = [p for p in event_dir.iterdir() if p.is_file() and p.stat().st_size > 0]
    assert len(event_files) >= 2

    for row in results:
        assert row["status"] == "OK", row["error_message"]
        assert row["total_kmers"] == 50
        assert row["distinct_kmers"] == 14
        assert row["spark_app_id"]
        assert row["stage_count"] >= 1
        assert row["shuffle_write_bytes"] > 0
        assert row["peak_driver_rss_mb"] > 0.0
        assert row["execution_time_sec"] is not None and row["execution_time_sec"] > 0.0

    # Output Parquet directory was cleaned up automatically.
    assert not Path(paths.kmer_counts_dir(tmp_path, DATASET_ID, 5, "fastkmer")).exists()

    exp_file = Path(paths.experiments_path(tmp_path))
    stg_file = Path(paths.stages_path(tmp_path))
    validate_parquet_schema(exp_file, "experiments")
    validate_parquet_schema(stg_file, "stages")
