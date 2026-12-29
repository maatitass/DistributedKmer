"""Automated benchmark runner for k-mer counting engines (MASTER_PLAN.md §4.2–4.3)."""

import argparse
from datetime import datetime, timezone
import hashlib
import importlib
import itertools
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

import psutil
import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from benchmarks.metrics import (
    EMPTY_SPARK_METRICS,
    compute_throughputs,
    discover_new_event_log,
    find_event_log_path,
    parse_spark_event_log,
    sample_process_tree_rss_mb,
)
from src.common.config import load_config
from src.common.datasets import load_dataset_manifest, resolve_sequence_paths
from src.common.paths import (
    dataset_manifest_path,
    ensure_local_dir,
    experiments_path,
    is_remote_uri,
    kmer_counts_dir,
    spark_event_logs_dir,
    stages_path,
)
from src.common.schemas import get_schema
from src.common.spark import build_spark_session

DEFAULT_EXPERIMENTS_PATH = "configs/experiments.yaml"
SPARK_ENGINES = frozenset({"spark_sql", "spark_rdd", "fastkmer"})
ENGINE_ENTRYPOINTS: dict[str, tuple[str, str]] = {
    "duckdb": ("src.duckdb_engine.engine", "run_kmer_count"),
    "spark_sql": ("src.spark_sql.engine", "run_kmer_count"),
    "spark_rdd": ("src.spark_rdd.engine", "run_kmer_count"),
    "fastkmer": ("src.fastkmer.pipeline", "run_kmer_count"),
}

_GRID_KEYS = (
    "engine",
    "dataset_id",
    "k",
    "m",
    "partitioning_mode",
    "use_numba",
    "workers",
    "cores",
    "executor_memory",
    "partitions",
    "sample_fraction",
    "warmup_jit",
    "cluster_config",
)
_OOM_MARKERS = (
    "outofmemoryerror",
    "java heap space",
    "gc overhead limit exceeded",
    "memoryerror",
    "cannot allocate memory",
    "exceeding memory limits",
)
_STDERR_LIMIT = 2000


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_json_atomic(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with tmp_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle)
    os.replace(tmp_path, path)


def _cleanup_output_dir(output_path: str) -> None:
    # shortcut: local POSIX cleanup only, extend for abfss:// if direct Blob storage is used without blobfuse2
    if not is_remote_uri(output_path):
        shutil.rmtree(output_path, ignore_errors=True)


def load_engine_fn(engine_name: str):
    """Lazily import and return the run_kmer_count entrypoint for engine_name."""
    if engine_name not in ENGINE_ENTRYPOINTS:
        valid = ", ".join(sorted(ENGINE_ENTRYPOINTS))
        raise ValueError(f"Unknown engine '{engine_name}'. Valid engines: {valid}")

    module_name, attr_name = ENGINE_ENTRYPOINTS[engine_name]
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise ImportError(
            f"Engine '{engine_name}' ({module_name}.{attr_name}) is not available: {exc}"
        ) from exc

    return getattr(module, attr_name)


def load_experiments_config(yaml_path: str | Path) -> dict:
    """Load and minimally validate experiments.yaml."""
    path = Path(yaml_path)
    if not path.is_file():
        raise FileNotFoundError(f"Experiments config not found: {path}")

    with path.open("r", encoding="utf-8") as handle:
        cfg = yaml.safe_load(handle)

    if not isinstance(cfg, dict) or not isinstance(cfg.get("suites"), dict):
        raise ValueError(
            f"Experiments config must be a YAML mapping with a 'suites' mapping: {path}"
        )
    return cfg


def make_experiment_id(spec: dict) -> str:
    """Build a deterministic experiment_id from canonical parameters and repetition."""
    canonical = {
        "suite": spec["suite"],
        "engine": spec["engine"],
        "dataset_id": spec["dataset_id"],
        "k": spec["k"],
        "m": spec["m"],
        "partitioning_mode": spec["partitioning_mode"],
        "use_numba": spec["use_numba"],
        "workers": spec["workers"],
        "cores": spec["cores"],
        "executor_memory": spec["executor_memory"],
        "partitions": spec["partitions"],
        "cluster_config": spec["cluster_config"],
        "repetition": spec["repetition"],
    }
    digest = hashlib.sha1(
        json.dumps(canonical, sort_keys=True).encode("utf-8")
    ).hexdigest()[:8]
    return (
        f"{spec['suite']}_{spec['engine']}_{spec['dataset_id']}"
        f"_k{spec['k']}_w{spec['workers']}_p{spec['partitions']}"
        f"_r{spec['repetition']}_{digest}"
    )


def _resolve_runtime_fields(merged: dict, runtime_cfg: dict) -> dict:
    engine = str(merged["engine"])
    k = int(merged["k"])
    spark_cfg = runtime_cfg.get("spark") or {}
    master = str(spark_cfg.get("master", "local[*]"))

    workers = int(merged["workers"]) if merged.get("workers") is not None else 1
    if merged.get("cores") is not None:
        cores = int(merged["cores"])
    elif spark_cfg.get("executor_cores") is not None:
        cores = int(spark_cfg["executor_cores"]) * workers
    else:
        cores = int(os.cpu_count() or 1)

    executor_memory = str(
        merged.get("executor_memory") or spark_cfg.get("executor_memory") or "2g"
    )
    if merged.get("partitions") is not None:
        partitions = int(merged["partitions"])
    elif engine == "duckdb":
        partitions = 1
    else:
        partitions = int(spark_cfg.get("default_partitions") or 4)

    if merged.get("cluster_config"):
        cluster_config = str(merged["cluster_config"])
    elif master.startswith("local"):
        cluster_config = master
    else:
        cluster_config = f"spark-{workers}w"

    if engine == "fastkmer":
        raw_m = merged.get("m")
        m = int(raw_m) if raw_m is not None else (7 if k >= 8 else max(1, k - 1))
        partitioning_mode = str(merged.get("partitioning_mode") or "lpt")
        use_numba = (
            bool(merged["use_numba"]) if merged.get("use_numba") is not None else True
        )
        sample_fraction = float(
            merged["sample_fraction"]
            if merged.get("sample_fraction") is not None
            else 0.01
        )
        warmup_jit = (
            bool(merged["warmup_jit"]) if merged.get("warmup_jit") is not None else True
        )
    else:
        m = None
        partitioning_mode = None
        use_numba = None
        sample_fraction = None
        warmup_jit = None

    timeout_raw = merged.get("timeout_sec")
    timeout_sec = float(timeout_raw) if timeout_raw is not None else None
    cleanup_output = (
        bool(merged["cleanup_output"])
        if merged.get("cleanup_output") is not None
        else True
    )

    return {
        "suite": str(merged["suite"]),
        "engine": engine,
        "dataset_id": str(merged["dataset_id"]),
        "k": k,
        "m": m,
        "partitioning_mode": partitioning_mode,
        "use_numba": use_numba,
        "sample_fraction": sample_fraction,
        "warmup_jit": warmup_jit,
        "workers": workers,
        "cores": cores,
        "executor_memory": executor_memory,
        "partitions": partitions,
        "cluster_config": cluster_config,
        "timeout_sec": timeout_sec,
        "cleanup_output": cleanup_output,
        "repetition": int(merged["repetition"]),
    }


def expand_experiments(
    experiments_cfg: dict,
    runtime_cfg: dict,
    *,
    suites: list[str] | None = None,
    engines: list[str] | None = None,
    datasets: list[str] | None = None,
) -> list[dict]:
    """Expand defaults, suites, list grids, and repetitions into concrete specs."""
    defaults = experiments_cfg.get("defaults") or {}
    all_suites = experiments_cfg["suites"]

    if suites:
        unknown = [name for name in suites if name not in all_suites]
        if unknown:
            valid = ", ".join(sorted(all_suites))
            raise ValueError(f"Unknown suite(s) {unknown}. Valid suites: {valid}")
        suite_names = suites
    else:
        suite_names = list(all_suites)

    engine_filter = set(engines) if engines else None
    dataset_filter = set(datasets) if datasets else None

    specs: list[dict] = []
    seen_ids: set[str] = set()

    for suite_name in suite_names:
        suite_cfg = all_suites[suite_name] or {}
        runs = suite_cfg.get("runs") or suite_cfg.get("entries") or []
        suite_defaults = {
            key: value
            for key, value in suite_cfg.items()
            if key not in ("runs", "entries")
        }

        for entry in runs:
            merged = {**defaults, **suite_defaults, **(entry or {}), "suite": suite_name}
            grid_keys = [
                key
                for key in _GRID_KEYS
                if key in merged and isinstance(merged[key], list)
            ]
            grid_values = [merged[key] for key in grid_keys]
            combos = itertools.product(*grid_values) if grid_keys else [()]

            for combo in combos:
                item = dict(merged)
                for key, value in zip(grid_keys, combo):
                    item[key] = value

                engine = item.get("engine")
                dataset_id = item.get("dataset_id")
                if not engine or not dataset_id or item.get("k") is None:
                    raise ValueError(
                        f"Suite '{suite_name}' entry missing required engine/dataset_id/k: {item}"
                    )
                if engine_filter is not None and engine not in engine_filter:
                    continue
                if dataset_filter is not None and dataset_id not in dataset_filter:
                    continue

                repetitions = int(item.get("repetitions") or 1)
                for repetition in range(1, repetitions + 1):
                    item["repetition"] = repetition
                    spec = _resolve_runtime_fields(item, runtime_cfg)
                    exp_id = make_experiment_id(spec)
                    if exp_id in seen_ids:
                        continue
                    seen_ids.add(exp_id)
                    spec["experiment_id"] = exp_id
                    specs.append(spec)

    return specs


def classify_failure(returncode: int | None, error_text: str) -> str:
    """Classify a failed experiment as OOM or generic ERROR."""
    if returncode in (-9, 137):
        return "OOM"
    lowered = (error_text or "").lower()
    if any(marker in lowered for marker in _OOM_MARKERS):
        return "OOM"
    return "ERROR"


def _build_engine_kwargs(spec: dict, runtime_cfg: dict) -> dict:
    engine = spec["engine"]
    if engine == "fastkmer":
        return {
            "m": spec["m"],
            "sample_fraction": spec["sample_fraction"],
            "partitioning": spec["partitioning_mode"],
            "use_numba": spec["use_numba"],
            "warmup_jit": spec["warmup_jit"],
        }
    if engine == "duckdb":
        duck_cfg = runtime_cfg.get("duckdb") or {}
        kwargs: dict = {}
        threads = duck_cfg.get("threads")
        kwargs["threads"] = int(threads) if threads is not None else spec["cores"]
        if duck_cfg.get("memory_limit"):
            kwargs["memory_limit"] = str(duck_cfg["memory_limit"])
        return kwargs
    return {}


def _run_engine_call(
    spec: dict,
    runtime_cfg: dict,
    manifest: dict,
    engine_fn,
    event_log_dir: str | Path,
    *,
    create_spark: bool,
) -> dict:
    """Invoke a single engine following MASTER_PLAN.md §4.3 and return raw result."""
    storage_root = runtime_cfg["storage_root"]
    sequence_paths = resolve_sequence_paths(manifest, storage_root)
    output_path = kmer_counts_dir(
        storage_root, spec["dataset_id"], spec["k"], spec["engine"]
    )
    if not is_remote_uri(output_path):
        ensure_local_dir(Path(output_path).parent)

    engine_kwargs = _build_engine_kwargs(spec, runtime_cfg)
    spark = None
    spark_app_id = None
    wall_sec = 0.0
    status = "OK"
    error_message = ""
    total_kmers = 0
    distinct_kmers = 0
    extra_timings: dict[str, float] = {}

    try:
        if create_spark and spec["engine"] in SPARK_ENGINES:
            spark_cfg = runtime_cfg.get("spark") or {}
            master = str(spark_cfg.get("master", "local[*]"))
            overrides = {"spark.executor.memory": str(spec["executor_memory"])}
            if not master.startswith("local"):
                overrides["spark.cores.max"] = str(spec["cores"])
            spark = build_spark_session(
                f"bench-{spec['experiment_id']}",
                runtime_cfg,
                partitions=spec["partitions"],
                event_log_dir=event_log_dir,
                overrides=overrides,
            )
            spark_app_id = spark.sparkContext.applicationId

        t0 = time.perf_counter()
        result = engine_fn(
            sequence_paths,
            spec["k"],
            output_path,
            spark=spark,
            partitions=spec["partitions"],
            **engine_kwargs,
        )
        wall_sec = time.perf_counter() - t0

        total_kmers = int(result["total_kmers"])
        distinct_kmers = int(result["distinct_kmers"])
        spark_app_id = result.get("spark_app_id") or spark_app_id
        raw_timings = result.get("extra_timings") or {}
        extra_timings = {
            str(key): float(value) for key, value in raw_timings.items()
        }
    except (Exception, MemoryError) as exc:
        error_message = f"{type(exc).__name__}: {exc}"[:_STDERR_LIMIT]
        status = classify_failure(None, error_message)
    finally:
        # Stop Spark before exiting so the event log is flushed and renamed cleanly.
        if spark is not None:
            spark.stop()
        if spec.get("cleanup_output", True):
            _cleanup_output_dir(output_path)

    return {
        "status": status,
        "error_message": error_message,
        "wall_sec": wall_sec,
        "total_kmers": total_kmers,
        "distinct_kmers": distinct_kmers,
        "spark_app_id": spark_app_id,
        "extra_timings": extra_timings,
    }


def _run_worker_spec(spec_path: str) -> int:
    """Internal subprocess entrypoint invoked via --_worker-spec."""
    with Path(spec_path).open("r", encoding="utf-8") as handle:
        payload = json.load(handle)

    spec = payload["spec"]
    runtime_cfg = payload["runtime_cfg"]
    result_path = Path(payload["result_path"])
    event_log_dir = payload["event_log_dir"]

    try:
        storage_root = runtime_cfg["storage_root"]
        manifest = load_dataset_manifest(
            dataset_manifest_path(storage_root, spec["dataset_id"])
        )
        engine_fn = load_engine_fn(spec["engine"])
        result = _run_engine_call(
            spec,
            runtime_cfg,
            manifest,
            engine_fn,
            event_log_dir,
            create_spark=True,
        )
    except (Exception, MemoryError) as exc:
        error_message = f"{type(exc).__name__}: {exc}"[:_STDERR_LIMIT]
        result = {
            "status": classify_failure(None, error_message),
            "error_message": error_message,
            "wall_sec": 0.0,
            "total_kmers": 0,
            "distinct_kmers": 0,
            "spark_app_id": None,
            "extra_timings": {},
        }

    _write_json_atomic(result_path, result)
    return 0 if result["status"] == "OK" else 1


def _terminate_process_tree(pid: int, grace_sec: float = 2.0) -> None:
    try:
        root = psutil.Process(pid)
        procs = [*root.children(recursive=True), root]
    except psutil.NoSuchProcess:
        return

    for proc in procs:
        try:
            proc.terminate()
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass

    _, alive = psutil.wait_procs(procs, timeout=grace_sec)
    for proc in alive:
        try:
            proc.kill()
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass
    if alive:
        psutil.wait_procs(alive, timeout=grace_sec)


def _execute_in_subprocess(
    worker_payload: dict,
    timeout_sec: float | None,
    event_log_dir: str | Path,
    *,
    poll_interval_sec: float = 0.1,
    worker_cmd: list[str] | None = None,
) -> dict:
    """Run one experiment in an isolated subprocess with RSS polling and timeout."""
    before_names: set[str] = set()
    if not is_remote_uri(event_log_dir):
        log_dir = Path(event_log_dir)
        if log_dir.is_dir():
            before_names = {path.name for path in log_dir.iterdir() if path.is_file()}

    peak_rss_mb = 0.0
    timed_out = False
    start = time.perf_counter()

    with tempfile.TemporaryDirectory(prefix="kmer_bench_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        spec_file = tmp_path / "spec.json"
        result_file = tmp_path / "result.json"
        stderr_file = tmp_path / "stderr.log"
        payload = {**worker_payload, "result_path": str(result_file)}
        _write_json_atomic(spec_file, payload)

        cmd = (
            list(worker_cmd)
            if worker_cmd is not None
            else [
                sys.executable,
                "-m",
                "benchmarks.runner",
                "--_worker-spec",
                str(spec_file),
            ]
        )
        # Redirect stderr to a file and discard stdout to avoid 64 KB pipe deadlocks.
        with stderr_file.open("w", encoding="utf-8") as stderr_handle:
            proc = subprocess.Popen(
                cmd, stdout=subprocess.DEVNULL, stderr=stderr_handle
            )

            while proc.poll() is None:
                rss = sample_process_tree_rss_mb(proc.pid)
                if rss > peak_rss_mb:
                    peak_rss_mb = rss

                if timeout_sec is not None and (time.perf_counter() - start) >= timeout_sec:
                    timed_out = True
                    _terminate_process_tree(proc.pid)
                    break

                time.sleep(poll_interval_sec)

            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                _terminate_process_tree(proc.pid)
                proc.wait(timeout=5)

        stderr = stderr_file.read_text(encoding="utf-8", errors="replace")

        if timed_out:
            result = {
                "status": "TIMEOUT",
                "error_message": f"Exceeded timeout of {timeout_sec}s",
                "wall_sec": 0.0,
                "total_kmers": 0,
                "distinct_kmers": 0,
                "spark_app_id": None,
                "extra_timings": {},
            }
        elif result_file.is_file():
            with result_file.open("r", encoding="utf-8") as handle:
                result = json.load(handle)
        else:
            stderr_tail = (stderr or "").strip()[-_STDERR_LIMIT:]
            status = classify_failure(proc.returncode, stderr_tail)
            message = stderr_tail or f"Worker exited with return code {proc.returncode}"
            result = {
                "status": status,
                "error_message": message,
                "wall_sec": 0.0,
                "total_kmers": 0,
                "distinct_kmers": 0,
                "spark_app_id": None,
                "extra_timings": {},
            }

    result["peak_driver_rss_mb"] = float(peak_rss_mb)
    result["before_event_log_names"] = before_names
    return result


def _execute_in_process(
    spec: dict,
    runtime_cfg: dict,
    manifest: dict,
    engine_fn,
    event_log_dir: str | Path,
) -> dict:
    """In-process execution path used only when tests inject a custom callable."""
    rss_before = sample_process_tree_rss_mb(os.getpid())
    result = _run_engine_call(
        spec,
        runtime_cfg,
        manifest,
        engine_fn,
        event_log_dir,
        create_spark=False,
    )
    rss_after = sample_process_tree_rss_mb(os.getpid())
    result["peak_driver_rss_mb"] = float(max(rss_before, rss_after))
    result["before_event_log_names"] = None
    return result


def upsert_parquet_rows(
    path: str | Path,
    rows: list[dict],
    table_name: str,
    *,
    key_col: str = "experiment_id",
    replace_ids: set[str] | None = None,
) -> Path:
    """Atomically replace rows matching replace_ids and append rows with schema."""
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    schema = get_schema(table_name)

    ids_to_replace = (
        replace_ids
        if replace_ids is not None
        else {row[key_col] for row in rows}
    )

    kept_rows: list[dict] = []
    if out_path.is_file():
        existing = pq.read_table(out_path).to_pylist()
        kept_rows = [
            row for row in existing if row.get(key_col) not in ids_to_replace
        ]

    all_rows = kept_rows + rows
    if all_rows:
        columns = {field.name: [row[field.name] for row in all_rows] for field in schema}
    else:
        columns = {field.name: [] for field in schema}

    table = pa.table(columns, schema=schema)
    tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")
    pq.write_table(table, tmp_path)
    os.replace(tmp_path, out_path)
    return out_path


def run_single_experiment(
    spec: dict,
    runtime_cfg: dict,
    *,
    engine_registry: dict | None = None,
) -> tuple[dict, list[dict]]:
    """Run one experiment spec and return (experiment_row, stage_rows)."""
    storage_root = runtime_cfg["storage_root"]
    manifest = load_dataset_manifest(
        dataset_manifest_path(storage_root, spec["dataset_id"])
    )
    event_log_dir = runtime_cfg.get("spark_event_log_dir") or spark_event_logs_dir(
        storage_root
    )
    if not is_remote_uri(event_log_dir):
        ensure_local_dir(event_log_dir)

    run_timestamp = _utc_now_iso()
    engine = spec["engine"]

    if engine_registry is not None and engine in engine_registry:
        raw = _execute_in_process(
            spec, runtime_cfg, manifest, engine_registry[engine], event_log_dir
        )
    else:
        payload = {
            "spec": spec,
            "runtime_cfg": runtime_cfg,
            "event_log_dir": str(event_log_dir),
        }
        raw = _execute_in_subprocess(payload, spec["timeout_sec"], event_log_dir)

    spark_app_id = raw.get("spark_app_id")
    log_path = find_event_log_path(event_log_dir, spark_app_id)
    before_names = raw.get("before_event_log_names")
    if (
        log_path is None
        and before_names is not None
        and engine in SPARK_ENGINES
    ):
        recovered_app_id, recovered_path = discover_new_event_log(
            event_log_dir, before_names
        )
        if recovered_path is not None:
            spark_app_id = spark_app_id or recovered_app_id
            log_path = recovered_path

    if log_path is not None:
        spark_metrics, stage_rows = parse_spark_event_log(
            log_path, spec["experiment_id"], spark_app_id=spark_app_id
        )
    else:
        spark_metrics = dict(EMPTY_SPARK_METRICS)
        stage_rows = []

    extra_timings = raw.get("extra_timings") or {}
    jit_warmup_sec = float(extra_timings.get("jit_warmup_sec", 0.0))
    sampling_time_sec = float(extra_timings.get("sampling_time_sec", 0.0))
    status = str(raw["status"])

    if status == "OK":
        execution_time_sec: float | None = max(
            0.0, float(raw["wall_sec"]) - jit_warmup_sec
        )
        total_kmers = int(raw["total_kmers"])
        distinct_kmers = int(raw["distinct_kmers"])
        error_message = ""
    else:
        execution_time_sec = None
        total_kmers = 0
        distinct_kmers = 0
        error_message = str(raw.get("error_message") or "")

    tp_bytes, tp_bases, tp_kmers = compute_throughputs(
        manifest, total_kmers, execution_time_sec
    )

    experiment_row = {
        "experiment_id": spec["experiment_id"],
        "run_timestamp": run_timestamp,
        "engine": engine,
        "dataset_id": spec["dataset_id"],
        "dataset_size_compressed_bytes": int(manifest["total_compressed_bytes"]),
        "dataset_size_uncompressed_bytes": int(manifest["total_uncompressed_bytes"]),
        "total_bases": int(manifest["total_bases"]),
        "total_kmers": total_kmers,
        "distinct_kmers": distinct_kmers,
        "k": int(spec["k"]),
        "m": int(spec["m"]) if spec["m"] is not None else None,
        "partitioning_mode": spec["partitioning_mode"],
        "use_numba": spec["use_numba"],
        "workers": int(spec["workers"]),
        "cores": int(spec["cores"]),
        "executor_memory": str(spec["executor_memory"]),
        "partitions": int(spec["partitions"]),
        "repetition": int(spec["repetition"]),
        "execution_time_sec": execution_time_sec,
        "jit_warmup_sec": jit_warmup_sec,
        "sampling_time_sec": sampling_time_sec,
        "throughput_bytes_sec": tp_bytes,
        "throughput_bases_sec": tp_bases,
        "throughput_kmers_sec": tp_kmers,
        **spark_metrics,
        "peak_driver_rss_mb": float(raw.get("peak_driver_rss_mb", 0.0)),
        "cluster_config": str(spec["cluster_config"]),
        "status": status,
        "error_message": error_message,
        "spark_app_id": spark_app_id,
    }
    return experiment_row, stage_rows


def _load_completed_experiment_ids(exp_file: Path) -> set[str]:
    if not exp_file.is_file():
        return set()
    rows = pq.read_table(exp_file, columns=["experiment_id", "status"]).to_pylist()
    return {row["experiment_id"] for row in rows if row["status"] == "OK"}


def run_benchmark_suite(
    experiments_yaml: str | Path = DEFAULT_EXPERIMENTS_PATH,
    *,
    config_path: str | Path | None = None,
    storage_root: str | Path | None = None,
    suites: list[str] | None = None,
    engines: list[str] | None = None,
    datasets: list[str] | None = None,
    overwrite: bool = False,
    keep_outputs: bool = False,
    dry_run: bool = False,
    engine_registry: dict | None = None,
) -> list[dict]:
    """Expand and run selected benchmark suites, saving results after every run."""
    runtime_cfg = dict(load_config(config_path))
    if storage_root is not None:
        runtime_cfg["storage_root"] = str(storage_root)

    experiments_cfg = load_experiments_config(experiments_yaml)
    specs = expand_experiments(
        experiments_cfg,
        runtime_cfg,
        suites=suites,
        engines=engines,
        datasets=datasets,
    )
    if keep_outputs:
        for spec in specs:
            spec["cleanup_output"] = False

    if dry_run:
        return specs

    exp_file = Path(experiments_path(runtime_cfg["storage_root"]))
    stg_file = Path(stages_path(runtime_cfg["storage_root"]))
    completed_ids = set() if overwrite else _load_completed_experiment_ids(exp_file)

    results: list[dict] = []
    for spec in specs:
        exp_id = spec["experiment_id"]
        if exp_id in completed_ids:
            continue

        experiment_row, stage_rows = run_single_experiment(
            spec, runtime_cfg, engine_registry=engine_registry
        )
        # Persist immediately after each run and clear stale stages on re-run failure.
        upsert_parquet_rows(
            exp_file, [experiment_row], "experiments", replace_ids={exp_id}
        )
        upsert_parquet_rows(
            stg_file, stage_rows, "stages", replace_ids={exp_id}
        )
        results.append(experiment_row)

    return results


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run k-mer counting benchmark suites and collect Spark metrics."
    )
    parser.add_argument(
        "--experiments",
        default=DEFAULT_EXPERIMENTS_PATH,
        help=f"Path to experiments YAML (default: {DEFAULT_EXPERIMENTS_PATH}).",
    )
    parser.add_argument("--config", default=None, help="Runtime YAML config path.")
    parser.add_argument(
        "--storage-root", default=None, help="Override storage_root from config."
    )
    parser.add_argument(
        "--suite",
        action="append",
        dest="suites",
        default=None,
        help="Suite name to run (repeatable).",
    )
    parser.add_argument(
        "--engine",
        action="append",
        dest="engines",
        default=None,
        help="Filter by engine name (repeatable).",
    )
    parser.add_argument(
        "--dataset",
        action="append",
        dest="datasets",
        default=None,
        help="Filter by dataset_id (repeatable).",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Re-run experiments already marked OK and replace their Parquet rows.",
    )
    parser.add_argument(
        "--keep-outputs",
        action="store_true",
        help="Keep temporary Parquet outputs under results/kmer_counts/.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print expanded experiment specs without executing them.",
    )
    parser.add_argument("--_worker-spec", default=None, help=argparse.SUPPRESS)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args._worker_spec:
        return _run_worker_spec(args._worker_spec)

    output = run_benchmark_suite(
        args.experiments,
        config_path=args.config,
        storage_root=args.storage_root,
        suites=args.suites,
        engines=args.engines,
        datasets=args.datasets,
        overwrite=args.overwrite,
        keep_outputs=args.keep_outputs,
        dry_run=args.dry_run,
    )
    if args.dry_run:
        for spec in output:
            print(
                f"{spec['experiment_id']} engine={spec['engine']} "
                f"dataset={spec['dataset_id']} k={spec['k']} "
                f"m={spec['m']} mode={spec['partitioning_mode']} "
                f"numba={spec['use_numba']} w={spec['workers']} "
                f"c={spec['cores']} p={spec['partitions']} r={spec['repetition']}"
            )
        print(f"Total planned experiments: {len(output)}")
    else:
        for row in output:
            t_str = (
                f"{row['execution_time_sec']:.3f}s"
                if row["execution_time_sec"] is not None
                else "n/a"
            )
            print(
                f"[{row['status']}] {row['experiment_id']} time={t_str} "
                f"kmers={row['total_kmers']}/{row['distinct_kmers']} "
                f"rss={row['peak_driver_rss_mb']:.1f}MB"
            )
        print(f"Executed experiments: {len(output)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
