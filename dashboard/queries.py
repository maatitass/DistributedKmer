"""Read-only DuckDB queries and derived metrics for the Phase 7 dashboards."""

import json
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

from analytics.sample_comparison import (
    build_top_kmers_table,
    compare_top_kmers_matrix,
    load_sample_comparison,
    summarize_by_ocean,
)
from src.common.config import load_config
from src.common.datasets import load_dataset_manifest
from src.common.kmer_utils import canonical_kmer
from src.common.paths import (
    dataset_manifest_path,
    experiments_path,
    is_remote_uri,
    join_storage_path,
    kmer_spectrum_path,
    processed_samples_dir,
    quality_reports_dir,
    sample_counts_dir,
    sample_summary_path,
    stages_path,
)
from src.common.schemas import get_schema

__all__ = [
    "aggregate_experiment_metrics",
    "build_top_kmers_table",
    "compare_top_kmers_matrix",
    "compute_dataset_scaling",
    "compute_load_balance_metrics",
    "compute_strong_scaling",
    "compute_weak_scaling",
    "display_engine_name",
    "filter_experiments",
    "format_engine_label",
    "get_failed_experiments",
    "get_storage_overview",
    "load_experiments",
    "load_kmer_spectrum",
    "load_quality_reports",
    "load_sample_comparison",
    "load_stages",
    "parse_read_length_histogram",
    "resolve_storage_root",
    "search_kmer",
    "shorten_stage_name",
    "storage_mtime_token",
    "summarize_by_ocean",
]

_FAILED_COLUMNS = [
    "experiment_id",
    "run_timestamp",
    "engine",
    "dataset_id",
    "k",
    "m",
    "partitioning_mode",
    "use_numba",
    "workers",
    "partitions",
    "cluster_config",
    "status",
    "error_message",
    "peak_driver_rss_mb",
    "spark_app_id",
]
_SEARCH_RESULT_COLUMNS = [
    "sample_id",
    "ocean",
    "depth",
    "temperature",
    "count",
    "total_kmers",
    "relative_frequency",
]


def resolve_storage_root(
    config_path: str | Path | None = None,
    storage_root: str | Path | None = None,
) -> str:
    """Resolve the active storage root from argument, config YAML, or env var."""
    if storage_root is not None and str(storage_root).strip():
        return str(storage_root)
    return str(load_config(config_path)["storage_root"])


def _path_mtime_ns(path: str | Path, *, is_dir: bool = False) -> int:
    local_path = Path(str(path))
    if is_dir:
        if not local_path.is_dir():
            return 0
        mtimes = [p.stat().st_mtime_ns for p in local_path.glob("*.parquet") if p.is_file()]
        return max(mtimes, default=0)
    if local_path.is_file():
        return local_path.stat().st_mtime_ns
    return 0


def storage_mtime_token(storage_root: str | Path) -> tuple[int, ...]:
    """Return a lightweight mtime fingerprint so Streamlit caches refresh on new Parquet files."""
    if is_remote_uri(str(storage_root)):
        return (0,)
    return (
        _path_mtime_ns(experiments_path(storage_root)),
        _path_mtime_ns(stages_path(storage_root)),
        _path_mtime_ns(sample_summary_path(storage_root)),
        _path_mtime_ns(kmer_spectrum_path(storage_root)),
        _path_mtime_ns(processed_samples_dir(storage_root), is_dir=True),
        _path_mtime_ns(quality_reports_dir(storage_root), is_dir=True),
    )


def _parquet_glob_if_present(path: str | Path) -> str | None:
    """Return a DuckDB-readable Parquet path/glob if files exist, else None."""
    path_text = str(path)
    if is_remote_uri(path_text):
        if path_text.endswith(".parquet") or "*" in path_text or "?" in path_text:
            return path_text
        return join_storage_path(path_text, "*.parquet")

    local_path = Path(path_text)
    if local_path.is_file():
        return local_path.as_posix()
    if local_path.is_dir() and any(local_path.glob("*.parquet")):
        return (local_path / "*.parquet").as_posix()
    return None


def _empty_df_from_schema(table_name: str) -> pd.DataFrame:
    schema = get_schema(table_name)
    return pd.DataFrame(columns=[field.name for field in schema])


def _read_parquet_or_empty(
    path: str | Path,
    table_name: str,
    *,
    where_sql: str = "",
    params: list[object] | None = None,
    order_by: str = "",
) -> pd.DataFrame:
    glob_path = _parquet_glob_if_present(path)
    if glob_path is None:
        return _empty_df_from_schema(table_name)

    sql = "SELECT * FROM read_parquet(?)"
    query_params: list[object] = [glob_path]
    if where_sql:
        sql += f" WHERE {where_sql}"
        if params:
            query_params.extend(params)
    if order_by:
        sql += f" ORDER BY {order_by}"

    con = duckdb.connect()
    try:
        df = con.execute(sql, query_params).fetchdf()
    finally:
        con.close()

    if df.empty:
        return _empty_df_from_schema(table_name)
    return df


def format_engine_label(row: dict | pd.Series) -> str:
    """Format a concise engine label distinguishing FastKmer mode variants."""
    engine = str(row.get("engine", ""))
    if engine != "fastkmer":
        return engine

    tags: list[str] = []
    part_mode = row.get("partitioning_mode")
    if part_mode is not None and not pd.isna(part_mode) and str(part_mode).strip():
        tags.append(str(part_mode).strip())
    use_numba = row.get("use_numba")
    if use_numba is not None and not pd.isna(use_numba) and not bool(use_numba):
        tags.append("no-numba")
    if not tags:
        return engine
    return f"{engine} ({', '.join(tags)})"


def _add_engine_label(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["engine_label"] = out.apply(format_engine_label, axis=1)
    return out


_ENGINE_DISPLAY_MAP = {
    "duckdb": "DuckDB",
    "spark_sql": "Spark SQL",
    "spark_rdd": "Spark RDD",
    "fastkmer": "FastKmer",
    "fastkmer (lpt)": "FastKmer (LPT)",
    "fastkmer (hash)": "FastKmer (Hash)",
    "fastkmer (lpt, no-numba)": "FastKmer (LPT, No Numba)",
    "fastkmer (hash, no-numba)": "FastKmer (Hash, No Numba)",
}


def display_engine_name(engine_label: str) -> str:
    """Convert an internal engine label into a concise human-readable display name."""
    raw = str(engine_label).strip()
    mapped = _ENGINE_DISPLAY_MAP.get(raw.lower())
    if mapped is not None:
        return mapped
    return raw.replace("_", " ").title()


def shorten_stage_name(stage_name: str) -> str:
    """Strip verbose JVM/file-path suffixes from Spark stage names for compact charts."""
    raw = str(stage_name).strip()
    if " at " not in raw:
        return raw[:48]
    head, tail = raw.split(" at ", 1)
    head = head.strip()
    tail = tail.strip()
    if tail.endswith(".java:0") or "NativeMethodAccessorImpl" in tail:
        return head[:48]
    # Keep just filename:line for Python stack locations.
    if "/" in tail:
        tail = tail.rsplit("/", 1)[-1]
    return f"{head} ({tail})"[:56]


# --- Performance Analytics ---


def load_experiments(storage_root: str | Path) -> pd.DataFrame:
    """Load benchmark experiment results from results/benchmarks/experiments.parquet."""
    return _read_parquet_or_empty(
        experiments_path(storage_root),
        "experiments",
        order_by="run_timestamp DESC, experiment_id ASC",
    )


def load_stages(storage_root: str | Path) -> pd.DataFrame:
    """Load Spark stage details from results/benchmarks/stages.parquet."""
    return _read_parquet_or_empty(
        stages_path(storage_root),
        "stages",
        order_by="experiment_id ASC, stage_id ASC",
    )


def filter_experiments(
    df: pd.DataFrame,
    *,
    engines: list[str] | None = None,
    datasets: list[str] | None = None,
    workers: list[int] | None = None,
    ks: list[int] | None = None,
    partitions: list[int] | None = None,
    cluster_configs: list[str] | None = None,
) -> pd.DataFrame:
    """Apply the six Performance Analytics sidebar filters (SPEC.md §19.1)."""
    if df.empty:
        return df.copy()

    mask = pd.Series(True, index=df.index)
    if engines:
        mask &= df["engine"].isin(engines)
    if datasets:
        mask &= df["dataset_id"].isin(datasets)
    if workers:
        mask &= df["workers"].isin(workers)
    if ks:
        mask &= df["k"].isin(ks)
    if partitions:
        mask &= df["partitions"].isin(partitions)
    if cluster_configs:
        mask &= df["cluster_config"].isin(cluster_configs)
    return df.loc[mask].copy()


def aggregate_experiment_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate completed (OK) repetitions using median and min/max/std dispersion."""
    if df.empty:
        return pd.DataFrame()

    ok_df = df[(df["status"] == "OK") & df["execution_time_sec"].notna()].copy()
    if ok_df.empty:
        return pd.DataFrame()

    ok_df = _add_engine_label(ok_df)
    group_cols = [
        "engine",
        "engine_label",
        "dataset_id",
        "k",
        "m",
        "partitioning_mode",
        "use_numba",
        "workers",
        "cores",
        "executor_memory",
        "partitions",
        "cluster_config",
    ]
    # dropna=False preserves DuckDB/Spark SQL/RDD rows where FastKmer fields are null.
    agg = (
        ok_df.groupby(group_cols, as_index=False, dropna=False)
        .agg(
            repetitions=("execution_time_sec", "count"),
            median_time_sec=("execution_time_sec", "median"),
            min_time_sec=("execution_time_sec", "min"),
            max_time_sec=("execution_time_sec", "max"),
            std_time_sec=("execution_time_sec", "std"),
            median_jit_warmup_sec=("jit_warmup_sec", "median"),
            median_sampling_time_sec=("sampling_time_sec", "median"),
            median_throughput_bytes_sec=("throughput_bytes_sec", "median"),
            median_throughput_bases_sec=("throughput_bases_sec", "median"),
            median_throughput_kmers_sec=("throughput_kmers_sec", "median"),
            median_shuffle_read_bytes=("shuffle_read_bytes", "median"),
            median_shuffle_write_bytes=("shuffle_write_bytes", "median"),
            median_shuffle_remote_read_bytes=("shuffle_remote_read_bytes", "median"),
            median_disk_spill_bytes=("disk_spill_bytes", "median"),
            median_memory_spill_bytes=("memory_spill_bytes", "median"),
            median_task_min_ms=("task_duration_min_ms", "median"),
            median_task_median_ms=("task_duration_median_ms", "median"),
            median_task_p95_ms=("task_duration_p95_ms", "median"),
            median_task_max_ms=("task_duration_max_ms", "median"),
            median_peak_driver_rss_mb=("peak_driver_rss_mb", "median"),
            dataset_size_compressed_bytes=("dataset_size_compressed_bytes", "median"),
            dataset_size_uncompressed_bytes=("dataset_size_uncompressed_bytes", "median"),
            total_bases=("total_bases", "median"),
            total_kmers=("total_kmers", "median"),
            distinct_kmers=("distinct_kmers", "median"),
        )
        .sort_values(["dataset_id", "k", "workers", "median_time_sec"])
        .reset_index(drop=True)
    )
    agg["std_time_sec"] = agg["std_time_sec"].fillna(0.0)
    return agg


def compute_strong_scaling(
    df: pd.DataFrame,
    *,
    dataset_id: str | None = None,
    k: int | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (distributed_scaling_df, duckdb_reference_df) kept separate per SPEC.md §16."""
    dist_cols = [
        "engine",
        "engine_label",
        "dataset_id",
        "k",
        "workers",
        "median_time_sec",
        "min_time_sec",
        "max_time_sec",
        "median_throughput_bytes_sec",
        "repetitions",
        "speedup",
        "efficiency",
    ]
    duck_cols = [
        "dataset_id",
        "k",
        "cores",
        "cluster_config",
        "median_time_sec",
        "min_time_sec",
        "max_time_sec",
        "median_throughput_bytes_sec",
        "repetitions",
    ]
    if df.empty:
        return pd.DataFrame(columns=dist_cols), pd.DataFrame(columns=duck_cols)

    ok_df = df[
        (df["status"] == "OK")
        & df["execution_time_sec"].notna()
        & (df["execution_time_sec"] > 0)
    ].copy()
    if dataset_id is not None:
        ok_df = ok_df[ok_df["dataset_id"] == dataset_id]
    if k is not None:
        ok_df = ok_df[ok_df["k"] == k]
    if ok_df.empty:
        return pd.DataFrame(columns=dist_cols), pd.DataFrame(columns=duck_cols)

    # Distributed Spark engines (prefer dedicated strong_scaling_* suite runs when present).
    dist_raw = ok_df[ok_df["engine"] != "duckdb"].copy()
    if dist_raw.empty:
        dist_df = pd.DataFrame(columns=dist_cols)
    else:
        explicit_dist = dist_raw[
            dist_raw["experiment_id"].astype(str).str.startswith("strong_scaling_")
        ]
        if not explicit_dist.empty:
            dist_raw = explicit_dist
        dist_raw = _add_engine_label(dist_raw)
        dist_df = (
            dist_raw.groupby(
                ["engine", "engine_label", "dataset_id", "k", "workers"],
                as_index=False,
                dropna=False,
            )
            .agg(
                median_time_sec=("execution_time_sec", "median"),
                min_time_sec=("execution_time_sec", "min"),
                max_time_sec=("execution_time_sec", "max"),
                median_throughput_bytes_sec=("throughput_bytes_sec", "median"),
                repetitions=("execution_time_sec", "count"),
            )
            .sort_values(["dataset_id", "k", "engine_label", "workers"])
            .reset_index(drop=True)
        )

        baselines: dict[tuple[str, str, int], float] = {}
        for row in dist_df.to_dict(orient="records"):
            if int(row["workers"]) == 1 and float(row["median_time_sec"]) > 0:
                key = (str(row["engine_label"]), str(row["dataset_id"]), int(row["k"]))
                baselines[key] = float(row["median_time_sec"])

        speedups: list[float] = []
        efficiencies: list[float] = []
        for row in dist_df.to_dict(orient="records"):
            key = (str(row["engine_label"]), str(row["dataset_id"]), int(row["k"]))
            t1 = baselines.get(key)
            tp = float(row["median_time_sec"])
            workers_val = int(row["workers"])
            if t1 is not None and tp > 0 and workers_val > 0:
                sp = t1 / tp
                speedups.append(sp)
                efficiencies.append(sp / workers_val)
            else:
                speedups.append(float(np.nan))
                efficiencies.append(float(np.nan))

        dist_df["speedup"] = speedups
        dist_df["efficiency"] = efficiencies
        dist_df = dist_df[dist_cols]

    # DuckDB Scale-Up reference (never mixed into Spark speedup).
    duck_raw = ok_df[ok_df["engine"] == "duckdb"].copy()
    if duck_raw.empty:
        duck_df = pd.DataFrame(columns=duck_cols)
    else:
        explicit_duck = duck_raw[
            duck_raw["experiment_id"].astype(str).str.startswith("strong_scaling_")
        ]
        if not explicit_duck.empty:
            duck_raw = explicit_duck
        duck_df = (
            duck_raw.groupby(
                ["dataset_id", "k", "cores", "cluster_config"],
                as_index=False,
                dropna=False,
            )
            .agg(
                median_time_sec=("execution_time_sec", "median"),
                min_time_sec=("execution_time_sec", "min"),
                max_time_sec=("execution_time_sec", "max"),
                median_throughput_bytes_sec=("throughput_bytes_sec", "median"),
                repetitions=("execution_time_sec", "count"),
            )
            .sort_values(["dataset_id", "k", "cores"])
            .reset_index(drop=True)
        )[duck_cols]

    return dist_df, duck_df


def compute_dataset_scaling(
    df: pd.DataFrame,
    *,
    k: int | None = None,
    workers: list[int] | None = None,
) -> pd.DataFrame:
    """Return one clean time-vs-size series per engine across datasets (no zigzags)."""
    out_cols = [
        "engine",
        "engine_label",
        "dataset_id",
        "dataset_size_uncompressed_bytes",
        "workers",
        "cores",
        "median_time_sec",
        "min_time_sec",
        "max_time_sec",
        "repetitions",
    ]
    if df.empty:
        return pd.DataFrame(columns=out_cols)

    ok_df = df[
        (df["status"] == "OK")
        & df["execution_time_sec"].notna()
        & (df["execution_time_sec"] > 0)
    ].copy()
    if k is not None:
        ok_df = ok_df[ok_df["k"] == k]
    if workers:
        ok_df = ok_df[(ok_df["engine"] == "duckdb") | ok_df["workers"].isin(workers)]
    if ok_df.empty:
        return pd.DataFrame(columns=out_cols)

    explicit = ok_df[ok_df["experiment_id"].astype(str).str.startswith("dataset_scaling_")]
    candidate = _add_engine_label(explicit if not explicit.empty else ok_df)

    grouped = (
        candidate.groupby(
            [
                "engine",
                "engine_label",
                "dataset_id",
                "dataset_size_uncompressed_bytes",
                "workers",
                "cores",
                "m",
                "partitions",
                "cluster_config",
            ],
            as_index=False,
            dropna=False,
        )
        .agg(
            median_time_sec=("execution_time_sec", "median"),
            min_time_sec=("execution_time_sec", "min"),
            max_time_sec=("execution_time_sec", "max"),
            repetitions=("execution_time_sec", "count"),
        )
    )

    if explicit.empty:
        # Fallback: pick a single homogeneous config per engine spanning >= 2 datasets.
        selected_parts: list[pd.DataFrame] = []
        cfg_cols = ["workers", "cores", "m", "partitions", "cluster_config"]
        for _, eng_grp in grouped.groupby("engine_label", dropna=False):
            best_grp: pd.DataFrame | None = None
            best_key: tuple[int, int, int, int] = (-1, -1, -1, -1)
            for _, cfg_grp in eng_grp.groupby(cfg_cols, dropna=False):
                n_datasets = int(cfg_grp["dataset_id"].nunique())
                if n_datasets < 2:
                    continue
                first = cfg_grp.iloc[0]
                score = (
                    n_datasets,
                    int(first["workers"]),
                    int(first["cores"]),
                    int(first["partitions"]),
                )
                if score > best_key:
                    best_key = score
                    best_grp = cfg_grp
            if best_grp is not None:
                selected_parts.append(best_grp)
        if not selected_parts:
            return pd.DataFrame(columns=out_cols)
        result = pd.concat(selected_parts, ignore_index=True)
    else:
        # Ensure at most one point per (engine_label, dataset_id) even if a suite has repeats/variants.
        result = (
            grouped.sort_values(
                ["engine_label", "dataset_id", "workers", "cores", "partitions"],
                ascending=[True, True, False, False, False],
            )
            .drop_duplicates(subset=["engine_label", "dataset_id"], keep="first")
            .reset_index(drop=True)
        )

    return result[out_cols].sort_values(
        ["engine_label", "dataset_size_uncompressed_bytes"]
    ).reset_index(drop=True)


def compute_weak_scaling(
    df: pd.DataFrame, *, k: int | None = None
) -> pd.DataFrame:
    """Compute weak scaling time and efficiency relative to the smallest worker count."""
    out_cols = [
        "engine",
        "engine_label",
        "k",
        "workers",
        "dataset_id",
        "dataset_size_uncompressed_bytes",
        "median_time_sec",
        "min_time_sec",
        "max_time_sec",
        "repetitions",
        "weak_efficiency",
    ]
    if df.empty:
        return pd.DataFrame(columns=out_cols)

    ok_df = df[
        (df["status"] == "OK")
        & (df["engine"] != "duckdb")
        & df["execution_time_sec"].notna()
        & (df["execution_time_sec"] > 0)
    ].copy()
    if k is not None:
        ok_df = ok_df[ok_df["k"] == k]
    if ok_df.empty:
        return pd.DataFrame(columns=out_cols)

    ok_df = _add_engine_label(ok_df)
    explicit = ok_df[ok_df["experiment_id"].astype(str).str.startswith("weak_scaling_")]
    if not explicit.empty:
        candidate = explicit
    else:
        # Fallback: keep (engine_label, k) groups where distinct datasets grow with workers.
        keep_parts: list[pd.DataFrame] = []
        for _, grp in ok_df.groupby(["engine_label", "k"], dropna=False):
            per_worker = (
                grp.groupby("workers", as_index=False)["dataset_size_uncompressed_bytes"]
                .median()
                .sort_values("workers")
            )
            n_datasets = grp["dataset_id"].nunique()
            sizes = per_worker["dataset_size_uncompressed_bytes"].tolist()
            if (
                len(per_worker) >= 2
                and n_datasets >= len(per_worker)
                and all(b > a for a, b in zip(sizes, sizes[1:]))
            ):
                keep_parts.append(grp)
        if not keep_parts:
            return pd.DataFrame(columns=out_cols)
        candidate = pd.concat(keep_parts, ignore_index=True)

    grouped = (
        candidate.groupby(
            [
                "engine",
                "engine_label",
                "k",
                "workers",
                "dataset_id",
                "dataset_size_uncompressed_bytes",
            ],
            as_index=False,
            dropna=False,
        )
        .agg(
            median_time_sec=("execution_time_sec", "median"),
            min_time_sec=("execution_time_sec", "min"),
            max_time_sec=("execution_time_sec", "max"),
            repetitions=("execution_time_sec", "count"),
        )
        .sort_values(["engine_label", "k", "workers"])
        .reset_index(drop=True)
    )

    base_times: dict[tuple[str, int], float] = {}
    for (eng_label, k_val), grp in grouped.groupby(["engine_label", "k"], dropna=False):
        first_row = grp.sort_values("workers").iloc[0]
        base_times[(str(eng_label), int(k_val))] = float(first_row["median_time_sec"])

    grouped["weak_efficiency"] = [
        base_times[(str(row["engine_label"]), int(row["k"]))] / float(row["median_time_sec"])
        for row in grouped.to_dict(orient="records")
    ]
    return grouped[out_cols]


def compute_load_balance_metrics(
    df: pd.DataFrame,
    stages_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Compute task skew ratio (max / median) for completed Spark experiments.

    When stages_df is supplied, compute skew from the dominant multi-task stage
    (excluding FastKmer's stage-0 JIT warmup stage when other stages exist) so
    auxiliary 1-task stages do not inflate the ratio.
    """
    if df.empty:
        return pd.DataFrame()

    spark_ok = df[(df["status"] == "OK") & (df["task_count"].fillna(0) > 0)].copy()
    if spark_ok.empty:
        return pd.DataFrame()

    spark_ok = _add_engine_label(spark_ok)
    median_ms = spark_ok["task_duration_median_ms"].astype(float)
    max_ms = spark_ok["task_duration_max_ms"].astype(float)
    spark_ok["skew_ratio"] = np.where(median_ms > 0, max_ms / median_ms, np.nan)

    if stages_df is not None and not stages_df.empty:
        stages_by_exp = {
            str(eid): grp for eid, grp in stages_df.groupby(stages_df["experiment_id"].astype(str))
        }
        updated_medians: list[float] = []
        updated_maxes: list[float] = []
        updated_skews: list[float] = []
        for row in spark_ok.to_dict(orient="records"):
            exp_stages = stages_by_exp.get(str(row["experiment_id"]))
            chosen = None
            if exp_stages is not None and not exp_stages.empty:
                multi = exp_stages[
                    (exp_stages["num_tasks"].fillna(0) > 1)
                    & (exp_stages["task_duration_median_ms"].fillna(0) > 0)
                ]
                if not multi.empty:
                    jit_val = row.get("jit_warmup_sec")
                    has_jit = (
                        str(row.get("engine")) == "fastkmer"
                        and jit_val is not None
                        and not pd.isna(jit_val)
                        and float(jit_val) > 0
                    )
                    if has_jit:
                        is_warmup = (
                            (multi["stage_id"] == 0)
                            & (multi["shuffle_read_bytes"].fillna(0) == 0)
                            & (multi["shuffle_write_bytes"].fillna(0) == 0)
                            & (multi["stage_name"].astype(str).str.startswith("count"))
                        )
                        non_warmup = multi[~is_warmup]
                        if not non_warmup.empty:
                            multi = non_warmup
                    chosen = multi.sort_values("duration_ms", ascending=False).iloc[0]

            if chosen is not None:
                st_med = float(chosen["task_duration_median_ms"])
                st_max = float(chosen["task_duration_max_ms"])
                updated_medians.append(st_med)
                updated_maxes.append(st_max)
                updated_skews.append(st_max / st_med if st_med > 0 else float(np.nan))
            else:
                updated_medians.append(float(row["task_duration_median_ms"]))
                updated_maxes.append(float(row["task_duration_max_ms"]))
                updated_skews.append(float(row["skew_ratio"]))

        spark_ok["task_duration_median_ms"] = updated_medians
        spark_ok["task_duration_max_ms"] = updated_maxes
        spark_ok["skew_ratio"] = updated_skews

    return spark_ok.sort_values(["dataset_id", "k", "workers", "engine_label"]).reset_index(
        drop=True
    )


def get_failed_experiments(df: pd.DataFrame) -> pd.DataFrame:
    """Return failed experiments (OOM, TIMEOUT, ERROR) sorted newest first."""
    if df.empty:
        return pd.DataFrame(columns=_FAILED_COLUMNS)

    failed = df[df["status"] != "OK"].copy()
    if failed.empty:
        return pd.DataFrame(columns=_FAILED_COLUMNS)

    failed = failed.sort_values(["run_timestamp", "experiment_id"], ascending=[False, True])
    return failed[_FAILED_COLUMNS].reset_index(drop=True)


# --- Genomic Analytics ---


def load_kmer_spectrum(
    storage_root: str | Path,
    *,
    dataset_id: str | None = None,
    k: int | None = None,
    sample_ids: list[str] | None = None,
) -> pd.DataFrame:
    """Load kmer_spectrum.parquet with optional dataset, k, and sample filters."""
    clauses: list[str] = []
    params: list[object] = []
    if dataset_id is not None:
        clauses.append("dataset_id = ?")
        params.append(dataset_id)
    if k is not None:
        clauses.append("k = ?")
        params.append(int(k))
    if sample_ids:
        placeholders = ", ".join("?" for _ in sample_ids)
        clauses.append(f"sample_id IN ({placeholders})")
        params.extend(sample_ids)

    return _read_parquet_or_empty(
        kmer_spectrum_path(storage_root),
        "kmer_spectrum",
        where_sql=" AND ".join(clauses),
        params=params,
        order_by="sample_id ASC, frequency ASC",
    )


def load_quality_reports(
    storage_root: str | Path,
    *,
    sample_ids: list[str] | None = None,
    dataset_id: str | None = None,
) -> pd.DataFrame:
    """Load processed/quality_reports/ with optional sample_id and dataset_id filtering."""
    clauses: list[str] = []
    params: list[object] = []
    if sample_ids:
        placeholders = ", ".join("?" for _ in sample_ids)
        clauses.append(f"sample_id IN ({placeholders})")
        params.extend(sample_ids)

    if dataset_id is not None:
        manifest_file = dataset_manifest_path(storage_root, dataset_id)
        if not is_remote_uri(manifest_file) and Path(manifest_file).is_file():
            manifest = load_dataset_manifest(manifest_file)
            run_ids = list(manifest.get("run_ids") or [])
            if not run_ids:
                return _empty_df_from_schema("quality_reports")
            placeholders = ", ".join("?" for _ in run_ids)
            clauses.append(f"run_id IN ({placeholders})")
            params.extend(run_ids)

    return _read_parquet_or_empty(
        quality_reports_dir(storage_root),
        "quality_reports",
        where_sql=" AND ".join(clauses),
        params=params,
        order_by="sample_id ASC, run_id ASC",
    )


def parse_read_length_histogram(quality_df: pd.DataFrame) -> pd.DataFrame:
    """Expand length_histogram_json rows into (sample_id, read_length, read_count)."""
    out_cols = ["sample_id", "read_length", "read_count"]
    if quality_df.empty or "length_histogram_json" not in quality_df.columns:
        return pd.DataFrame(columns=out_cols)

    records: list[dict] = []
    for row in quality_df.to_dict(orient="records"):
        raw = row.get("length_histogram_json")
        if not isinstance(raw, str) or not raw.strip():
            continue
        try:
            hist = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if not isinstance(hist, dict):
            continue
        sample_id = str(row.get("sample_id", ""))
        for length_str, count in hist.items():
            try:
                read_length = int(length_str)
                read_count = int(count)
            except (TypeError, ValueError):
                continue
            records.append(
                {
                    "sample_id": sample_id,
                    "read_length": read_length,
                    "read_count": read_count,
                }
            )

    if not records:
        return pd.DataFrame(columns=out_cols)

    hist_df = (
        pd.DataFrame(records)
        .groupby(["sample_id", "read_length"], as_index=False)["read_count"]
        .sum()
        .sort_values(["sample_id", "read_length"])
        .reset_index(drop=True)
    )
    return hist_df[out_cols]


def search_kmer(
    storage_root: str | Path,
    query_kmer: str,
    *,
    dataset_id: str,
    k: int,
    sample_ids: list[str] | None = None,
) -> dict:
    """Search a canonicalized k-mer across sample_counts or top_kmers_json fallback."""
    cleaned = (query_kmer or "").strip()
    empty_results = pd.DataFrame(columns=_SEARCH_RESULT_COLUMNS)
    if not cleaned:
        return {
            "valid": False,
            "error": "Enter a DNA k-mer sequence.",
            "input_kmer": "",
            "canonical_kmer": "",
            "source": "none",
            "found": False,
            "results": empty_results,
        }
    if len(cleaned) != int(k):
        return {
            "valid": False,
            "error": f"Expected k-mer of length {k}, got {len(cleaned)}.",
            "input_kmer": cleaned.upper(),
            "canonical_kmer": "",
            "source": "none",
            "found": False,
            "results": empty_results,
        }
    try:
        canonical = canonical_kmer(cleaned)
    except ValueError:
        return {
            "valid": False,
            "error": "K-mer must contain only A, C, G, T characters.",
            "input_kmer": cleaned.upper(),
            "canonical_kmer": "",
            "source": "none",
            "found": False,
            "results": empty_results,
        }

    comparison_df = load_sample_comparison(storage_root, dataset_id=dataset_id, k=k)
    if sample_ids is not None:
        comparison_df = comparison_df[comparison_df["sample_id"].isin(sample_ids)]
    if comparison_df.empty:
        return {
            "valid": True,
            "error": "",
            "input_kmer": cleaned.upper(),
            "canonical_kmer": canonical,
            "source": "none",
            "found": False,
            "results": empty_results,
        }

    sample_globs: dict[str, str | None] = {
        str(row["sample_id"]): _parquet_glob_if_present(
            sample_counts_dir(storage_root, dataset_id, int(k), str(row["sample_id"]))
        )
        for row in comparison_df.to_dict(orient="records")
    }
    present_globs = [glob for glob in sample_globs.values() if glob is not None]
    records: list[dict] = []
    if present_globs:
        source = "sample_counts"
        counts_by_sample: dict[str, int] = {}
        con = duckdb.connect()
        try:
            rows = con.execute(
                "SELECT sample_id, CAST(COALESCE(SUM(count), 0) AS BIGINT) AS cnt "
                "FROM read_parquet(?, hive_partitioning=true) "
                "WHERE kmer = ? "
                "GROUP BY sample_id",
                [present_globs, canonical],
            ).fetchall()
            counts_by_sample = {str(sid): int(cnt) for sid, cnt in rows}
        finally:
            con.close()

        for row in comparison_df.to_dict(orient="records"):
            sid = str(row["sample_id"])
            count = counts_by_sample.get(sid, 0)
            total_kmers = int(row.get("total_kmers") or 0)
            rel_freq = float(count / total_kmers) if total_kmers > 0 else 0.0
            ocean_raw = row.get("ocean")
            ocean = (
                str(ocean_raw).strip()
                if ocean_raw is not None and not pd.isna(ocean_raw) and str(ocean_raw).strip()
                else "Unknown"
            )
            records.append(
                {
                    "sample_id": sid,
                    "ocean": ocean,
                    "depth": row.get("depth"),
                    "temperature": row.get("temperature"),
                    "count": count,
                    "total_kmers": total_kmers,
                    "relative_frequency": rel_freq,
                }
            )
    else:
        source = "top_kmers_fallback"
        for row in comparison_df.to_dict(orient="records"):
            sid = str(row["sample_id"])
            count = 0
            raw_json = row.get("top_kmers_json")
            if isinstance(raw_json, str) and raw_json.strip():
                try:
                    for item in json.loads(raw_json):
                        if isinstance(item, dict) and item.get("kmer") == canonical:
                            count = int(item["count"])
                            break
                except (json.JSONDecodeError, TypeError, ValueError):
                    count = 0
            total_kmers = int(row.get("total_kmers") or 0)
            rel_freq = float(count / total_kmers) if total_kmers > 0 else 0.0
            ocean_raw = row.get("ocean")
            ocean = (
                str(ocean_raw).strip()
                if ocean_raw is not None and not pd.isna(ocean_raw) and str(ocean_raw).strip()
                else "Unknown"
            )
            records.append(
                {
                    "sample_id": sid,
                    "ocean": ocean,
                    "depth": row.get("depth"),
                    "temperature": row.get("temperature"),
                    "count": count,
                    "total_kmers": total_kmers,
                    "relative_frequency": rel_freq,
                }
            )

    results_df = (
        pd.DataFrame(records, columns=_SEARCH_RESULT_COLUMNS)
        .sort_values(["relative_frequency", "count", "sample_id"], ascending=[False, False, True])
        .reset_index(drop=True)
    )
    return {
        "valid": True,
        "error": "",
        "input_kmer": cleaned.upper(),
        "canonical_kmer": canonical,
        "source": source,
        "found": bool((results_df["count"] > 0).any()),
        "results": results_df,
    }


def get_storage_overview(storage_root: str | Path) -> dict:
    """Return lightweight table availability counters for the home overview page."""
    exp_df = load_experiments(storage_root)
    stages_df = load_stages(storage_root)
    comp_df = load_sample_comparison(storage_root)
    qc_df = load_quality_reports(storage_root)
    samples_df = _read_parquet_or_empty(processed_samples_dir(storage_root), "samples")

    experiments_total = int(len(exp_df))
    experiments_ok = int((exp_df["status"] == "OK").sum()) if not exp_df.empty else 0
    experiments_failed = experiments_total - experiments_ok
    genomic_datasets = (
        sorted(comp_df["dataset_id"].dropna().astype(str).unique().tolist())
        if not comp_df.empty
        else []
    )
    genomic_k_values = (
        sorted(int(v) for v in comp_df["k"].dropna().unique().tolist())
        if not comp_df.empty
        else []
    )
    return {
        "storage_root": str(storage_root),
        "experiments_total": experiments_total,
        "experiments_ok": experiments_ok,
        "experiments_failed": experiments_failed,
        "stages_count": int(len(stages_df)),
        "sample_summary_rows": int(len(comp_df)),
        "genomic_datasets": genomic_datasets,
        "genomic_k_values": genomic_k_values,
        "samples_count": int(len(samples_df)),
        "quality_runs_count": int(len(qc_df)),
    }
