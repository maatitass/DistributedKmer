"""Per-sample k-mer counting and genomic statistics pipeline (MASTER_PLAN.md §4.2–4.3)."""

import argparse
import importlib
import json
import os
from pathlib import Path
import shutil

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from src.common.config import load_config
from src.common.datasets import (
    load_dataset_manifest,
    resolve_sequence_paths,
    validate_dataset_manifest,
)
from src.common.kmer_utils import _validate_k
from src.common.paths import (
    dataset_manifest_path,
    ensure_local_dir,
    is_remote_uri,
    join_storage_path,
    kmer_spectrum_path,
    processed_runs_dir,
    sample_counts_dir,
    sample_summary_path,
)
from src.common.schemas import get_schema
from src.common.spark import build_spark_session

SPARK_ENGINES = frozenset({"fastkmer", "spark_sql", "spark_rdd"})
ENGINE_ENTRYPOINTS: dict[str, tuple[str, str]] = {
    "fastkmer": ("src.fastkmer.pipeline", "run_kmer_count"),
    "spark_sql": ("src.spark_sql.engine", "run_kmer_count"),
    "spark_rdd": ("src.spark_rdd.engine", "run_kmer_count"),
    "duckdb": ("src.duckdb_engine.engine", "run_kmer_count"),
}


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


def _read_run_to_sample_map(storage_root: str | Path) -> dict[str, str]:
    """Load run_id -> sample_id mapping from processed/runs/."""
    runs_dir = processed_runs_dir(storage_root)
    if not is_remote_uri(runs_dir):
        local_dir = Path(runs_dir)
        if not local_dir.exists() or not any(local_dir.glob("*.parquet")):
            raise FileNotFoundError(
                f"Runs metadata Parquet not found at '{runs_dir}'."
            )

    table = pq.read_table(str(runs_dir), columns=["run_id", "sample_id"])
    rows = table.to_pylist()
    return {str(row["run_id"]): str(row["sample_id"]) for row in rows}


def group_sequence_paths_by_sample(
    manifest: dict, storage_root: str | Path
) -> dict[str, list[str]]:
    """Group a dataset manifest's resolved sequence paths by sample_id."""
    validate_dataset_manifest(manifest)
    run_to_sample = _read_run_to_sample_map(storage_root)

    run_ids = list(manifest["run_ids"])
    missing_runs = [rid for rid in run_ids if rid not in run_to_sample]
    if missing_runs:
        raise ValueError(
            f"Run ID(s) not found in processed/runs: {missing_runs}"
        )

    resolved_paths = resolve_sequence_paths(manifest, storage_root)
    by_marker: dict[str, str] = {}
    for seq_path in resolved_paths:
        tail = seq_path.rstrip("/").rsplit("/", 1)[-1]
        if tail.startswith("run_id="):
            by_marker[tail.removeprefix("run_id=")] = seq_path

    same_length = len(run_ids) == len(resolved_paths)
    grouped: dict[str, list[str]] = {}
    for idx, run_id in enumerate(run_ids):
        seq_path = by_marker.get(run_id)
        if seq_path is None and same_length:
            seq_path = resolved_paths[idx]
        if seq_path is None:
            raise ValueError(
                f"Could not match sequence_path for run_id '{run_id}' in dataset "
                f"'{manifest['dataset_id']}'."
            )
        sample_id = run_to_sample[run_id]
        grouped.setdefault(sample_id, []).append(seq_path)

    return dict(sorted(grouped.items()))


def _compute_sample_stats_duckdb(
    con: duckdb.DuckDBPyConnection,
    sample_counts_path: str,
    *,
    dataset_id: str,
    k: int,
    sample_id: str,
    top_n: int,
) -> tuple[dict, list[dict]]:
    """Aggregate summary KPIs and k-mer spectrum for one sample via DuckDB SQL."""
    parquet_glob = _parquet_glob_if_present(sample_counts_path)
    empty_summary = {
        "dataset_id": dataset_id,
        "k": int(k),
        "sample_id": sample_id,
        "total_kmers": 0,
        "distinct_kmers": 0,
        "singleton_kmers": 0,
        "singleton_ratio": 0.0,
        "top_kmers_json": "[]",
    }
    if parquet_glob is None:
        return empty_summary, []

    total_kmers, distinct_kmers, singleton_kmers = con.execute(
        """
        SELECT
            CAST(COALESCE(SUM(count), 0) AS BIGINT) AS total_kmers,
            CAST(COUNT(*) AS BIGINT) AS distinct_kmers,
            CAST(COALESCE(SUM(CASE WHEN count = 1 THEN 1 ELSE 0 END), 0) AS BIGINT) AS singleton_kmers
        FROM read_parquet(?)
        """,
        [parquet_glob],
    ).fetchone()

    total_kmers = int(total_kmers)
    distinct_kmers = int(distinct_kmers)
    singleton_kmers = int(singleton_kmers)
    if distinct_kmers == 0:
        return empty_summary, []

    singleton_ratio = float(singleton_kmers / distinct_kmers)
    top_rows = con.execute(
        """
        SELECT kmer, CAST(count AS BIGINT) AS count
        FROM read_parquet(?)
        ORDER BY count DESC, kmer ASC
        LIMIT ?
        """,
        [parquet_glob, int(top_n)],
    ).fetchall()
    top_kmers_json = json.dumps(
        [{"kmer": str(kmer), "count": int(count)} for kmer, count in top_rows]
    )

    spec_rows_raw = con.execute(
        """
        SELECT
            CAST(count AS BIGINT) AS frequency,
            CAST(COUNT(*) AS BIGINT) AS num_distinct_kmers
        FROM read_parquet(?)
        GROUP BY count
        ORDER BY frequency ASC
        """,
        [parquet_glob],
    ).fetchall()
    spectrum_rows = [
        {
            "dataset_id": dataset_id,
            "k": int(k),
            "sample_id": sample_id,
            "frequency": int(frequency),
            "num_distinct_kmers": int(num_distinct),
        }
        for frequency, num_distinct in spec_rows_raw
    ]

    summary_row = {
        "dataset_id": dataset_id,
        "k": int(k),
        "sample_id": sample_id,
        "total_kmers": total_kmers,
        "distinct_kmers": distinct_kmers,
        "singleton_kmers": singleton_kmers,
        "singleton_ratio": singleton_ratio,
        "top_kmers_json": top_kmers_json,
    }
    return summary_row, spectrum_rows


def _upsert_genomic_table(
    path: str | Path,
    rows: list[dict],
    table_name: str,
    *,
    dataset_id: str,
    k: int,
) -> Path:
    """Atomically replace rows for (dataset_id, k) while preserving other runs."""
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    schema = get_schema(table_name)

    kept_rows: list[dict] = []
    if out_path.is_file():
        existing = pq.read_table(out_path).to_pylist()
        kept_rows = [
            row
            for row in existing
            if (row["dataset_id"], int(row["k"])) != (dataset_id, int(k))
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


def _validate_positive_int(value: int, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer, got {value!r}.")
    return value


def _build_duckdb_con(runtime_cfg: dict) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    duck_cfg = runtime_cfg.get("duckdb") or {}
    threads = duck_cfg.get("threads")
    if threads is not None:
        con.execute(f"SET threads = {int(threads)}")
    memory_limit = duck_cfg.get("memory_limit")
    if memory_limit:
        escaped = str(memory_limit).strip().replace("'", "''")
        con.execute(f"SET memory_limit = '{escaped}'")
    return con


def run_genomic_analytics(
    dataset_id: str,
    k: int = 21,
    *,
    engine: str = "fastkmer",
    top_n: int = 100,
    partitions: int | None = None,
    config_path: str | Path | None = None,
    storage_root: str | Path | None = None,
    cleanup_sample_counts: bool = False,
    spark=None,
    engine_fn=None,
    **engine_kwargs,
) -> dict:
    """Compute per-sample k-mer counts, sample_summary, and kmer_spectrum tables."""
    _validate_k(k)
    _validate_positive_int(top_n, "top_n")
    if not isinstance(dataset_id, str) or not dataset_id.strip():
        raise ValueError("dataset_id must be a non-empty string.")

    runtime_cfg = dict(load_config(config_path))
    if storage_root is not None:
        runtime_cfg["storage_root"] = str(storage_root)
    effective_root = runtime_cfg["storage_root"]

    manifest = load_dataset_manifest(dataset_manifest_path(effective_root, dataset_id))
    sample_to_paths = group_sequence_paths_by_sample(manifest, effective_root)
    callable_engine = engine_fn if engine_fn is not None else load_engine_fn(engine)

    owns_spark = engine_fn is None and spark is None and engine in SPARK_ENGINES
    active_spark = spark
    if owns_spark:
        active_spark = build_spark_session(
            f"genomic-analytics-{dataset_id}-k{k}",
            runtime_cfg,
            partitions=partitions,
        )

    sample_out_dirs: list[tuple[str, str]] = []
    try:
        duck_cfg = runtime_cfg.get("duckdb") or {}
        for idx, (sample_id, sample_paths) in enumerate(sample_to_paths.items()):
            out_dir = sample_counts_dir(effective_root, dataset_id, k, sample_id)
            if not is_remote_uri(out_dir):
                ensure_local_dir(Path(out_dir).parent)

            call_kwargs = dict(engine_kwargs)
            if engine == "fastkmer":
                call_kwargs.setdefault("warmup_jit", idx == 0)
            elif engine == "duckdb":
                if duck_cfg.get("threads") is not None:
                    call_kwargs.setdefault("threads", int(duck_cfg["threads"]))
                if duck_cfg.get("memory_limit"):
                    call_kwargs.setdefault("memory_limit", str(duck_cfg["memory_limit"]))

            callable_engine(
                sample_paths,
                k,
                out_dir,
                spark=active_spark,
                partitions=partitions,
                **call_kwargs,
            )
            sample_out_dirs.append((sample_id, out_dir))
    finally:
        if owns_spark and active_spark is not None:
            active_spark.stop()

    summary_rows: list[dict] = []
    spectrum_rows: list[dict] = []
    con = _build_duckdb_con(runtime_cfg)
    try:
        for sample_id, out_dir in sample_out_dirs:
            summary_row, sample_spectrum = _compute_sample_stats_duckdb(
                con,
                out_dir,
                dataset_id=dataset_id,
                k=k,
                sample_id=sample_id,
                top_n=top_n,
            )
            summary_rows.append(summary_row)
            spectrum_rows.extend(sample_spectrum)
    finally:
        con.close()

    summary_out = _upsert_genomic_table(
        sample_summary_path(effective_root),
        summary_rows,
        "sample_summary",
        dataset_id=dataset_id,
        k=k,
    )
    spectrum_out = _upsert_genomic_table(
        kmer_spectrum_path(effective_root),
        spectrum_rows,
        "kmer_spectrum",
        dataset_id=dataset_id,
        k=k,
    )

    if cleanup_sample_counts:
        # shortcut: local POSIX cleanup only, extend for abfss:// if direct Blob storage is used without blobfuse2
        for _, out_dir in sample_out_dirs:
            if not is_remote_uri(out_dir):
                shutil.rmtree(out_dir, ignore_errors=True)

    return {
        "dataset_id": dataset_id,
        "k": int(k),
        "engine": engine,
        "samples_processed": len(summary_rows),
        "sample_summary_path": str(summary_out),
        "kmer_spectrum_path": str(spectrum_out),
        "summary_rows": summary_rows,
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compute per-sample k-mer counts, summary KPIs, and spectra."
    )
    parser.add_argument("--dataset", required=True, help="Dataset ID from processed/datasets/.")
    parser.add_argument("--k", type=int, default=21, help="K-mer length (default: 21).")
    parser.add_argument(
        "--engine",
        choices=sorted(ENGINE_ENTRYPOINTS),
        default="fastkmer",
        help="Counting engine to invoke per sample (default: fastkmer).",
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=100,
        help="Number of top k-mers stored per sample in sample_summary (default: 100).",
    )
    parser.add_argument("--partitions", type=int, default=None, help="Spark partitions override.")
    parser.add_argument("--config", default=None, help="Runtime YAML config path.")
    parser.add_argument("--storage-root", default=None, help="Override storage_root from config.")
    parser.add_argument(
        "--cleanup-sample-counts",
        action="store_true",
        help="Delete per-sample Parquet count directories after summary/spectrum upsert.",
    )
    parser.add_argument("--m", type=int, default=None, help="FastKmer signature length.")
    parser.add_argument(
        "--partitioning",
        choices=["lpt", "hash"],
        default="lpt",
        help="FastKmer partitioning mode (default: lpt).",
    )
    parser.add_argument(
        "--no-numba",
        action="store_true",
        help="Disable Numba JIT for FastKmer.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    engine_kwargs: dict = {}
    if args.engine == "fastkmer":
        engine_kwargs["partitioning"] = args.partitioning
        engine_kwargs["use_numba"] = not args.no_numba
        if args.m is not None:
            engine_kwargs["m"] = args.m

    result = run_genomic_analytics(
        args.dataset,
        k=args.k,
        engine=args.engine,
        top_n=args.top_n,
        partitions=args.partitions,
        config_path=args.config,
        storage_root=args.storage_root,
        cleanup_sample_counts=args.cleanup_sample_counts,
        **engine_kwargs,
    )

    total_kmers = 0
    for row in result["summary_rows"]:
        total_kmers += row["total_kmers"]
        print(
            f"{row['sample_id']}: total={row['total_kmers']} "
            f"distinct={row['distinct_kmers']} "
            f"singletons={row['singleton_kmers']} ({row['singleton_ratio']:.2%})"
        )
    print(
        f"Done dataset={result['dataset_id']} k={result['k']} engine={result['engine']} "
        f"samples={result['samples_processed']} total_kmers={total_kmers}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
