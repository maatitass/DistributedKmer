"""Centralized DuckDB SQL implementation of global canonical k-mer counting."""

from pathlib import Path
import shutil

import duckdb

from src.common.kmer_utils import _validate_k
from src.common.paths import is_remote_uri


def _validate_inputs(
    sequence_paths: list[str],
    k: int,
    output_path: str | Path,
    partitions: int | None,
    threads: int | None,
    memory_limit: str | None,
) -> None:
    if not sequence_paths or not all(
        isinstance(path, str) and path.strip() for path in sequence_paths
    ):
        raise ValueError("sequence_paths must be a non-empty list of non-empty strings.")
    _validate_k(k)
    if not output_path or not str(output_path).strip():
        raise ValueError("output_path must be a non-empty string or Path.")
    if partitions is not None and (
        isinstance(partitions, bool) or not isinstance(partitions, int) or partitions < 1
    ):
        raise ValueError(f"partitions must be a positive integer, got {partitions!r}.")
    if threads is not None and (
        isinstance(threads, bool) or not isinstance(threads, int) or threads < 1
    ):
        raise ValueError(f"threads must be a positive integer, got {threads!r}.")
    if memory_limit is not None and (
        not isinstance(memory_limit, str) or not memory_limit.strip()
    ):
        raise ValueError(f"memory_limit must be a non-empty string, got {memory_limit!r}.")


def _expand_parquet_inputs(sequence_paths: list[str]) -> list[str]:
    """Expand local directories and remote prefixes to DuckDB-readable Parquet globs."""
    expanded: list[str] = []
    for raw in sequence_paths:
        if is_remote_uri(raw):
            if raw.endswith(".parquet") or "*" in raw or "?" in raw:
                expanded.append(raw)
            else:
                expanded.append(raw.rstrip("/") + "/*.parquet")
            continue

        if "*" in raw or "?" in raw:
            expanded.append(raw.replace("\\", "/"))
            continue

        path = Path(raw)
        if path.is_dir():
            expanded.append((path / "*.parquet").as_posix())
        elif path.is_file():
            expanded.append(path.as_posix())
        else:
            raise FileNotFoundError(f"Input sequence path not found: {raw}")
    return expanded


def _prepare_output_file(output_path: str | Path) -> str:
    """Prepare overwrite target matching Spark directory overwrite semantics."""
    out_str = str(output_path)
    if is_remote_uri(out_str):
        return out_str if out_str.endswith(".parquet") else out_str.rstrip("/") + "/part-0.parquet"

    out_path = Path(out_str)
    if out_path.suffix == ".parquet":
        out_path.parent.mkdir(parents=True, exist_ok=True)
        if out_path.exists():
            out_path.unlink()
        return out_path.as_posix()

    if out_path.exists():
        shutil.rmtree(out_path)
    out_path.mkdir(parents=True, exist_ok=True)
    return (out_path / "part-0.parquet").as_posix()


def run_kmer_count(
    sequence_paths: list[str],
    k: int,
    output_path: str,
    *,
    spark=None,
    partitions: int | None = None,
    threads: int | None = None,
    memory_limit: str | None = None,
    **engine_kwargs,
) -> dict:
    """Compute global canonical k-mer counts using native DuckDB SQL.

    Writes Parquet output with schema (kmer: string, count: int64) to output_path
    and returns the shared engine summary dictionary (MASTER_PLAN.md §4.3).
    """
    _validate_inputs(sequence_paths, k, output_path, partitions, threads, memory_limit)
    parquet_inputs = _expand_parquet_inputs(sequence_paths)
    out_file = _prepare_output_file(output_path)
    escaped_out = out_file.replace("'", "''")

    query = """
    WITH segments AS (
        SELECT unnest(regexp_split_to_array(upper(coalesce(sequence, '')), '[^ACGT]+')) AS seg
        FROM read_parquet(?)
    ),
    raw_kmers AS (
        SELECT substring(seg, pos, ?) AS kmer
        FROM segments,
             LATERAL (SELECT unnest(generate_series(1, length(seg) - ? + 1)) AS pos)
        WHERE length(seg) >= ?
    )
    SELECT
        least(kmer, reverse(translate(kmer, 'ACGT', 'TGCA'))) AS kmer,
        CAST(COUNT(*) AS BIGINT) AS count
    FROM raw_kmers
    GROUP BY 1
    """

    con = duckdb.connect()
    try:
        if threads is not None:
            con.execute(f"SET threads = {threads}")
        if memory_limit is not None:
            escaped_mem = memory_limit.strip().replace("'", "''")
            con.execute(f"SET memory_limit = '{escaped_mem}'")

        con.execute(
            f"COPY ({query}) TO '{escaped_out}' (FORMAT PARQUET)",
            [parquet_inputs, k, k, k],
        )
        total_kmers, distinct_kmers = con.execute(
            f"SELECT COALESCE(SUM(count), 0), COUNT(*) FROM read_parquet('{escaped_out}')"
        ).fetchone()
    finally:
        con.close()

    return {
        "total_kmers": int(total_kmers),
        "distinct_kmers": int(distinct_kmers),
        "output_path": str(output_path),
        "spark_app_id": None,
        "extra_timings": {},
    }
