"""Descriptive cross-sample k-mer comparison helpers joined with sample metadata."""

import json
from pathlib import Path

import duckdb
import pandas as pd

from src.common.paths import (
    is_remote_uri,
    join_storage_path,
    processed_samples_dir,
    sample_summary_path,
)

_COMPARISON_COLUMNS = [
    "dataset_id",
    "k",
    "sample_id",
    "total_kmers",
    "distinct_kmers",
    "singleton_kmers",
    "singleton_ratio",
    "top_kmers_json",
    "ocean",
    "latitude",
    "longitude",
    "depth",
    "temperature",
    "collection_date",
    "distinct_ratio",
]
_TOP_KMERS_COLUMNS = [
    "dataset_id",
    "k",
    "sample_id",
    "ocean",
    "rank",
    "kmer",
    "count",
    "relative_frequency",
]
_MATRIX_COLUMNS = ["kmer", "sample_id", "ocean", "count", "relative_frequency"]
_OCEAN_COLUMNS = [
    "ocean",
    "num_samples",
    "total_kmers_sum",
    "mean_distinct_kmers",
    "mean_singleton_ratio",
    "mean_depth",
    "mean_temperature",
]


def _parquet_glob_if_present(path: str | Path) -> str | None:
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


def _safe_parse_top_kmers(raw_json: object) -> list[dict]:
    if not isinstance(raw_json, str) or not raw_json.strip():
        return []
    try:
        parsed = json.loads(raw_json)
    except json.JSONDecodeError:
        return []
    if not isinstance(parsed, list):
        return []
    return [
        item for item in parsed if isinstance(item, dict) and "kmer" in item and "count" in item
    ]


def _normalize_ocean_label(value: object) -> str:
    if value is None or pd.isna(value):
        return "Unknown"
    text = str(value).strip()
    return text if text else "Unknown"


def load_sample_comparison(
    storage_root: str | Path,
    *,
    dataset_id: str | None = None,
    k: int | None = None,
) -> pd.DataFrame:
    """Join sample_summary.parquet with processed/samples/ metadata via DuckDB."""
    summary_glob = _parquet_glob_if_present(sample_summary_path(storage_root))
    if summary_glob is None:
        return pd.DataFrame(columns=_COMPARISON_COLUMNS)

    samples_glob = _parquet_glob_if_present(processed_samples_dir(storage_root))
    clauses: list[str] = []
    params: list[object] = [summary_glob]
    if samples_glob is not None:
        params.append(samples_glob)
        select_sql = """
            SELECT
                s.dataset_id,
                s.k,
                s.sample_id,
                s.total_kmers,
                s.distinct_kmers,
                s.singleton_kmers,
                s.singleton_ratio,
                s.top_kmers_json,
                m.ocean,
                m.latitude,
                m.longitude,
                m.depth,
                m.temperature,
                m.collection_date
            FROM read_parquet(?) AS s
            LEFT JOIN read_parquet(?) AS m ON s.sample_id = m.sample_id
        """
    else:
        select_sql = """
            SELECT
                s.dataset_id,
                s.k,
                s.sample_id,
                s.total_kmers,
                s.distinct_kmers,
                s.singleton_kmers,
                s.singleton_ratio,
                s.top_kmers_json,
                CAST(NULL AS VARCHAR) AS ocean,
                CAST(NULL AS DOUBLE) AS latitude,
                CAST(NULL AS DOUBLE) AS longitude,
                CAST(NULL AS DOUBLE) AS depth,
                CAST(NULL AS DOUBLE) AS temperature,
                CAST(NULL AS VARCHAR) AS collection_date
            FROM read_parquet(?) AS s
        """

    if dataset_id is not None:
        clauses.append("s.dataset_id = ?")
        params.append(dataset_id)
    if k is not None:
        clauses.append("s.k = ?")
        params.append(int(k))
    if clauses:
        select_sql += " WHERE " + " AND ".join(clauses)
    select_sql += " ORDER BY s.dataset_id, s.k, s.sample_id"

    con = duckdb.connect()
    try:
        df = con.execute(select_sql, params).fetchdf()
    finally:
        con.close()

    if df.empty:
        return pd.DataFrame(columns=_COMPARISON_COLUMNS)

    total = df["total_kmers"].astype(float)
    distinct = df["distinct_kmers"].astype(float)
    df["distinct_ratio"] = (distinct / total).where(total > 0, 0.0)
    return df[_COMPARISON_COLUMNS]


def build_top_kmers_table(summary_df: pd.DataFrame, *, top_n: int = 20) -> pd.DataFrame:
    """Expand top_kmers_json into a tidy table with relative frequencies per sample."""
    if summary_df.empty or top_n < 1:
        return pd.DataFrame(columns=_TOP_KMERS_COLUMNS)

    records: list[dict] = []
    for row in summary_df.to_dict(orient="records"):
        total_kmers = int(row.get("total_kmers") or 0)
        ocean = _normalize_ocean_label(row.get("ocean"))
        top_items = _safe_parse_top_kmers(row.get("top_kmers_json"))[:top_n]
        for rank, item in enumerate(top_items, start=1):
            count = int(item["count"])
            rel_freq = float(count / total_kmers) if total_kmers > 0 else 0.0
            records.append(
                {
                    "dataset_id": row["dataset_id"],
                    "k": int(row["k"]),
                    "sample_id": row["sample_id"],
                    "ocean": ocean,
                    "rank": rank,
                    "kmer": str(item["kmer"]),
                    "count": count,
                    "relative_frequency": rel_freq,
                }
            )

    if not records:
        return pd.DataFrame(columns=_TOP_KMERS_COLUMNS)
    return pd.DataFrame(records, columns=_TOP_KMERS_COLUMNS)


def compare_top_kmers_matrix(
    summary_df: pd.DataFrame,
    *,
    top_n: int = 15,
    rank_by: str = "relative_frequency",
) -> pd.DataFrame:
    """Select top_n k-mers across samples and fill a full (kmer, sample) grid."""
    if rank_by not in ("relative_frequency", "count"):
        raise ValueError(
            f"Unsupported rank_by={rank_by!r}; expected 'relative_frequency' or 'count'."
        )
    if summary_df.empty or top_n < 1:
        return pd.DataFrame(columns=_MATRIX_COLUMNS)

    expanded = build_top_kmers_table(summary_df, top_n=10_000)
    if expanded.empty:
        return pd.DataFrame(columns=_MATRIX_COLUMNS)

    sample_ids = list(dict.fromkeys(summary_df["sample_id"].astype(str)))
    sample_oceans = {
        str(row["sample_id"]): _normalize_ocean_label(row.get("ocean"))
        for row in summary_df.to_dict(orient="records")
    }
    num_samples = len(sample_ids)

    # Average relative frequency over all selected samples (absent k-mers contribute 0.0)
    # when ranking by relative frequency; sum raw counts when ranking by raw count.
    lookup: dict[tuple[str, str], tuple[int, float]] = {}
    freq_sums: dict[str, float] = {}
    count_sums: dict[str, int] = {}
    for row in expanded.to_dict(orient="records"):
        key = (str(row["kmer"]), str(row["sample_id"]))
        count = int(row["count"])
        rel_freq = float(row["relative_frequency"])
        lookup[key] = (count, rel_freq)
        freq_sums[key[0]] = freq_sums.get(key[0], 0.0) + rel_freq
        count_sums[key[0]] = count_sums.get(key[0], 0) + count

    if rank_by == "count":
        selected_kmers = sorted(
            count_sums.keys(),
            key=lambda km: (-count_sums[km], km),
        )[:top_n]
    else:
        selected_kmers = sorted(
            freq_sums.keys(),
            key=lambda km: (-(freq_sums[km] / num_samples), km),
        )[:top_n]

    records: list[dict] = []
    for kmer in selected_kmers:
        for sample_id in sample_ids:
            count, rel_freq = lookup.get((kmer, sample_id), (0, 0.0))
            records.append(
                {
                    "kmer": kmer,
                    "sample_id": sample_id,
                    "ocean": sample_oceans[sample_id],
                    "count": count,
                    "relative_frequency": rel_freq,
                }
            )
    return pd.DataFrame(records, columns=_MATRIX_COLUMNS)


def summarize_by_ocean(comparison_df: pd.DataFrame) -> pd.DataFrame:
    """Compute simple descriptive statistics grouped by ocean region."""
    if comparison_df.empty:
        return pd.DataFrame(columns=_OCEAN_COLUMNS)

    working = comparison_df.copy()
    working["ocean"] = working["ocean"].apply(_normalize_ocean_label)
    grouped = (
        working.groupby("ocean", as_index=False, dropna=False)
        .agg(
            num_samples=("sample_id", "count"),
            total_kmers_sum=("total_kmers", "sum"),
            mean_distinct_kmers=("distinct_kmers", "mean"),
            mean_singleton_ratio=("singleton_ratio", "mean"),
            mean_depth=("depth", "mean"),
            mean_temperature=("temperature", "mean"),
        )
        .sort_values(["total_kmers_sum", "ocean"], ascending=[False, True])
        .reset_index(drop=True)
    )
    return grouped[_OCEAN_COLUMNS]
