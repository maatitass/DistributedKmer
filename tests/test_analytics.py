"""Unit tests for Phase 6 genomic analytics and sample comparison helpers."""

import json
from pathlib import Path
import shutil

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from analytics.genomic_statistics import (
    group_sequence_paths_by_sample,
    load_engine_fn,
    run_genomic_analytics,
)
from analytics.sample_comparison import (
    build_top_kmers_table,
    compare_top_kmers_matrix,
    load_sample_comparison,
    summarize_by_ocean,
)
from src.common.datasets import load_dataset_manifest, save_dataset_manifest
from src.common.kmer_utils import assert_kmer_counts_equal, count_kmers_reference
from src.common.paths import (
    dataset_manifest_path,
    genomic_statistics_dir,
    kmer_spectrum_path,
    sample_counts_dir,
    sample_summary_path,
)
from src.common.schemas import get_schema, validate_parquet_schema
from tests.fixtures.generate_fixtures import DATASET_ID, generate_all_fixtures


def _reference_engine_fn(
    sequence_paths: list[str],
    k: int,
    output_path: str,
    *,
    spark=None,
    partitions: int | None = None,
    **engine_kwargs,
) -> dict:
    """Fast pure-Python stub following the shared engine contract."""
    sequences: list[str] = []
    for path in sequence_paths:
        table = pq.read_table(path, columns=["sequence"])
        sequences.extend(seq or "" for seq in table.column("sequence").to_pylist())

    counts = count_kmers_reference(sequences, k)
    rows = [{"kmer": km, "count": cnt} for km, cnt in sorted(counts.items())]
    schema = get_schema("kmer_counts")

    out_dir = Path(output_path)
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    if rows:
        columns = {f.name: [r[f.name] for r in rows] for f in schema}
    else:
        columns = {f.name: [] for f in schema}
    pq.write_table(pa.table(columns, schema=schema), out_dir / "part-0.parquet")

    return {
        "total_kmers": sum(counts.values()),
        "distinct_kmers": len(counts),
        "output_path": str(output_path),
        "spark_app_id": None,
        "extra_timings": {},
    }


def _fresh_fixtures(tmp_path: Path, k: int = 5) -> dict:
    fixtures = generate_all_fixtures(tmp_path, k=k)
    # Remove pre-generated Phase 6 outputs so tests verify creation from scratch.
    shutil.rmtree(tmp_path / "results" / "sample_counts", ignore_errors=True)
    shutil.rmtree(genomic_statistics_dir(tmp_path), ignore_errors=True)
    return fixtures


def test_run_genomic_analytics_stub_matches_reference_and_schemas(tmp_path: Path) -> None:
    fixtures = _fresh_fixtures(tmp_path, k=5)

    result = run_genomic_analytics(
        DATASET_ID,
        k=5,
        engine="fastkmer",
        top_n=10,
        storage_root=tmp_path,
        engine_fn=_reference_engine_fn,
    )

    assert result["samples_processed"] == 3
    validate_parquet_schema(sample_summary_path(tmp_path), "sample_summary")
    validate_parquet_schema(kmer_spectrum_path(tmp_path), "kmer_spectrum")

    summary_rows = pq.read_table(sample_summary_path(tmp_path)).to_pylist()
    spectrum_rows = pq.read_table(kmer_spectrum_path(tmp_path)).to_pylist()
    summary_by_sample = {row["sample_id"]: row for row in summary_rows}

    summed_counts: dict[str, int] = {}
    for sample_id, row in summary_by_sample.items():
        counts_path = sample_counts_dir(tmp_path, DATASET_ID, 5, sample_id)
        validate_parquet_schema(counts_path, "sample_counts")
        sample_table = pq.read_table(counts_path).to_pylist()
        for item in sample_table:
            summed_counts[item["kmer"]] = summed_counts.get(item["kmer"], 0) + item["count"]

        sample_spec = [r for r in spectrum_rows if r["sample_id"] == sample_id]
        assert sum(r["frequency"] * r["num_distinct_kmers"] for r in sample_spec) == row["total_kmers"]
        assert sum(r["num_distinct_kmers"] for r in sample_spec) == row["distinct_kmers"]

    assert_kmer_counts_equal(summed_counts, fixtures["global_counts"])

    # SYN_SAMPLE_3 contains only N-runs and short reads (0 valid k-mers at k=5).
    zero_row = summary_by_sample["SYN_SAMPLE_3"]
    assert zero_row["total_kmers"] == 0
    assert zero_row["distinct_kmers"] == 0
    assert zero_row["singleton_kmers"] == 0
    assert zero_row["singleton_ratio"] == 0.0
    assert json.loads(zero_row["top_kmers_json"]) == []
    assert [r for r in spectrum_rows if r["sample_id"] == "SYN_SAMPLE_3"] == []


def test_run_genomic_analytics_real_duckdb_engine(tmp_path: Path) -> None:
    fixtures = _fresh_fixtures(tmp_path, k=5)

    result = run_genomic_analytics(
        DATASET_ID,
        k=5,
        engine="duckdb",
        top_n=100,
        storage_root=tmp_path,
    )

    assert result["engine"] == "duckdb"
    assert result["samples_processed"] == 3
    validate_parquet_schema(sample_summary_path(tmp_path), "sample_summary")
    validate_parquet_schema(kmer_spectrum_path(tmp_path), "kmer_spectrum")

    summed_counts: dict[str, int] = {}
    for sample_id in fixtures["sample_counts"]:
        counts_path = sample_counts_dir(tmp_path, DATASET_ID, 5, sample_id)
        for item in pq.read_table(counts_path).to_pylist():
            summed_counts[item["kmer"]] = summed_counts.get(item["kmer"], 0) + item["count"]

    assert_kmer_counts_equal(summed_counts, fixtures["global_counts"])


def test_missing_run_id_raises_value_error(tmp_path: Path) -> None:
    _fresh_fixtures(tmp_path, k=5)
    manifest = load_dataset_manifest(dataset_manifest_path(tmp_path, DATASET_ID))
    bad_manifest = {
        **manifest,
        "dataset_id": "bad_dataset",
        "run_ids": [*manifest["run_ids"], "MISSING_RUN"],
        "sequence_paths": [*manifest["sequence_paths"], "processed/sequences/run_id=MISSING_RUN"],
    }
    save_dataset_manifest(bad_manifest, dataset_manifest_path(tmp_path, "bad_dataset"))

    with pytest.raises(ValueError, match="MISSING_RUN"):
        group_sequence_paths_by_sample(bad_manifest, tmp_path)


def test_upsert_preserves_other_k_and_replaces_same_k(tmp_path: Path) -> None:
    _fresh_fixtures(tmp_path, k=5)

    run_genomic_analytics(
        DATASET_ID, k=5, engine="fastkmer", storage_root=tmp_path, engine_fn=_reference_engine_fn
    )
    run_genomic_analytics(
        DATASET_ID, k=7, engine="fastkmer", storage_root=tmp_path, engine_fn=_reference_engine_fn
    )
    run_genomic_analytics(
        DATASET_ID, k=5, engine="fastkmer", storage_root=tmp_path, engine_fn=_reference_engine_fn
    )

    summary_rows = pq.read_table(sample_summary_path(tmp_path)).to_pylist()
    keys = [(r["dataset_id"], r["k"], r["sample_id"]) for r in summary_rows]
    assert len(keys) == len(set(keys)) == 6
    assert {r["k"] for r in summary_rows} == {5, 7}

    spectrum_rows = pq.read_table(kmer_spectrum_path(tmp_path)).to_pylist()
    assert {r["k"] for r in spectrum_rows} == {5, 7}


def test_engine_dispatch_and_fastkmer_warmup_once(tmp_path: Path) -> None:
    _fresh_fixtures(tmp_path, k=5)

    for engine_name in ("fastkmer", "spark_sql", "spark_rdd", "duckdb"):
        fn = load_engine_fn(engine_name)
        assert callable(fn)

    with pytest.raises(ValueError, match="Unknown engine"):
        load_engine_fn("nonexistent_engine")

    warmup_flags: list[bool] = []

    def recording_stub(sequence_paths, k, output_path, *, spark=None, partitions=None, **kwargs):
        warmup_flags.append(bool(kwargs.get("warmup_jit")))
        return _reference_engine_fn(sequence_paths, k, output_path, spark=spark, partitions=partitions)

    run_genomic_analytics(
        DATASET_ID,
        k=5,
        engine="fastkmer",
        storage_root=tmp_path,
        engine_fn=recording_stub,
    )
    assert warmup_flags == [True, False, False]


def test_cleanup_sample_counts_flag(tmp_path: Path) -> None:
    fixtures = _fresh_fixtures(tmp_path, k=5)

    run_genomic_analytics(
        DATASET_ID,
        k=5,
        engine="fastkmer",
        storage_root=tmp_path,
        cleanup_sample_counts=True,
        engine_fn=_reference_engine_fn,
    )

    assert Path(sample_summary_path(tmp_path)).is_file()
    assert Path(kmer_spectrum_path(tmp_path)).is_file()
    for sample_id in fixtures["sample_counts"]:
        assert not Path(sample_counts_dir(tmp_path, DATASET_ID, 5, sample_id)).exists()


def test_sample_comparison_helpers(tmp_path: Path) -> None:
    generate_all_fixtures(tmp_path, k=5)

    comparison = load_sample_comparison(tmp_path, dataset_id=DATASET_ID, k=5)
    assert len(comparison) == 3
    assert "distinct_ratio" in comparison.columns

    zero_sample = comparison[comparison["sample_id"] == "SYN_SAMPLE_3"].iloc[0]
    assert zero_sample["distinct_ratio"] == 0.0
    assert zero_sample["depth"] != zero_sample["depth"]  # NaN for null metadata

    top_df = build_top_kmers_table(comparison, top_n=5)
    assert not top_df.empty
    for row in top_df.to_dict(orient="records"):
        total = int(comparison.loc[comparison["sample_id"] == row["sample_id"], "total_kmers"].iloc[0])
        assert row["relative_frequency"] == pytest.approx(row["count"] / total)

    matrix_df = compare_top_kmers_matrix(comparison, top_n=4)
    assert len(matrix_df) == 4 * 3  # Full grid across 4 top k-mers and 3 samples.

    ocean_df = summarize_by_ocean(comparison)
    assert set(ocean_df["ocean"]) == {
        "Mediterranean Sea",
        "North Atlantic Ocean",
        "Pacific Ocean",
    }

    empty_dir = tmp_path / "empty_storage"
    empty_dir.mkdir()
    assert load_sample_comparison(empty_dir).empty
    assert build_top_kmers_table(load_sample_comparison(empty_dir)).empty
    assert compare_top_kmers_matrix(load_sample_comparison(empty_dir)).empty
    assert summarize_by_ocean(load_sample_comparison(empty_dir)).empty


def test_compare_top_kmers_matrix_rank_by_count_and_validation() -> None:
    import pandas as pd

    summary_df = pd.DataFrame(
        [
            {
                "dataset_id": "d",
                "k": 5,
                "sample_id": "BIG",
                "ocean": "Adriatic Sea",
                "total_kmers": 10000,
                "top_kmers_json": json.dumps([{"kmer": "CCCCC", "count": 50}]),
            },
            {
                "dataset_id": "d",
                "k": 5,
                "sample_id": "TINY",
                "ocean": "Unknown",
                "total_kmers": 10,
                "top_kmers_json": json.dumps([{"kmer": "AAAAA", "count": 3}]),
            },
        ]
    )

    # Relative frequency prefers TINY (30% vs 0.5%).
    rel_top = compare_top_kmers_matrix(summary_df, top_n=1, rank_by="relative_frequency")
    assert rel_top["kmer"].iloc[0] == "AAAAA"

    # Raw count prefers BIG (50 vs 3).
    cnt_top = compare_top_kmers_matrix(summary_df, top_n=1, rank_by="count")
    assert cnt_top["kmer"].iloc[0] == "CCCCC"

    with pytest.raises(ValueError, match="rank_by"):
        compare_top_kmers_matrix(summary_df, top_n=1, rank_by="invalid")
