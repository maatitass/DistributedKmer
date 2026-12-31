"""Unit tests for Phase 7 DuckDB queries and Streamlit AppTest smoke checks."""

from pathlib import Path
import shutil

import numpy as np
import pandas as pd
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from dashboard.queries import (
    aggregate_experiment_metrics,
    compute_load_balance_metrics,
    compute_strong_scaling,
    compute_weak_scaling,
    display_engine_name,
    filter_experiments,
    get_failed_experiments,
    get_storage_overview,
    load_experiments,
    load_kmer_spectrum,
    load_quality_reports,
    load_stages,
    parse_read_length_histogram,
    search_kmer,
    shorten_stage_name,
)
from src.common.kmer_utils import reverse_complement
from tests.fixtures.generate_fixtures import DATASET_ID, generate_all_fixtures

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_load_and_filter_experiments(tmp_path: Path) -> None:
    generate_all_fixtures(tmp_path, k=5)
    exp_df = load_experiments(tmp_path)
    assert len(exp_df) == 7

    filtered = filter_experiments(
        exp_df,
        engines=["fastkmer"],
        datasets=[DATASET_ID],
        workers=[4],
        ks=[5],
        partitions=[8],
        cluster_configs=["spark-4w"],
    )
    assert len(filtered) == 2
    assert set(filtered["partitioning_mode"]) == {"lpt", "hash"}


def test_aggregate_excludes_failed_and_keeps_nullable_engines(tmp_path: Path) -> None:
    generate_all_fixtures(tmp_path, k=5)
    exp_df = load_experiments(tmp_path)
    agg_df = aggregate_experiment_metrics(exp_df)

    # 5 OK rows in fixture: duckdb, spark_sql, spark_rdd, fastkmer (lpt), fastkmer (hash).
    assert len(agg_df) == 5
    assert set(agg_df["engine_label"]) == {
        "duckdb",
        "spark_sql",
        "spark_rdd",
        "fastkmer (lpt)",
        "fastkmer (hash)",
    }

    failed_df = get_failed_experiments(exp_df)
    assert set(failed_df["status"]) == {"OOM", "TIMEOUT"}
    assert len(failed_df) == 2


def test_compute_strong_scaling_and_duckdb_separation() -> None:
    df = pd.DataFrame(
        [
            {
                "experiment_id": "s1",
                "engine": "spark_sql",
                "dataset_id": "medium",
                "k": 21,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 1,
                "cores": 4,
                "cluster_config": "spark-1w",
                "status": "OK",
                "execution_time_sec": 100.0,
                "throughput_bytes_sec": 10.0,
            },
            {
                "experiment_id": "s2",
                "engine": "spark_sql",
                "dataset_id": "medium",
                "k": 21,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 2,
                "cores": 8,
                "cluster_config": "spark-2w",
                "status": "OK",
                "execution_time_sec": 50.0,
                "throughput_bytes_sec": 20.0,
            },
            {
                "experiment_id": "s4",
                "engine": "spark_sql",
                "dataset_id": "medium",
                "k": 21,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 4,
                "cores": 16,
                "cluster_config": "spark-4w",
                "status": "OK",
                "execution_time_sec": 31.25,
                "throughput_bytes_sec": 32.0,
            },
            # Engine missing workers=1 baseline -> speedup/efficiency must be NaN.
            {
                "experiment_id": "r2",
                "engine": "spark_rdd",
                "dataset_id": "medium",
                "k": 21,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 2,
                "cores": 8,
                "cluster_config": "spark-2w",
                "status": "OK",
                "execution_time_sec": 60.0,
                "throughput_bytes_sec": 16.0,
            },
            # DuckDB Scale-Up rows must be kept strictly separate.
            {
                "experiment_id": "d4",
                "engine": "duckdb",
                "dataset_id": "medium",
                "k": 21,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 1,
                "cores": 4,
                "cluster_config": "duckdb-scaleup",
                "status": "OK",
                "execution_time_sec": 20.0,
                "throughput_bytes_sec": 50.0,
            },
            {
                "experiment_id": "d16",
                "engine": "duckdb",
                "dataset_id": "medium",
                "k": 21,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 1,
                "cores": 16,
                "cluster_config": "duckdb-scaleup",
                "status": "OK",
                "execution_time_sec": 10.0,
                "throughput_bytes_sec": 100.0,
            },
        ]
    )

    dist_df, duck_df = compute_strong_scaling(df, dataset_id="medium", k=21)
    assert set(dist_df["engine"]) == {"spark_sql", "spark_rdd"}
    assert "duckdb" not in set(dist_df["engine"])
    assert len(duck_df) == 2
    assert set(duck_df["cores"]) == {4, 16}

    sql_rows = dist_df[dist_df["engine"] == "spark_sql"].sort_values("workers")
    assert sql_rows["speedup"].tolist() == pytest.approx([1.0, 2.0, 3.2])
    assert sql_rows["efficiency"].tolist() == pytest.approx([1.0, 1.0, 0.8])

    rdd_row = dist_df[dist_df["engine"] == "spark_rdd"].iloc[0]
    assert np.isnan(rdd_row["speedup"])
    assert np.isnan(rdd_row["efficiency"])


def test_compute_weak_scaling_and_load_balance(tmp_path: Path) -> None:
    weak_raw = pd.DataFrame(
        [
            {
                "experiment_id": "weak_scaling_spark_sql_1",
                "engine": "spark_sql",
                "dataset_id": "small",
                "dataset_size_uncompressed_bytes": 1_000_000,
                "k": 21,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 1,
                "status": "OK",
                "execution_time_sec": 10.0,
            },
            {
                "experiment_id": "weak_scaling_spark_sql_2",
                "engine": "spark_sql",
                "dataset_id": "small_2x",
                "dataset_size_uncompressed_bytes": 2_000_000,
                "k": 21,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 2,
                "status": "OK",
                "execution_time_sec": 12.5,
            },
        ]
    )
    weak_df = compute_weak_scaling(weak_raw, k=21)
    assert len(weak_df) == 2
    assert weak_df["weak_efficiency"].tolist() == pytest.approx([1.0, 0.8])

    generate_all_fixtures(tmp_path, k=5)
    lb_df = compute_load_balance_metrics(load_experiments(tmp_path))
    assert not lb_df.empty
    assert lb_df["skew_ratio"].tolist() == pytest.approx([95.0 / 45.0] * len(lb_df))


def test_search_kmer_exact_revcomp_lowercase_invalid_and_fallback(tmp_path: Path) -> None:
    fixtures = generate_all_fixtures(tmp_path, k=5)
    sample1_counts = fixtures["sample_counts"]["SYN_SAMPLE_1"]
    top_kmer, top_count = max(sample1_counts.items(), key=lambda item: (item[1], item[0]))
    sample1_total = sum(sample1_counts.values())

    # Exact, lowercase, and reverse complement queries all map to the same canonical match.
    for variant in (top_kmer, top_kmer.lower(), reverse_complement(top_kmer)):
        res = search_kmer(tmp_path, variant, dataset_id=DATASET_ID, k=5)
        assert res["valid"] is True
        assert res["found"] is True
        assert res["source"] == "sample_counts"
        assert res["canonical_kmer"] == top_kmer
        s1_row = res["results"][res["results"]["sample_id"] == "SYN_SAMPLE_1"].iloc[0]
        assert int(s1_row["count"]) == top_count
        assert s1_row["relative_frequency"] == pytest.approx(top_count / sample1_total)

    # Absent valid k-mer
    missing = search_kmer(tmp_path, "TTTTT", dataset_id=DATASET_ID, k=5)
    assert missing["valid"] is True
    assert missing["found"] is False

    # Invalid length & invalid alphabet
    bad_len = search_kmer(tmp_path, "ACG", dataset_id=DATASET_ID, k=5)
    assert bad_len["valid"] is False
    bad_char = search_kmer(tmp_path, "ACGTN", dataset_id=DATASET_ID, k=5)
    assert bad_char["valid"] is False

    # Remove sample_counts/ to trigger fallback to top_kmers_json in sample_summary.parquet.
    shutil.rmtree(tmp_path / "results" / "sample_counts")
    fb = search_kmer(tmp_path, top_kmer, dataset_id=DATASET_ID, k=5)
    assert fb["valid"] is True
    assert fb["found"] is True
    assert fb["source"] == "top_kmers_fallback"
    s1_fb = fb["results"][fb["results"]["sample_id"] == "SYN_SAMPLE_1"].iloc[0]
    assert int(s1_fb["count"]) == top_count


def test_parse_read_length_histogram_and_empty_storage(tmp_path: Path) -> None:
    generate_all_fixtures(tmp_path, k=5)
    qc_df = load_quality_reports(tmp_path)
    hist_df = parse_read_length_histogram(qc_df)
    assert not hist_df.empty
    assert list(hist_df.columns) == ["sample_id", "read_length", "read_count"]

    bad_qc = pd.DataFrame([{"sample_id": "S1", "length_histogram_json": "not-json"}])
    assert parse_read_length_histogram(bad_qc).empty

    empty_root = tmp_path / "empty"
    empty_root.mkdir()
    assert load_experiments(empty_root).empty
    assert load_stages(empty_root).empty
    assert load_kmer_spectrum(empty_root).empty
    assert load_quality_reports(empty_root).empty
    overview = get_storage_overview(empty_root)
    assert overview["experiments_total"] == 0
    assert overview["sample_summary_rows"] == 0


@pytest.mark.parametrize(
    "rel_path",
    [
        "dashboard/app.py",
        "dashboard/pages/1_performance.py",
        "dashboard/pages/2_genomic.py",
    ],
)
def test_streamlit_pages_smoke_on_fixtures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rel_path: str
) -> None:
    generate_all_fixtures(tmp_path, k=5)
    monkeypatch.setenv("KMER_STORAGE_ROOT", str(tmp_path))
    st.cache_data.clear()

    at = AppTest.from_file(str(REPO_ROOT / rel_path), default_timeout=30)
    at.run()
    assert not at.exception, f"{rel_path} raised: {at.exception}"


@pytest.mark.parametrize(
    "rel_path",
    [
        "dashboard/app.py",
        "dashboard/pages/1_performance.py",
        "dashboard/pages/2_genomic.py",
    ],
)
def test_streamlit_pages_smoke_on_empty_storage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rel_path: str
) -> None:
    empty_root = tmp_path / "empty"
    empty_root.mkdir()
    monkeypatch.setenv("KMER_STORAGE_ROOT", str(empty_root))
    st.cache_data.clear()

    at = AppTest.from_file(str(REPO_ROOT / rel_path), default_timeout=30)
    at.run()
    assert not at.exception, f"{rel_path} raised on empty storage: {at.exception}"


def test_display_engine_name_and_shorten_stage_name() -> None:
    assert display_engine_name("duckdb") == "DuckDB"
    assert display_engine_name("fastkmer (lpt)") == "FastKmer (LPT)"
    assert display_engine_name("fastkmer (hash, no-numba)") == "FastKmer (Hash, No Numba)"
    assert display_engine_name("spark_sql") == "Spark SQL"

    assert shorten_stage_name("parquet at NativeMethodAccessorImpl.java:0") == "parquet"
    assert (
        shorten_stage_name("first at /Users/me/DistributedKmer/src/spark_sql/engine.py:93")
        == "first (engine.py:93)"
    )
    assert shorten_stage_name("aggregate_kmers") == "aggregate_kmers"
