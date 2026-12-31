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
    compute_dataset_scaling,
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
    storage_mtime_token,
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


def test_load_balance_per_stage_excludes_fastkmer_warmup() -> None:
    exp_df = pd.DataFrame(
        [
            {
                "experiment_id": "fk_lpt",
                "engine": "fastkmer",
                "partitioning_mode": "lpt",
                "use_numba": True,
                "dataset_id": "dev",
                "k": 21,
                "workers": 1,
                "status": "OK",
                "task_count": 21,
                "jit_warmup_sec": 3.85,
                "task_duration_median_ms": 318.0,
                "task_duration_max_ms": 3043,
            }
        ]
    )
    stages_df = pd.DataFrame(
        [
            {
                "experiment_id": "fk_lpt",
                "stage_id": 0,
                "stage_name": "count at pipeline.py:120",
                "duration_ms": 3204,
                "num_tasks": 4,
                "shuffle_read_bytes": 0,
                "shuffle_write_bytes": 0,
                "task_duration_median_ms": 3025.0,
                "task_duration_max_ms": 3043,
            },
            {
                "experiment_id": "fk_lpt",
                "stage_id": 4,
                "stage_name": "parquet at NativeMethodAccessorImpl.java:0",
                "duration_ms": 2202,
                "num_tasks": 4,
                "shuffle_read_bytes": 940079,
                "shuffle_write_bytes": 0,
                "task_duration_median_ms": 2140.0,
                "task_duration_max_ms": 2151,
            },
            {
                "experiment_id": "fk_lpt",
                "stage_id": 5,
                "stage_name": "parquet at NativeMethodAccessorImpl.java:0",
                "duration_ms": 26,
                "num_tasks": 1,
                "shuffle_read_bytes": 0,
                "shuffle_write_bytes": 0,
                "task_duration_median_ms": 15.0,
                "task_duration_max_ms": 15,
            },
        ]
    )
    lb = compute_load_balance_metrics(exp_df, stages_df)
    assert lb.iloc[0]["task_duration_median_ms"] == pytest.approx(2140.0)
    assert lb.iloc[0]["task_duration_max_ms"] == pytest.approx(2151.0)
    assert lb.iloc[0]["skew_ratio"] == pytest.approx(2151.0 / 2140.0)


def test_strong_and_dataset_scaling_avoid_contamination() -> None:
    df = pd.DataFrame(
        [
            # strong_scaling suite rows for medium
            {
                "experiment_id": "strong_scaling_spark_sql_1",
                "engine": "spark_sql",
                "dataset_id": "medium",
                "dataset_size_uncompressed_bytes": 5_000_000,
                "k": 21,
                "m": None,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 1,
                "cores": 4,
                "partitions": 8,
                "cluster_config": "spark-1w",
                "status": "OK",
                "execution_time_sec": 100.0,
                "throughput_bytes_sec": 50_000.0,
            },
            {
                "experiment_id": "strong_scaling_spark_sql_4",
                "engine": "spark_sql",
                "dataset_id": "medium",
                "dataset_size_uncompressed_bytes": 5_000_000,
                "k": 21,
                "m": None,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 4,
                "cores": 16,
                "partitions": 32,
                "cluster_config": "spark-4w",
                "status": "OK",
                "execution_time_sec": 30.0,
                "throughput_bytes_sec": 166_666.0,
            },
            # Extra dataset_scaling row on medium must NOT contaminate strong_scaling median
            {
                "experiment_id": "dataset_scaling_spark_sql_medium",
                "engine": "spark_sql",
                "dataset_id": "medium",
                "dataset_size_uncompressed_bytes": 5_000_000,
                "k": 21,
                "m": None,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 4,
                "cores": 16,
                "partitions": 16,
                "cluster_config": "spark-4w",
                "status": "OK",
                "execution_time_sec": 50.0,
                "throughput_bytes_sec": 100_000.0,
            },
            {
                "experiment_id": "dataset_scaling_spark_sql_small",
                "engine": "spark_sql",
                "dataset_id": "small",
                "dataset_size_uncompressed_bytes": 1_000_000,
                "k": 21,
                "m": None,
                "partitioning_mode": None,
                "use_numba": None,
                "workers": 4,
                "cores": 16,
                "partitions": 16,
                "cluster_config": "spark-4w",
                "status": "OK",
                "execution_time_sec": 10.0,
                "throughput_bytes_sec": 100_000.0,
            },
        ]
    )

    dist_df, _ = compute_strong_scaling(df, dataset_id="medium", k=21)
    w4_row = dist_df[dist_df["workers"] == 4].iloc[0]
    assert w4_row["median_time_sec"] == pytest.approx(30.0)
    assert w4_row["speedup"] == pytest.approx(100.0 / 30.0)

    ds_df = compute_dataset_scaling(df, k=21)
    assert len(ds_df) == 2
    assert ds_df["dataset_id"].tolist() == ["small", "medium"]
    assert ds_df["median_time_sec"].tolist() == pytest.approx([10.0, 50.0])


def test_short_bar_labels_disambiguates_cores_and_m() -> None:
    import importlib.util

    page_path = REPO_ROOT / "dashboard" / "pages" / "1_performance.py"
    spec = importlib.util.spec_from_file_location("perf_page_test", page_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    df = pd.DataFrame(
        [
            {"engine_label": "duckdb", "workers": 1, "cores": 4, "m": None, "partitions": 1, "cluster_config": "duckdb-scaleup"},
            {"engine_label": "duckdb", "workers": 1, "cores": 16, "m": None, "partitions": 1, "cluster_config": "duckdb-scaleup"},
            {"engine_label": "fastkmer (lpt)", "workers": 4, "cores": 16, "m": 7, "partitions": 16, "cluster_config": "spark-4w"},
            {"engine_label": "fastkmer (lpt)", "workers": 4, "cores": 16, "m": 8, "partitions": 16, "cluster_config": "spark-4w"},
        ]
    )
    labels = mod._short_bar_labels(df).tolist()
    assert len(set(labels)) == 4
    assert any("4c" in lbl for lbl in labels)
    assert any("16c" in lbl for lbl in labels)
    assert any("m=7" in lbl for lbl in labels)
    assert any("m=8" in lbl for lbl in labels)


def test_quality_reports_dataset_scoping_and_mtime_token(tmp_path: Path) -> None:
    generate_all_fixtures(tmp_path, k=5)
    t1 = storage_mtime_token(tmp_path)
    assert len(t1) == 6
    assert any(v > 0 for v in t1)

    qc_scoped = load_quality_reports(tmp_path, dataset_id=DATASET_ID)
    assert not qc_scoped.empty

    # Write a manifest with a subset of runs -> quality report must filter strictly to it.
    subset_manifest = tmp_path / "processed" / "datasets" / "subset_only.json"
    subset_manifest.write_text(
        '{"dataset_id":"subset_only","description":"x","run_ids":["SYN_RUN_1"],'
        '"sequence_paths":["processed/sequences/run_id=SYN_RUN_1"],'
        '"total_compressed_bytes":1,"total_uncompressed_bytes":1,"total_reads":1,"total_bases":1}',
        encoding="utf-8",
    )
    qc_subset = load_quality_reports(tmp_path, dataset_id="subset_only")
    assert set(qc_subset["run_id"]) == {"SYN_RUN_1"}

    # Updating a Parquet file changes the cache invalidation token.
    exp_file = tmp_path / "results" / "benchmarks" / "experiments.parquet"
    import os

    stat = exp_file.stat()
    os.utime(exp_file, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000))
    assert storage_mtime_token(tmp_path) != t1
