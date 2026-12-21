"""Unit and local integration tests for Phase 0 shared modules and fixtures."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.common import paths
from src.common.config import load_config
from src.common.datasets import (
    load_dataset_manifest,
    resolve_sequence_paths,
    save_dataset_manifest,
    validate_dataset_manifest,
)
from src.common.kmer_utils import (
    assert_kmer_counts_equal,
    canonical_kmer,
    count_kmers_reference,
    extract_canonical_kmers,
    reverse_complement,
)
from src.common.schemas import SCHEMAS, get_schema, validate_parquet_schema
from src.common.spark import build_spark_session
from tests.fixtures.generate_fixtures import DATASET_ID, generate_all_fixtures


# --- config.py ---

def test_load_default_config_and_env_overrides(tmp_path, monkeypatch):
    monkeypatch.delenv("KMER_CONFIG", raising=False)
    monkeypatch.delenv("KMER_STORAGE_ROOT", raising=False)
    cfg = load_config()
    assert cfg["storage_root"] == "./storage"
    assert cfg["spark"]["master"] == "local[*]"

    custom_cfg = tmp_path / "custom.yaml"
    custom_cfg.write_text("storage_root: ./from_file\n", encoding="utf-8")
    monkeypatch.setenv("KMER_CONFIG", str(custom_cfg))
    monkeypatch.setenv("KMER_STORAGE_ROOT", "/mnt/override_storage")
    overridden = load_config()
    assert overridden["storage_root"] == "/mnt/override_storage"


def test_load_config_errors(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_config(tmp_path / "missing.yaml")

    bad_yaml = tmp_path / "empty.yaml"
    bad_yaml.write_text("", encoding="utf-8")
    with pytest.raises(ValueError):
        load_config(bad_yaml)

    no_root = tmp_path / "no_root.yaml"
    no_root.write_text("spark:\n  master: local[1]\n", encoding="utf-8")
    with pytest.raises(ValueError):
        load_config(no_root)


# --- paths.py ---

@pytest.mark.parametrize(
    "root",
    [
        "./storage",
        "abfss://container@account.dfs.core.windows.net/root/",
    ],
)
def test_storage_paths_local_and_remote(root):
    normalized = root.rstrip("/")
    assert paths.raw_sequences_dir(root) == f"{normalized}/raw/sequences"
    assert paths.ena_runs_path(root) == f"{normalized}/raw/metadata/ena_runs.tsv"
    assert paths.ena_samples_path(root) == f"{normalized}/raw/metadata/ena_samples.json"
    assert (
        paths.ingestion_manifest_path(root)
        == f"{normalized}/raw/manifests/ingestion_manifest.json"
    )
    assert paths.run_sequences_dir(root, "ERR1") == f"{normalized}/processed/sequences/run_id=ERR1"
    assert paths.dataset_manifest_path(root, "dev") == f"{normalized}/processed/datasets/dev.json"
    assert (
        paths.kmer_counts_dir(root, "dev", 21, "duckdb")
        == f"{normalized}/results/kmer_counts/dataset_id=dev/k=21/engine=duckdb"
    )
    assert (
        paths.sample_counts_dir(root, "dev", 21, "S1")
        == f"{normalized}/results/sample_counts/dataset_id=dev/k=21/sample_id=S1"
    )
    assert paths.experiments_path(root) == f"{normalized}/results/benchmarks/experiments.parquet"
    assert paths.stages_path(root) == f"{normalized}/results/benchmarks/stages.parquet"
    assert paths.spark_event_logs_dir(root) == f"{normalized}/results/spark_event_logs"

    # Remote URIs must keep their '://' prefix intact.
    if root.startswith("abfss://"):
        assert paths.is_remote_uri(root) is True
        assert paths.ensure_local_dir(paths.spark_event_logs_dir(root)) is None
        assert "abfss://" in paths.experiments_path(root)
    else:
        assert paths.is_remote_uri(root) is False


# --- datasets.py ---

def test_dataset_manifest_roundtrip_and_resolution(tmp_path):
    manifest = {
        "dataset_id": "dev",
        "description": "Development slice",
        "run_ids": ["ERR1", "ERR2"],
        "sequence_paths": [
            "processed/sequences/run_id=ERR1",
            "abfss://c@a.dfs.core.windows.net/processed/sequences/run_id=ERR2",
        ],
        "total_compressed_bytes": 100,
        "total_uncompressed_bytes": 300,
        "total_reads": 10,
        "total_bases": 150,
    }
    manifest_file = save_dataset_manifest(manifest, tmp_path / "dev.json")
    loaded = load_dataset_manifest(manifest_file)
    assert loaded == manifest

    resolved = resolve_sequence_paths(loaded, "abfss://c@a.dfs.core.windows.net/root")
    assert resolved == [
        "abfss://c@a.dfs.core.windows.net/root/processed/sequences/run_id=ERR1",
        "abfss://c@a.dfs.core.windows.net/processed/sequences/run_id=ERR2",
    ]


@pytest.mark.parametrize(
    "bad_update",
    [
        {"total_reads": -1},
        {"total_reads": True},
        {"dataset_id": "  "},
        {"run_ids": ["ERR1", ""]},
    ],
)
def test_dataset_manifest_validation_rejects_invalid_values(bad_update):
    manifest = {
        "dataset_id": "dev",
        "description": "slice",
        "run_ids": ["ERR1"],
        "sequence_paths": ["processed/sequences/run_id=ERR1"],
        "total_compressed_bytes": 10,
        "total_uncompressed_bytes": 20,
        "total_reads": 1,
        "total_bases": 5,
    }
    manifest.update(bad_update)
    with pytest.raises(ValueError):
        validate_dataset_manifest(manifest)


def test_dataset_manifest_missing_key():
    with pytest.raises(ValueError, match="missing required keys"):
        validate_dataset_manifest({"dataset_id": "dev"})


# --- kmer_utils.py ---

def test_reverse_complement_and_canonical():
    assert reverse_complement("atgc") == "GCAT"
    assert reverse_complement("ACGT") == "ACGT"
    assert canonical_kmer("ACGT") == "ACGT"
    assert canonical_kmer("AATT") == "AATT"
    assert canonical_kmer("TTG") == "CAA"
    with pytest.raises(ValueError):
        reverse_complement("ATGNA")


def test_extract_and_count_kmers_edge_cases():
    # k=1 and k=31 boundary checks
    assert extract_canonical_kmers("acgt", 1) == ["A", "C", "C", "A"]
    seq_31 = "A" * 31
    assert extract_canonical_kmers(seq_31, 31) == [seq_31]

    with pytest.raises(ValueError):
        extract_canonical_kmers("ACGT", 0)
    with pytest.raises(ValueError):
        extract_canonical_kmers("ACGT", 32)
    with pytest.raises(ValueError):
        count_kmers_reference([], 0)

    # Empty, short, only-N, ambiguous splits, mixed case, and duplicate reads
    assert extract_canonical_kmers("", 3) == []
    assert extract_canonical_kmers("AT", 3) == []
    assert extract_canonical_kmers("NNNNNN", 3) == []
    assert extract_canonical_kmers("NNNacgNNtgaNNN", 3) == ["ACG", "TCA"]

    counts = count_kmers_reference(["ATGATGCA", "ATGATGCA", "TGCATCAT"], 3)
    # Two identical reads plus one exact reverse complement: each contributes ATG=2, TCA=1, ATC=1, GCA=2.
    assert sum(counts.values()) == 18
    assert counts["ATG"] == 6
    assert counts["TCA"] == 3
    assert counts["ATC"] == 3
    assert counts["GCA"] == 6


def test_assert_kmer_counts_equal_containers_and_errors(tmp_path):
    expected = {"ATG": 4, "TCA": 3}
    table = pa.table(
        {"kmer": list(expected.keys()), "count": list(expected.values())},
        schema=get_schema("kmer_counts"),
    )
    parquet_file = tmp_path / "counts.parquet"
    pq.write_table(table, parquet_file)
    df = pd.DataFrame([{"kmer": k, "count": v} for k, v in expected.items()])

    assert_kmer_counts_equal(expected, table)
    assert_kmer_counts_equal(parquet_file, df)

    with pytest.raises(AssertionError, match="mismatched"):
        assert_kmer_counts_equal({"ATG": 5, "TCA": 3}, expected)
    with pytest.raises(AssertionError, match="missing"):
        assert_kmer_counts_equal({"ATG": 4}, expected)
    with pytest.raises(AssertionError, match="extra"):
        assert_kmer_counts_equal({"ATG": 4, "TCA": 3, "ACG": 1}, expected)

    dup_table = pa.table(
        {"kmer": ["ATG", "ATG"], "count": [2, 2]},
        schema=get_schema("kmer_counts"),
    )
    with pytest.raises(ValueError, match="duplicate"):
        assert_kmer_counts_equal(dup_table, expected)


# --- schemas.py ---

def test_schemas_catalog_and_validation(tmp_path):
    expected_tables = {
        "samples",
        "runs",
        "sequences",
        "quality_reports",
        "kmer_counts",
        "sample_counts",
        "sample_summary",
        "kmer_spectrum",
        "experiments",
        "stages",
    }
    assert set(SCHEMAS) == expected_tables

    good_path = tmp_path / "good.parquet"
    pq.write_table(
        pa.table({"kmer": ["AAA"], "count": [1]}, schema=get_schema("kmer_counts")),
        good_path,
    )
    validate_parquet_schema(good_path, "kmer_counts")

    wrong_type_path = tmp_path / "wrong_type.parquet"
    pq.write_table(
        pa.table(
            {"kmer": pa.array(["AAA"], pa.string()), "count": pa.array([1], pa.int32())}
        ),
        wrong_type_path,
    )
    with pytest.raises(ValueError, match="type mismatches"):
        validate_parquet_schema(wrong_type_path, "kmer_counts")

    missing_col_path = tmp_path / "missing_col.parquet"
    pq.write_table(pa.table({"kmer": ["AAA"]}), missing_col_path)
    with pytest.raises(ValueError, match="missing columns"):
        validate_parquet_schema(missing_col_path, "kmer_counts")


# --- spark.py ---

def test_build_spark_session_requires_valid_java_home(tmp_path, monkeypatch):
    cfg = load_config()
    monkeypatch.delenv("JAVA_HOME", raising=False)
    with pytest.raises(RuntimeError, match="JAVA_HOME is not set"):
        build_spark_session("missing-java", cfg)

    monkeypatch.setenv("JAVA_HOME", str(tmp_path / "not_a_jdk"))
    with pytest.raises(RuntimeError, match="does not contain bin/java"):
        build_spark_session("invalid-java", cfg)


def test_build_spark_session_local_event_log_and_spark_df_check(tmp_path):
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        active.stop()

    cfg = load_config()
    cfg["storage_root"] = str(tmp_path)
    event_dir = tmp_path / "events"
    spark = build_spark_session(
        "phase0-test",
        cfg,
        partitions=2,
        event_log_dir=event_dir,
        overrides={"spark.app.testFlag": "enabled"},
    )
    try:
        assert spark.conf.get("spark.eventLog.enabled") == "true"
        assert spark.conf.get("spark.sql.shuffle.partitions") == "2"
        assert spark.conf.get("spark.app.testFlag") == "enabled"

        spark_df = spark.createDataFrame([("AAA", 2), ("CCC", 1)], ["kmer", "count"])
        assert_kmer_counts_equal(spark_df, {"AAA": 2, "CCC": 1})
    finally:
        spark.stop()

    event_files = [p for p in event_dir.iterdir() if p.is_file() and p.stat().st_size > 0]
    assert event_files, "Expected Spark to write at least one non-empty event log file"


# --- generate_fixtures.py ---

def test_generate_all_fixtures_schemas_and_invariants(tmp_path):
    result = generate_all_fixtures(tmp_path, k=5)
    root = Path(result["storage_root"])

    # Validate all 10 Parquet schemas.
    validate_parquet_schema(paths.processed_samples_dir(root), "samples")
    validate_parquet_schema(paths.processed_runs_dir(root), "runs")
    validate_parquet_schema(paths.quality_reports_dir(root), "quality_reports")
    for run_id in result["dataset_manifest"]["run_ids"]:
        validate_parquet_schema(paths.run_sequences_dir(root, run_id), "sequences")
    validate_parquet_schema(
        paths.kmer_counts_dir(root, DATASET_ID, 5, "reference"), "kmer_counts"
    )
    for sample_id in result["sample_counts"]:
        validate_parquet_schema(
            paths.sample_counts_dir(root, DATASET_ID, 5, sample_id), "sample_counts"
        )
    validate_parquet_schema(paths.sample_summary_path(root), "sample_summary")
    validate_parquet_schema(paths.kmer_spectrum_path(root), "kmer_spectrum")
    validate_parquet_schema(paths.experiments_path(root), "experiments")
    validate_parquet_schema(paths.stages_path(root), "stages")

    # Verify ingestion manifest MD5 checksums against written FASTQ.gz files.
    ingestion = json.loads(Path(paths.ingestion_manifest_path(root)).read_text(encoding="utf-8"))
    assert len(ingestion["runs"]) == 2
    for entry in ingestion["runs"]:
        gz_bytes = (root / entry["local_rel_path"]).read_bytes()
        assert len(gz_bytes) == entry["file_size_bytes"]
        assert hashlib.md5(gz_bytes).hexdigest() == entry["md5_expected"]

    # Verify dataset manifest loads cleanly.
    loaded_manifest = load_dataset_manifest(paths.dataset_manifest_path(root, DATASET_ID))
    assert len(resolve_sequence_paths(loaded_manifest, root)) == 3

    # Verify sum of per-sample counts equals global counts.
    merged: dict[str, int] = {}
    for counts in result["sample_counts"].values():
        for kmer, count in counts.items():
            merged[kmer] = merged.get(kmer, 0) + count
    assert_kmer_counts_equal(merged, result["global_counts"])
    assert result["sample_counts"]["SYN_SAMPLE_3"] == {}

    # Verify spectrum invariant: sum(frequency * num_distinct_kmers) == total_kmers.
    summary_rows = pq.read_table(paths.sample_summary_path(root)).to_pylist()
    spectrum_rows = pq.read_table(paths.kmer_spectrum_path(root)).to_pylist()
    for row in summary_rows:
        sample_id = row["sample_id"]
        spec_total = sum(
            s["frequency"] * s["num_distinct_kmers"]
            for s in spectrum_rows
            if s["sample_id"] == sample_id
        )
        assert spec_total == row["total_kmers"]

    # Verify benchmark fixtures include OK, OOM, and TIMEOUT rows.
    exp_rows = pq.read_table(paths.experiments_path(root)).to_pylist()
    statuses = {row["status"] for row in exp_rows}
    assert {"OK", "OOM", "TIMEOUT"}.issubset(statuses)


def test_generate_fixtures_cli_smoke(tmp_path):
    out_dir = tmp_path / "cli_storage"
    proc = subprocess.run(
        [sys.executable, "tests/fixtures/generate_fixtures.py", "--output", str(out_dir), "--k", "5"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert "Generated synthetic fixtures" in proc.stdout
    assert Path(paths.dataset_manifest_path(out_dir, DATASET_ID)).is_file()
