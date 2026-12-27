"""Unit and integration tests for Phase 2 preprocessing pipeline."""

import gzip
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

import pyarrow.parquet as pq
import pytest

from preprocessing.conversion import (
    build_dataset_manifest,
    convert_run_to_parquet,
    run_preprocessing_pipeline,
)
from preprocessing.fastq import iter_fastq_records, validate_fastq_record
from preprocessing.integration import load_and_reconcile_samples, write_samples_table
from preprocessing.quality import (
    finalize_quality_report,
    init_quality_stats,
    record_invalid_read,
    update_quality_stats,
)
from src.common import paths
from src.common.datasets import load_dataset_manifest, resolve_sequence_paths
from src.common.kmer_utils import assert_kmer_counts_equal, count_kmers_reference
from src.common.schemas import validate_parquet_schema
from tests.fixtures.generate_fixtures import SYNTHETIC_RUN_READS, generate_all_fixtures


def _write_gz(path: Path, text: str) -> tuple[int, str]:
    """Write deterministic gzipped text and return (compressed_bytes, md5_hex)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as raw_handle:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_handle, mtime=0) as gz:
            gz.write(text.encode("utf-8"))
    gz_bytes = path.read_bytes()
    return len(gz_bytes), hashlib.md5(gz_bytes).hexdigest()


# --- fastq.py ---


def test_fastq_parser_valid_invalid_truncated_and_corrupt(tmp_path):
    assert validate_fastq_record("@r1 desc", "acgtn", "+", "IIIII") == (
        "r1",
        "ACGTN",
        "IIIII",
    )
    assert validate_fastq_record("no_at", "ACGT", "+", "IIII") is None
    assert validate_fastq_record("@", "ACGT", "+", "IIII") is None
    assert validate_fastq_record("@r1", "ACGT", "no_plus", "IIII") is None
    assert validate_fastq_record("@r1", "ACGT", "+", "III") is None
    assert validate_fastq_record("@r1", "AC12", "+", "IIII") is None

    fastq_text = (
        "@r1 extra_header\nacgtNNtgca\n+\nIIIIIIIIII\n"
        "@r2\nACGTACGT\n+\nIIIIIIII\n"
        "@r2\nACGTACGT\n+\nIIIIIIII\n"  # Duplicate read must be preserved.
        "bad_header\nACGT\n+\nIIII\n"
        "@bad_len\nACGT\n+\nII\n"
        "@truncated_eof\nACGT\n"  # Truncated record (< 4 lines at EOF).
    )
    gz_path = tmp_path / "sample.fastq.gz"
    _write_gz(gz_path, fastq_text)

    parsed = list(iter_fastq_records(gz_path))
    valid = [rec for rec, _ in parsed if rec is not None]
    invalid_count = sum(1 for rec, _ in parsed if rec is None)
    total_raw_bytes = sum(nbytes for _, nbytes in parsed)

    assert valid == [
        ("r1", "ACGTNNTGCA", "IIIIIIIIII"),
        ("r2", "ACGTACGT", "IIIIIIII"),
        ("r2", "ACGTACGT", "IIIIIIII"),
    ]
    assert invalid_count == 3
    assert total_raw_bytes == len(fastq_text.encode("utf-8"))

    corrupt_gz = tmp_path / "corrupt.fastq.gz"
    corrupt_gz.write_bytes(b"not a valid gzip stream")
    with pytest.raises(ValueError, match="Corrupt FASTQ gzip"):
        list(iter_fastq_records(corrupt_gz))


# --- quality.py ---


def test_quality_stats_metrics_and_empty_run():
    stats = init_quality_stats("RUN_1", "SMP_1")
    update_quality_stats(stats, "ACGT", "IIII")  # Phred 40
    update_quality_stats(stats, "ACNNTG", "555555")  # Phred 20 ('5' = 53 -> 53 - 33)
    record_invalid_read(stats)

    report = finalize_quality_report(stats)
    assert report["total_reads"] == 3
    assert report["valid_reads"] == 2
    assert report["invalid_reads"] == 1
    assert report["total_bases"] == 10
    assert report["ambiguous_bases"] == 2
    assert report["min_read_length"] == 4
    assert report["max_read_length"] == 6
    assert report["mean_read_length"] == 5.0
    # Weighted mean Phred: (4*40 + 6*20) / 10 = 28.0
    assert report["mean_phred_score"] == 28.0
    assert json.loads(report["length_histogram_json"]) == {"4": 1, "6": 1}

    empty_stats = init_quality_stats("RUN_EMPTY", "SMP_1")
    record_invalid_read(empty_stats)
    empty_report = finalize_quality_report(empty_stats)
    assert empty_report["total_reads"] == 1
    assert empty_report["valid_reads"] == 0
    assert empty_report["min_read_length"] == 0
    assert empty_report["mean_read_length"] == 0.0
    assert empty_report["max_read_length"] == 0
    assert empty_report["mean_phred_score"] == 0.0
    assert empty_report["length_histogram_json"] == "{}"


# --- integration.py ---


def test_integration_reconcile_flat_aliases_and_missing_values(tmp_path):
    raw_samples = [
        {
            "sample_accession": "ERS100",
            "marine_region": "Indian Ocean",
            "lat": "-10.5",
            "lon": "75.25",
            "depth": "NA",
            "temperature": "not collected",
            "collection_date": "2024-01-10",
        },
        {
            "sample_id": "ERS200",
            "ocean": "Mediterranean Sea",
            "latitude": 41.38,
            "longitude": 2.18,
            "depth": 5.0,
            "temperature": 19.4,
            "collection_date": "",
        },
        {
            "sample_id": "SAMEA2591098",
            "ocean": "(search radius=5 degree) Marine Ecoregion:Adriatic Sea (MRGID:3314), Marine Ecoregion:Ionian Sea (MRGID:3351)",
            "latitude": 42.17,
            "longitude": 17.73,
            "depth": 55.0,
            "temperature": 15.19,
            "collection_date": "2009-11-18",
        },
        {
            "sample_id": "SAMEA2622097",
            "ocean": None,
            "environment_biome": "marine biome (ENVO:00000447)",
            "latitude": -13.0,
            "longitude": -95.98,
            "depth": 5.0,
            "temperature": 25.25,
            "collection_date": "2011-04-15",
        },
    ]
    samples_json = tmp_path / "ena_samples.json"
    samples_json.write_text(json.dumps(raw_samples), encoding="utf-8")

    rows = load_and_reconcile_samples(
        samples_json, required_sample_ids=["ERS100", "ERS300"]
    )
    by_id = {row["sample_id"]: row for row in rows}
    assert set(by_id) == {"ERS100", "ERS200", "ERS300", "SAMEA2591098", "SAMEA2622097"}

    assert by_id["ERS100"]["ocean"] == "Indian Ocean"
    assert by_id["ERS100"]["latitude"] == -10.5
    assert by_id["ERS100"]["longitude"] == 75.25
    assert by_id["ERS100"]["depth"] is None
    assert by_id["ERS100"]["temperature"] is None

    assert by_id["ERS200"]["collection_date"] is None
    assert by_id["SAMEA2591098"]["ocean"] == "Adriatic Sea"
    # Missing ocean must stay None rather than falling back to environment_biome.
    assert by_id["SAMEA2622097"]["ocean"] is None
    # Unmatched required sample gets null environmental fields.
    assert by_id["ERS300"] == {
        "sample_id": "ERS300",
        "ocean": None,
        "latitude": None,
        "longitude": None,
        "depth": None,
        "temperature": None,
        "collection_date": None,
    }

    out_dir = tmp_path / "processed_samples"
    write_samples_table(rows, out_dir)
    validate_parquet_schema(out_dir, "samples")


# --- conversion.py (end-to-end on Phase 0 raw fixtures) ---


def test_pipeline_on_phase0_raw_fixtures_schemas_and_kmer_equivalence(tmp_path):
    fixture_root = tmp_path / "fixtures"
    generate_all_fixtures(fixture_root, k=5)

    # Copy only raw/ into a clean workspace to test Phase 2 in full isolation.
    work_root = tmp_path / "work"
    shutil.copytree(fixture_root / "raw", work_root / "raw")

    summary = run_preprocessing_pipeline(
        work_root,
        chunk_size=3,  # Small chunk size forces multiple ParquetWriter flushes.
        dataset_id="dev_test",
        dataset_description="Preprocessed from Phase 0 raw fixtures",
    )
    assert summary["runs_processed"] == 2
    assert summary["samples_written"] == 3

    validate_parquet_schema(paths.processed_samples_dir(work_root), "samples")
    validate_parquet_schema(paths.processed_runs_dir(work_root), "runs")
    validate_parquet_schema(paths.quality_reports_dir(work_root), "quality_reports")
    for run_id in ("SYN_RUN_1", "SYN_RUN_2"):
        validate_parquet_schema(paths.run_sequences_dir(work_root, run_id), "sequences")

    qc_by_run = {
        row["run_id"]: row
        for row in pq.read_table(paths.quality_reports_dir(work_root)).to_pylist()
    }
    assert qc_by_run["SYN_RUN_1"]["total_reads"] == 8
    assert qc_by_run["SYN_RUN_1"]["valid_reads"] == 7
    assert qc_by_run["SYN_RUN_1"]["invalid_reads"] == 1
    assert qc_by_run["SYN_RUN_1"]["ambiguous_bases"] == 3
    assert qc_by_run["SYN_RUN_1"]["mean_phred_score"] == 40.0

    assert qc_by_run["SYN_RUN_2"]["total_reads"] == 6
    assert qc_by_run["SYN_RUN_2"]["valid_reads"] == 5
    assert qc_by_run["SYN_RUN_2"]["invalid_reads"] == 1
    assert qc_by_run["SYN_RUN_2"]["ambiguous_bases"] == 6
    assert qc_by_run["SYN_RUN_2"]["mean_phred_score"] == 40.0

    manifest = load_dataset_manifest(paths.dataset_manifest_path(work_root, "dev_test"))
    assert manifest["run_ids"] == ["SYN_RUN_1", "SYN_RUN_2"]
    assert manifest["total_reads"] == 12
    assert manifest["total_bases"] == 110
    assert manifest["total_uncompressed_bytes"] > manifest["total_compressed_bytes"] > 0

    # Verify k-mer counts over processed sequences match Phase 0 reference ground truth.
    resolved_paths = resolve_sequence_paths(manifest, work_root)
    processed_seqs: list[str] = []
    for seq_dir in resolved_paths:
        table = pq.read_table(seq_dir)
        seqs = table.column("sequence").to_pylist()
        assert all(s == s.upper() for s in seqs)
        processed_seqs.extend(seqs)

    expected_seqs = [
        seq
        for run_id in ("SYN_RUN_1", "SYN_RUN_2")
        for _, seq in SYNTHETIC_RUN_READS[run_id][1]
    ]
    assert_kmer_counts_equal(
        count_kmers_reference(processed_seqs, k=5),
        count_kmers_reference(expected_seqs, k=5),
    )


def test_paired_end_run_aggregation_empty_run_and_md5_check(tmp_path):
    r1_rel = "raw/sequences/PAIR_1_1.fastq.gz"
    r2_rel = "raw/sequences/PAIR_1_2.fastq.gz"
    r1_text = "@p1/1\nACGTACGT\n+\nIIIIIIII\n"
    r2_text = "@p1/2\nTGCANNAA\n+\n55555555\nbad_header\nACGT\n+\nIIII\n"

    size1, md5_1 = _write_gz(tmp_path / r1_rel, r1_text)
    size2, md5_2 = _write_gz(tmp_path / r2_rel, r2_text)

    entries = [
        {
            "run_id": "PAIR_1",
            "sample_id": "SMP_P1",
            "source_url": "ftp://example.org/PAIR_1_1.fastq.gz",
            "local_rel_path": r1_rel,
            "file_size_bytes": size1,
            "md5_expected": md5_1,
            "md5_verified": True,
            "truncated_reads": None,
        },
        {
            "run_id": "PAIR_1",
            "sample_id": "SMP_P1",
            "source_url": "ftp://example.org/PAIR_1_2.fastq.gz",
            "local_rel_path": r2_rel,
            "file_size_bytes": size2,
            "md5_expected": md5_2,
            "md5_verified": True,
            "truncated_reads": None,
        },
    ]

    run_row, qc_row = convert_run_to_parquet(
        "PAIR_1", "SMP_P1", entries, tmp_path, chunk_size=1, verify_md5=True
    )
    validate_parquet_schema(paths.run_sequences_dir(tmp_path, "PAIR_1"), "sequences")
    seq_table = pq.read_table(paths.run_sequences_dir(tmp_path, "PAIR_1"))
    assert seq_table.num_rows == 2

    assert run_row["file_size_compressed"] == size1 + size2
    assert run_row["file_size_uncompressed"] == len(r1_text) + len(r2_text)
    assert run_row["num_reads"] == 2
    assert run_row["num_bases"] == 16
    assert run_row["source_url"] == (
        "ftp://example.org/PAIR_1_1.fastq.gz;ftp://example.org/PAIR_1_2.fastq.gz"
    )
    assert run_row["checksum"] == f"{md5_1};{md5_2}"

    assert qc_row["total_reads"] == 3
    assert qc_row["valid_reads"] == 2
    assert qc_row["invalid_reads"] == 1
    assert qc_row["ambiguous_bases"] == 2
    assert qc_row["mean_phred_score"] == 30.0

    # MD5 mismatch fails fast when verified on a full file.
    bad_entries = [dict(entries[0], md5_expected="0" * 32)]
    with pytest.raises(ValueError, match="MD5 mismatch"):
        convert_run_to_parquet("PAIR_1", "SMP_P1", bad_entries, tmp_path, verify_md5=True)

    # Truncated dev slices cannot match full-archive MD5, so verify_md5=True skips them.
    truncated_entries = [
        dict(entries[0], md5_expected="0" * 32, md5_verified=False, truncated_reads=1)
    ]
    trunc_run, trunc_qc = convert_run_to_parquet(
        "PAIR_TRUNC", "SMP_P1", truncated_entries, tmp_path, verify_md5=True
    )
    assert trunc_run["num_reads"] == 1
    assert trunc_qc["valid_reads"] == 1

    # Zero valid reads still produces an empty schema-valid Parquet file.
    empty_rel = "raw/sequences/EMPTY_1.fastq.gz"
    size_e, md5_e = _write_gz(tmp_path / empty_rel, "bad_header\nACGT\n+\nIIII\n")
    empty_run, empty_qc = convert_run_to_parquet(
        "EMPTY_1",
        "SMP_E",
        [
            {
                "run_id": "EMPTY_1",
                "sample_id": "SMP_E",
                "source_url": "ftp://example.org/EMPTY_1.fastq.gz",
                "local_rel_path": empty_rel,
                "file_size_bytes": size_e,
                "md5_expected": md5_e,
                "md5_verified": True,
                "truncated_reads": None,
            }
        ],
        tmp_path,
    )
    validate_parquet_schema(paths.run_sequences_dir(tmp_path, "EMPTY_1"), "sequences")
    assert pq.read_table(paths.run_sequences_dir(tmp_path, "EMPTY_1")).num_rows == 0
    assert empty_run["num_reads"] == 0
    assert empty_qc["valid_reads"] == 0
    assert empty_qc["invalid_reads"] == 1


def test_build_dataset_manifest_subset_errors_and_cli_smoke(tmp_path):
    fixture_root = tmp_path / "fixtures"
    generate_all_fixtures(fixture_root, k=5)

    work_root = tmp_path / "cli_work"
    shutil.copytree(fixture_root / "raw", work_root / "raw")

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "preprocessing.conversion",
            "--storage-root",
            str(work_root),
            "--dataset-id",
            "cli_subset",
            "--run-ids",
            "SYN_RUN_1",
            "--description",
            "Single-run CLI test",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert "Preprocessed 2 run(s)" in proc.stdout

    subset_manifest = load_dataset_manifest(
        paths.dataset_manifest_path(work_root, "cli_subset")
    )
    assert subset_manifest["run_ids"] == ["SYN_RUN_1"]
    assert subset_manifest["sequence_paths"] == ["processed/sequences/run_id=SYN_RUN_1"]

    with pytest.raises(ValueError, match="Unknown run_id"):
        build_dataset_manifest(work_root, "bad_ds", run_ids=["DOES_NOT_EXIST"])
