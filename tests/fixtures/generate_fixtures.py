"""Deterministic synthetic fixture generator covering all MASTER_PLAN.md §4 schemas.

Usage:
    uv run python tests/fixtures/generate_fixtures.py --output ./storage --k 5
"""

import argparse
from collections import Counter
import csv
import gzip
import hashlib
import json
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

# Ensure the repository root is importable when running this script directly.
REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.common import paths
from src.common.datasets import save_dataset_manifest
from src.common.kmer_utils import count_kmers_reference
from src.common.schemas import get_schema

DATASET_ID = "synthetic_dev"
TIMESTAMP = "2026-12-21T12:00:00Z"

SYNTHETIC_SAMPLES = [
    {
        "sample_id": "SYN_SAMPLE_1",
        "ocean": "Mediterranean Sea",
        "latitude": 41.38,
        "longitude": 2.18,
        "depth": 5.0,
        "temperature": 19.4,
        "collection_date": "2023-06-15",
    },
    {
        "sample_id": "SYN_SAMPLE_2",
        "ocean": "North Atlantic Ocean",
        "latitude": 48.20,
        "longitude": -16.50,
        "depth": 50.0,
        "temperature": 13.8,
        "collection_date": "2023-07-02",
    },
    {
        # Missing depth and temperature test nullable environmental metadata.
        "sample_id": "SYN_SAMPLE_3",
        "ocean": "Pacific Ocean",
        "latitude": -12.05,
        "longitude": -135.40,
        "depth": None,
        "temperature": None,
        "collection_date": "2023-08-19",
    },
]

# Reads intentionally exercise reverse complements, palindromes, lowercase, N-splits,
# short reads, duplicates, and a sample yielding zero valid k-mers (SYN_RUN_3).
SYNTHETIC_RUN_READS: dict[str, tuple[str, list[tuple[str, str]]]] = {
    "SYN_RUN_1": (
        "SYN_SAMPLE_1",
        [
            ("r1_001", "ATGATGCA"),       # Example from SPEC.md §2
            ("r1_002", "TGCATCAT"),       # Reverse complement of ATGATGCA
            ("r1_003", "acgtacgt"),       # Lowercase + DNA palindrome ACGT
            ("r1_004", "AACCGGTT"),       # Symmetric sequence
            ("r1_005", "ATGATGCA"),       # Duplicate read (must be preserved)
            ("r1_006", "ACGTNNNTGCA"),    # Ambiguous N run in the middle
            ("r1_007", "ATG"),            # Shorter than k=5
        ],
    ),
    "SYN_RUN_2": (
        "SYN_SAMPLE_2",
        [
            ("r2_001", "CCGGTTAACCGG"),
            ("r2_002", "NNNATGCTANNN"),   # Leading and trailing ambiguous bases
            ("r2_003", "atgctagctagc"),   # Lowercase sequence
            ("r2_004", "GCTAGCTA"),
            ("r2_005", "CCGGTTAACCGG"),   # Duplicate read (must be preserved)
        ],
    ),
    "SYN_RUN_3": (
        "SYN_SAMPLE_3",
        [
            ("r3_001", "NNNNNNNNNN"),     # Only ambiguous bases -> 0 valid k-mers
            ("r3_002", "ACG"),            # Shorter than k=5 -> 0 valid k-mers
        ],
    ),
}

# Raw FASTQ files intentionally contain one bad record per file for QC tests.
RAW_FASTQ_BAD_RECORDS: dict[str, str] = {
    "SYN_RUN_1": "bad_header_no_at\nACGTACGT\n+\nIIIIIIII\n",
    "SYN_RUN_2": "@r2_bad_len\nACGTACGT\n+\nIIII\n",
}


def _write_parquet(rows: list[dict], table_name: str, destination: str | Path) -> Path:
    schema = get_schema(table_name)
    out_path = Path(destination)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if rows:
        columns = {field.name: [row[field.name] for row in rows] for field in schema}
    else:
        columns = {field.name: [] for field in schema}
    table = pa.table(columns, schema=schema)
    pq.write_table(table, out_path)
    return out_path


def _write_raw_fixtures(storage_root: Path) -> dict[str, dict]:
    """Write raw FASTQ.gz files, ENA metadata mocks, and ingestion_manifest.json."""
    raw_info: dict[str, dict] = {}
    manifest_runs: list[dict] = []
    tsv_rows: list[dict] = []

    raw_seq_dir = Path(paths.raw_sequences_dir(storage_root))
    raw_seq_dir.mkdir(parents=True, exist_ok=True)

    for run_id, bad_record in RAW_FASTQ_BAD_RECORDS.items():
        sample_id, reads = SYNTHETIC_RUN_READS[run_id]
        lines = [
            f"@{read_id}\n{sequence}\n+\n{'I' * len(sequence)}\n"
            for read_id, sequence in reads
        ]
        lines.append(bad_record)
        payload = "".join(lines).encode("utf-8")

        rel_path = f"raw/sequences/{run_id}.fastq.gz"
        gz_path = storage_root / rel_path
        # Use mtime=0 for deterministic gzip bytes and MD5 across runs.
        with gz_path.open("wb") as raw_handle:
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw_handle, mtime=0) as gz:
                gz.write(payload)

        gz_bytes = gz_path.read_bytes()
        md5_hex = hashlib.md5(gz_bytes).hexdigest()
        source_url = f"ftp://ftp.sra.ebi.ac.uk/vol1/fastq/SYN/{run_id}/{run_id}.fastq.gz"

        raw_info[run_id] = {
            "source_url": source_url,
            "compressed_bytes": len(gz_bytes),
            "uncompressed_bytes": len(payload),
            "md5": md5_hex,
            "invalid_reads": 1,
        }
        manifest_runs.append(
            {
                "run_id": run_id,
                "sample_id": sample_id,
                "source_url": source_url,
                "local_rel_path": rel_path,
                "file_size_bytes": len(gz_bytes),
                "md5_expected": md5_hex,
                "md5_verified": True,
                "truncated_reads": None,
                "downloaded_at": TIMESTAMP,
            }
        )
        tsv_rows.append(
            {
                "run_accession": run_id,
                "sample_accession": sample_id,
                "fastq_ftp": source_url.removeprefix("ftp://"),
                "fastq_bytes": str(len(gz_bytes)),
                "fastq_md5": md5_hex,
            }
        )

    meta_dir = Path(paths.raw_metadata_dir(storage_root))
    meta_dir.mkdir(parents=True, exist_ok=True)
    with Path(paths.ena_runs_path(storage_root)).open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=["run_accession", "sample_accession", "fastq_ftp", "fastq_bytes", "fastq_md5"],
            delimiter="\t",
        )
        writer.writeheader()
        writer.writerows(tsv_rows)

    Path(paths.ena_samples_path(storage_root)).write_text(
        json.dumps(SYNTHETIC_SAMPLES, indent=2) + "\n", encoding="utf-8"
    )

    manifest_path = Path(paths.ingestion_manifest_path(storage_root))
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(
        json.dumps({"version": 1, "runs": manifest_runs}, indent=2) + "\n",
        encoding="utf-8",
    )
    return raw_info


def _write_processed_fixtures(storage_root: Path, raw_info: dict[str, dict]) -> tuple[dict, list[str]]:
    """Write samples, runs, sequences, quality_reports, and dataset manifest."""
    _write_parquet(
        SYNTHETIC_SAMPLES,
        "samples",
        paths.join_storage_path(paths.processed_samples_dir(storage_root), "samples.parquet"),
    )

    run_rows: list[dict] = []
    qc_rows: list[dict] = []
    all_sequences: list[str] = []
    sequence_rel_paths: list[str] = []

    for run_id, (sample_id, reads) in SYNTHETIC_RUN_READS.items():
        seq_rows = [
            {
                "read_id": read_id,
                "run_id": run_id,
                "sample_id": sample_id,
                "sequence": sequence,
            }
            for read_id, sequence in reads
        ]
        # Keep run_id inside the Parquet file so readers need no Hive basePath option.
        _write_parquet(
            seq_rows,
            "sequences",
            paths.join_storage_path(paths.run_sequences_dir(storage_root, run_id), "part-0.parquet"),
        )
        sequence_rel_paths.append(f"processed/sequences/run_id={run_id}")

        lengths = [len(seq) for _, seq in reads]
        num_bases = sum(lengths)
        ambiguous_bases = sum(
            1 for _, seq in reads for base in seq.upper() if base not in "ACGT"
        )
        all_sequences.extend(seq for _, seq in reads)

        info = raw_info.get(run_id)
        if info:
            source_url = info["source_url"]
            compressed_bytes = info["compressed_bytes"]
            uncompressed_bytes = info["uncompressed_bytes"]
            checksum = info["md5"]
            invalid_reads = info["invalid_reads"]
        else:
            # SYN_RUN_3 has no raw FASTQ file; synthesize consistent metadata values.
            source_url = f"synthetic://processed/{run_id}"
            compressed_bytes = num_bases
            uncompressed_bytes = num_bases
            checksum = hashlib.md5(run_id.encode("utf-8")).hexdigest()
            invalid_reads = 0

        run_rows.append(
            {
                "run_id": run_id,
                "sample_id": sample_id,
                "source_url": source_url,
                "file_size_compressed": compressed_bytes,
                "file_size_uncompressed": uncompressed_bytes,
                "num_reads": len(reads),
                "num_bases": num_bases,
                "checksum": checksum,
            }
        )
        hist = {str(length): count for length, count in sorted(Counter(lengths).items())}
        qc_rows.append(
            {
                "run_id": run_id,
                "sample_id": sample_id,
                "total_reads": len(reads) + invalid_reads,
                "valid_reads": len(reads),
                "invalid_reads": invalid_reads,
                "total_bases": num_bases,
                "ambiguous_bases": ambiguous_bases,
                "min_read_length": min(lengths),
                "mean_read_length": float(num_bases / len(reads)),
                "max_read_length": max(lengths),
                "mean_phred_score": 40.0,  # 'I' corresponds to Phred+33 score 40.
                "length_histogram_json": json.dumps(hist),
            }
        )

    _write_parquet(
        run_rows,
        "runs",
        paths.join_storage_path(paths.processed_runs_dir(storage_root), "runs.parquet"),
    )
    _write_parquet(
        qc_rows,
        "quality_reports",
        paths.join_storage_path(paths.quality_reports_dir(storage_root), "quality_reports.parquet"),
    )

    manifest = {
        "dataset_id": DATASET_ID,
        "description": "Deterministic synthetic Tara-like dataset for local unit tests",
        "run_ids": list(SYNTHETIC_RUN_READS),
        "sequence_paths": sequence_rel_paths,
        "total_compressed_bytes": sum(r["file_size_compressed"] for r in run_rows),
        "total_uncompressed_bytes": sum(r["file_size_uncompressed"] for r in run_rows),
        "total_reads": sum(r["num_reads"] for r in run_rows),
        "total_bases": sum(r["num_bases"] for r in run_rows),
    }
    save_dataset_manifest(manifest, paths.dataset_manifest_path(storage_root, DATASET_ID))
    return manifest, all_sequences


def _write_kmer_and_genomic_fixtures(
    storage_root: Path, all_sequences: list[str], k: int
) -> tuple[dict[str, int], dict[str, dict[str, int]]]:
    """Write global reference counts, per-sample counts, summary, and spectrum."""
    global_counts = count_kmers_reference(all_sequences, k)
    global_rows = [
        {"kmer": kmer, "count": count}
        for kmer, count in sorted(global_counts.items())
    ]
    _write_parquet(
        global_rows,
        "kmer_counts",
        paths.join_storage_path(
            paths.kmer_counts_dir(storage_root, DATASET_ID, k, "reference"),
            "part-0.parquet",
        ),
    )

    sample_sequences: dict[str, list[str]] = {s["sample_id"]: [] for s in SYNTHETIC_SAMPLES}
    for sample_id, reads in SYNTHETIC_RUN_READS.values():
        sample_sequences[sample_id].extend(seq for _, seq in reads)

    sample_counts_map: dict[str, dict[str, int]] = {}
    summary_rows: list[dict] = []
    spectrum_rows: list[dict] = []

    for sample_id, seqs in sample_sequences.items():
        counts = count_kmers_reference(seqs, k)
        sample_counts_map[sample_id] = counts
        rows = [{"kmer": kmer, "count": count} for kmer, count in sorted(counts.items())]
        _write_parquet(
            rows,
            "sample_counts",
            paths.join_storage_path(
                paths.sample_counts_dir(storage_root, DATASET_ID, k, sample_id),
                "part-0.parquet",
            ),
        )

        total_kmers = sum(counts.values())
        distinct_kmers = len(counts)
        singleton_kmers = sum(1 for count in counts.values() if count == 1)
        singleton_ratio = float(singleton_kmers / distinct_kmers) if distinct_kmers else 0.0
        top_kmers = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:10]

        summary_rows.append(
            {
                "dataset_id": DATASET_ID,
                "k": k,
                "sample_id": sample_id,
                "total_kmers": total_kmers,
                "distinct_kmers": distinct_kmers,
                "singleton_kmers": singleton_kmers,
                "singleton_ratio": singleton_ratio,
                "top_kmers_json": json.dumps(
                    [{"kmer": kmer, "count": count} for kmer, count in top_kmers]
                ),
            }
        )

        freq_histogram = Counter(counts.values())
        for frequency, num_distinct in sorted(freq_histogram.items()):
            spectrum_rows.append(
                {
                    "dataset_id": DATASET_ID,
                    "k": k,
                    "sample_id": sample_id,
                    "frequency": frequency,
                    "num_distinct_kmers": num_distinct,
                }
            )

    _write_parquet(summary_rows, "sample_summary", paths.sample_summary_path(storage_root))
    _write_parquet(spectrum_rows, "kmer_spectrum", paths.kmer_spectrum_path(storage_root))
    return global_counts, sample_counts_map


def _make_experiment_row(
    *,
    experiment_id: str,
    engine: str,
    manifest: dict,
    k: int,
    total_kmers: int,
    distinct_kmers: int,
    workers: int,
    cores: int,
    partitions: int,
    execution_time_sec: float | None,
    status: str = "OK",
    m: int | None = None,
    partitioning_mode: str | None = None,
    use_numba: bool | None = None,
    jit_warmup_sec: float = 0.0,
    sampling_time_sec: float = 0.0,
    shuffle_read_bytes: int = 0,
    shuffle_write_bytes: int = 0,
    disk_spill_bytes: int = 0,
    stage_count: int = 0,
    task_count: int = 0,
    error_message: str = "",
    spark_app_id: str | None = None,
) -> dict:
    if execution_time_sec and execution_time_sec > 0:
        tp_bytes = manifest["total_uncompressed_bytes"] / execution_time_sec
        tp_bases = manifest["total_bases"] / execution_time_sec
        tp_kmers = total_kmers / execution_time_sec
    else:
        tp_bytes = 0.0
        tp_bases = 0.0
        tp_kmers = 0.0

    is_ok = status == "OK"
    return {
        "experiment_id": experiment_id,
        "run_timestamp": TIMESTAMP,
        "engine": engine,
        "dataset_id": manifest["dataset_id"],
        "dataset_size_compressed_bytes": manifest["total_compressed_bytes"],
        "dataset_size_uncompressed_bytes": manifest["total_uncompressed_bytes"],
        "total_bases": manifest["total_bases"],
        "total_kmers": total_kmers if is_ok else 0,
        "distinct_kmers": distinct_kmers if is_ok else 0,
        "k": k,
        "m": m,
        "partitioning_mode": partitioning_mode,
        "use_numba": use_numba,
        "workers": workers,
        "cores": cores,
        "executor_memory": "2g",
        "partitions": partitions,
        "repetition": 1,
        "execution_time_sec": execution_time_sec,
        "jit_warmup_sec": jit_warmup_sec,
        "sampling_time_sec": sampling_time_sec,
        "throughput_bytes_sec": float(tp_bytes),
        "throughput_bases_sec": float(tp_bases),
        "throughput_kmers_sec": float(tp_kmers),
        "shuffle_read_bytes": shuffle_read_bytes,
        "shuffle_write_bytes": shuffle_write_bytes,
        "shuffle_remote_read_bytes": shuffle_read_bytes // 2,
        "disk_spill_bytes": disk_spill_bytes,
        "memory_spill_bytes": disk_spill_bytes,
        "stage_count": stage_count,
        "task_count": task_count,
        "failed_tasks": 0 if is_ok else 1,
        "task_duration_min_ms": 10 if task_count else 0,
        "task_duration_median_ms": 45.0 if task_count else 0.0,
        "task_duration_p95_ms": 80.0 if task_count else 0.0,
        "task_duration_max_ms": 95 if task_count else 0,
        "peak_driver_rss_mb": 256.0,
        "cluster_config": "local[*]" if workers == 1 else f"spark-{workers}w",
        "status": status,
        "error_message": error_message,
        "spark_app_id": spark_app_id,
    }


def _write_benchmark_fixtures(
    storage_root: Path, manifest: dict, global_counts: dict[str, int], k: int
) -> None:
    """Write synthetic benchmark experiment rows (including OOM/TIMEOUT) and stages."""
    total_kmers = sum(global_counts.values())
    distinct_kmers = len(global_counts)

    experiments = [
        _make_experiment_row(
            experiment_id="exp_duckdb_1w",
            engine="duckdb",
            manifest=manifest,
            k=k,
            total_kmers=total_kmers,
            distinct_kmers=distinct_kmers,
            workers=1,
            cores=4,
            partitions=1,
            execution_time_sec=0.40,
        ),
        _make_experiment_row(
            experiment_id="exp_spark_sql_1w",
            engine="spark_sql",
            manifest=manifest,
            k=k,
            total_kmers=total_kmers,
            distinct_kmers=distinct_kmers,
            workers=1,
            cores=4,
            partitions=4,
            execution_time_sec=2.40,
            shuffle_read_bytes=4096,
            shuffle_write_bytes=4096,
            stage_count=2,
            task_count=8,
            spark_app_id="local-0001",
        ),
        _make_experiment_row(
            experiment_id="exp_spark_rdd_2w",
            engine="spark_rdd",
            manifest=manifest,
            k=k,
            total_kmers=total_kmers,
            distinct_kmers=distinct_kmers,
            workers=2,
            cores=8,
            partitions=8,
            execution_time_sec=1.90,
            shuffle_read_bytes=8192,
            shuffle_write_bytes=8192,
            disk_spill_bytes=512,
            stage_count=2,
            task_count=16,
            spark_app_id="local-0002",
        ),
        _make_experiment_row(
            experiment_id="exp_fastkmer_lpt_4w",
            engine="fastkmer",
            manifest=manifest,
            k=k,
            total_kmers=total_kmers,
            distinct_kmers=distinct_kmers,
            workers=4,
            cores=16,
            partitions=8,
            execution_time_sec=0.95,
            m=3,
            partitioning_mode="lpt",
            use_numba=True,
            jit_warmup_sec=0.60,
            sampling_time_sec=0.12,
            shuffle_read_bytes=2048,
            shuffle_write_bytes=2048,
            stage_count=2,
            task_count=16,
            spark_app_id="local-0003",
        ),
        _make_experiment_row(
            experiment_id="exp_fastkmer_hash_4w",
            engine="fastkmer",
            manifest=manifest,
            k=k,
            total_kmers=total_kmers,
            distinct_kmers=distinct_kmers,
            workers=4,
            cores=16,
            partitions=8,
            execution_time_sec=1.20,
            m=3,
            partitioning_mode="hash",
            use_numba=True,
            jit_warmup_sec=0.60,
            sampling_time_sec=0.0,
            shuffle_read_bytes=2600,
            shuffle_write_bytes=2600,
            stage_count=2,
            task_count=16,
            spark_app_id="local-0004",
        ),
        _make_experiment_row(
            experiment_id="exp_spark_rdd_oom",
            engine="spark_rdd",
            manifest=manifest,
            k=k,
            total_kmers=total_kmers,
            distinct_kmers=distinct_kmers,
            workers=1,
            cores=4,
            partitions=4,
            execution_time_sec=None,
            status="OOM",
            error_message="Simulated Java heap space OOM",
            spark_app_id="local-0005",
        ),
        _make_experiment_row(
            experiment_id="exp_spark_sql_timeout",
            engine="spark_sql",
            manifest=manifest,
            k=k,
            total_kmers=total_kmers,
            distinct_kmers=distinct_kmers,
            workers=1,
            cores=4,
            partitions=4,
            execution_time_sec=None,
            status="TIMEOUT",
            error_message="Simulated experiment timeout",
            spark_app_id="local-0006",
        ),
    ]

    stages = [
        {
            "experiment_id": "exp_spark_sql_1w",
            "spark_app_id": "local-0001",
            "stage_id": 0,
            "stage_name": "parquet_scan",
            "duration_ms": 1100,
            "num_tasks": 4,
            "shuffle_read_bytes": 0,
            "shuffle_write_bytes": 4096,
            "disk_spill_bytes": 0,
            "task_duration_median_ms": 260.0,
            "task_duration_max_ms": 310,
        },
        {
            "experiment_id": "exp_spark_sql_1w",
            "spark_app_id": "local-0001",
            "stage_id": 1,
            "stage_name": "aggregate_kmers",
            "duration_ms": 1300,
            "num_tasks": 4,
            "shuffle_read_bytes": 4096,
            "shuffle_write_bytes": 0,
            "disk_spill_bytes": 0,
            "task_duration_median_ms": 300.0,
            "task_duration_max_ms": 380,
        },
        {
            "experiment_id": "exp_fastkmer_lpt_4w",
            "spark_app_id": "local-0003",
            "stage_id": 0,
            "stage_name": "superkmer_binning",
            "duration_ms": 480,
            "num_tasks": 8,
            "shuffle_read_bytes": 0,
            "shuffle_write_bytes": 2048,
            "disk_spill_bytes": 0,
            "task_duration_median_ms": 55.0,
            "task_duration_max_ms": 72,
        },
        {
            "experiment_id": "exp_fastkmer_lpt_4w",
            "spark_app_id": "local-0003",
            "stage_id": 1,
            "stage_name": "local_counting",
            "duration_ms": 470,
            "num_tasks": 8,
            "shuffle_read_bytes": 2048,
            "shuffle_write_bytes": 0,
            "disk_spill_bytes": 0,
            "task_duration_median_ms": 52.0,
            "task_duration_max_ms": 68,
        },
    ]

    _write_parquet(experiments, "experiments", paths.experiments_path(storage_root))
    _write_parquet(stages, "stages", paths.stages_path(storage_root))


def generate_all_fixtures(output_root: str | Path, k: int = 5) -> dict:
    """Populate output_root with all synthetic raw, processed, and result fixtures."""
    storage_root = Path(output_root)
    raw_info = _write_raw_fixtures(storage_root)
    manifest, all_sequences = _write_processed_fixtures(storage_root, raw_info)
    global_counts, sample_counts = _write_kmer_and_genomic_fixtures(
        storage_root, all_sequences, k
    )
    _write_benchmark_fixtures(storage_root, manifest, global_counts, k)
    paths.ensure_local_dir(paths.spark_event_logs_dir(storage_root))

    return {
        "storage_root": str(storage_root),
        "dataset_manifest": manifest,
        "global_counts": global_counts,
        "sample_counts": sample_counts,
        "k": k,
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate synthetic fixtures matching the shared storage layout."
    )
    parser.add_argument(
        "--output",
        required=True,
        help="Target storage root directory (e.g. ./storage).",
    )
    parser.add_argument(
        "--k",
        type=int,
        default=5,
        help="K-mer length used to generate ground-truth counts (default: 5).",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = _parse_args()
    result = generate_all_fixtures(args.output, k=args.k)
    print(
        f"Generated synthetic fixtures in {result['storage_root']} "
        f"(k={result['k']}, total_kmers={sum(result['global_counts'].values())}, "
        f"distinct_kmers={len(result['global_counts'])})"
    )
