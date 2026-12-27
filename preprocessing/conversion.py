"""FASTQ-to-Parquet conversion, preprocessing pipeline orchestration, and dataset manifests.

CLI usage:
    uv run python -m preprocessing.conversion --storage-root ./storage --dataset-id dev
"""

import argparse
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from preprocessing.fastq import iter_fastq_records
from preprocessing.integration import load_and_reconcile_samples, write_samples_table
from preprocessing.quality import (
    finalize_quality_report,
    init_quality_stats,
    record_invalid_read,
    update_quality_stats,
)
from src.common import paths
from src.common.config import load_config
from src.common.datasets import save_dataset_manifest
from src.common.schemas import get_schema

_MD5_CHUNK_BYTES = 1024 * 1024


def load_ingestion_manifest(manifest_path: str | Path) -> list[dict]:
    """Load and validate entries from raw/manifests/ingestion_manifest.json."""
    path = Path(manifest_path)
    if not path.is_file():
        raise FileNotFoundError(f"Ingestion manifest not found: {path}")

    with path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)

    if not isinstance(data, dict) or not isinstance(data.get("runs"), list):
        raise ValueError(f"Ingestion manifest must contain a 'runs' list: {path}")

    entries = data["runs"]
    if not entries:
        raise ValueError(f"Ingestion manifest contains no runs: {path}")

    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("Each ingestion manifest run entry must be a dictionary.")
        for key in ("run_id", "sample_id", "local_rel_path"):
            value = entry.get(key)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(
                    f"Ingestion manifest entry is missing non-empty '{key}': {entry}"
                )
    return entries


def _compute_file_md5(file_path: Path) -> str:
    """Compute MD5 hex digest streaming in 1 MB chunks."""
    digest = hashlib.md5()
    with file_path.open("rb") as handle:
        while chunk := handle.read(_MD5_CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def _should_verify_md5(entry: dict, verify_md5: bool) -> bool:
    """Verify MD5 for full files when requested or not yet verified during ingestion.

    Truncated dev slices cannot match the remote full-archive MD5 and are skipped.
    """
    if entry.get("truncated_reads") is not None:
        return False
    expected = entry.get("md5_expected")
    if not expected:
        return False
    return verify_md5 or entry.get("md5_verified") is False


def _write_parquet_rows(
    rows: list[dict], table_name: str, destination: str | Path
) -> Path:
    """Write row dicts to a Parquet file enforcing the shared PyArrow schema."""
    schema = get_schema(table_name)
    out_path = Path(destination)
    paths.ensure_local_dir(out_path.parent)
    columns = {field.name: [row[field.name] for row in rows] for field in schema}
    pq.write_table(pa.table(columns, schema=schema), out_path)
    return out_path


def _flush_sequence_chunk(
    writer: pq.ParquetWriter,
    read_ids: list[str],
    run_ids: list[str],
    sample_ids: list[str],
    sequences: list[str],
    schema: pa.Schema,
) -> None:
    """Write buffered sequence rows as one Arrow table and clear the buffers."""
    table = pa.table(
        {
            "read_id": read_ids,
            "run_id": run_ids,
            "sample_id": sample_ids,
            "sequence": sequences,
        },
        schema=schema,
    )
    writer.write_table(table)
    read_ids.clear()
    run_ids.clear()
    sample_ids.clear()
    sequences.clear()


def convert_run_to_parquet(
    run_id: str,
    sample_id: str,
    manifest_entries: list[dict],
    storage_root: str | Path,
    *,
    chunk_size: int = 50_000,
    verify_md5: bool = False,
) -> tuple[dict, dict]:
    """Stream one run's FASTQ.gz file(s) to Parquet and compute run/QC summary rows.

    Supports both single-end (1 file) and paired-end (2+ files sharing run_id).
    Returns (run_row, quality_report_row) conforming to SCHEMAS['runs'] and ['quality_reports'].
    """
    if chunk_size < 1:
        raise ValueError(f"chunk_size must be >= 1, got {chunk_size}.")

    # Validate file existence and optional MD5 before touching output files.
    resolved_files: list[tuple[dict, Path]] = []
    for entry in manifest_entries:
        file_path = Path(paths.join_storage_path(storage_root, entry["local_rel_path"]))
        if not file_path.is_file():
            raise FileNotFoundError(
                f"Raw FASTQ file for run '{run_id}' not found: {file_path}"
            )
        if _should_verify_md5(entry, verify_md5):
            expected_md5 = str(entry["md5_expected"]).strip().lower()
            actual_md5 = _compute_file_md5(file_path)
            if actual_md5 != expected_md5:
                raise ValueError(
                    f"MD5 mismatch for '{file_path}': "
                    f"expected {expected_md5}, got {actual_md5}"
                )
        resolved_files.append((entry, file_path))

    run_dir = Path(paths.run_sequences_dir(storage_root, run_id))
    paths.ensure_local_dir(run_dir)
    # Remove stale part files so reruns always produce a clean run directory.
    for old_part in run_dir.glob("*.parquet"):
        old_part.unlink()

    seq_schema = get_schema("sequences")
    out_file = run_dir / "part-0.parquet"

    stats = init_quality_stats(run_id, sample_id)
    compressed_bytes = 0
    uncompressed_bytes = 0
    source_urls: list[str] = []
    checksums: list[str] = []

    read_ids: list[str] = []
    run_ids: list[str] = []
    sample_ids: list[str] = []
    sequences: list[str] = []

    writer = pq.ParquetWriter(out_file, schema=seq_schema)
    try:
        for entry, file_path in resolved_files:
            compressed_bytes += file_path.stat().st_size
            if entry.get("source_url"):
                source_urls.append(str(entry["source_url"]))
            if entry.get("md5_expected"):
                checksums.append(str(entry["md5_expected"]))

            for record, record_bytes in iter_fastq_records(file_path):
                uncompressed_bytes += record_bytes
                if record is None:
                    record_invalid_read(stats)
                    continue

                read_id, sequence, quality = record
                update_quality_stats(stats, sequence, quality)

                read_ids.append(read_id)
                run_ids.append(run_id)
                sample_ids.append(sample_id)
                sequences.append(sequence)

                if len(read_ids) >= chunk_size:
                    _flush_sequence_chunk(
                        writer, read_ids, run_ids, sample_ids, sequences, seq_schema
                    )

        # Flush remaining rows, or write an empty schema-valid table if 0 reads passed QC.
        if read_ids or stats["valid_reads"] == 0:
            _flush_sequence_chunk(
                writer, read_ids, run_ids, sample_ids, sequences, seq_schema
            )
    except Exception:
        writer.close()
        if out_file.exists():
            out_file.unlink()
        raise
    else:
        writer.close()

    quality_row = finalize_quality_report(stats)
    run_row = {
        "run_id": run_id,
        "sample_id": sample_id,
        "source_url": ";".join(source_urls),
        "file_size_compressed": compressed_bytes,
        "file_size_uncompressed": uncompressed_bytes,
        "num_reads": quality_row["valid_reads"],
        "num_bases": quality_row["total_bases"],
        "checksum": ";".join(checksums),
    }
    return run_row, quality_row


def build_dataset_manifest(
    storage_root: str | Path,
    dataset_id: str,
    run_ids: list[str] | None = None,
    description: str = "",
) -> dict:
    """Build and save processed/datasets/<dataset_id>.json from processed/runs/."""
    runs_dir = paths.processed_runs_dir(storage_root)
    runs_rows = pq.read_table(runs_dir).to_pylist()
    by_run_id = {row["run_id"]: row for row in runs_rows}

    if run_ids is None:
        selected_ids = [row["run_id"] for row in runs_rows]
    else:
        # Deduplicate while preserving caller order.
        selected_ids = list(dict.fromkeys(run_ids))
        missing = [rid for rid in selected_ids if rid not in by_run_id]
        if missing:
            raise ValueError(
                f"Unknown run_id(s) for dataset '{dataset_id}': {missing}"
            )

    if not selected_ids:
        raise ValueError(f"Cannot build empty dataset manifest '{dataset_id}'.")

    selected_rows = [by_run_id[rid] for rid in selected_ids]
    manifest = {
        "dataset_id": dataset_id,
        "description": description,
        "run_ids": selected_ids,
        # Relative paths keep the manifest portable between local storage and Azure.
        "sequence_paths": [
            f"processed/sequences/run_id={rid}" for rid in selected_ids
        ],
        "total_compressed_bytes": sum(
            int(row["file_size_compressed"]) for row in selected_rows
        ),
        "total_uncompressed_bytes": sum(
            int(row["file_size_uncompressed"]) for row in selected_rows
        ),
        "total_reads": sum(int(row["num_reads"]) for row in selected_rows),
        "total_bases": sum(int(row["num_bases"]) for row in selected_rows),
    }
    save_dataset_manifest(manifest, paths.dataset_manifest_path(storage_root, dataset_id))
    return manifest


def run_preprocessing_pipeline(
    storage_root: str | Path,
    *,
    chunk_size: int = 50_000,
    verify_md5: bool = False,
    dataset_id: str | None = None,
    dataset_description: str = "",
    manifest_run_ids: list[str] | None = None,
) -> dict:
    """Run the full Phase 2 preprocessing pipeline from raw/ to processed/."""
    manifest_entries = load_ingestion_manifest(
        paths.ingestion_manifest_path(storage_root)
    )

    # Group entries by run_id so paired-end files (_1/_2) merge into one run.
    grouped_entries: dict[str, list[dict]] = {}
    sample_by_run: dict[str, str] = {}
    for entry in manifest_entries:
        run_id = entry["run_id"]
        sample_id = entry["sample_id"]
        if run_id in sample_by_run and sample_by_run[run_id] != sample_id:
            raise ValueError(
                f"Inconsistent sample_id for run '{run_id}': "
                f"'{sample_by_run[run_id]}' vs '{sample_id}'"
            )
        sample_by_run[run_id] = sample_id
        grouped_entries.setdefault(run_id, []).append(entry)

    run_rows: list[dict] = []
    quality_rows: list[dict] = []
    for run_id, entries in grouped_entries.items():
        run_row, quality_row = convert_run_to_parquet(
            run_id,
            sample_by_run[run_id],
            entries,
            storage_root,
            chunk_size=chunk_size,
            verify_md5=verify_md5,
        )
        run_rows.append(run_row)
        quality_rows.append(quality_row)

    _write_parquet_rows(
        run_rows,
        "runs",
        paths.join_storage_path(paths.processed_runs_dir(storage_root), "runs.parquet"),
    )
    _write_parquet_rows(
        quality_rows,
        "quality_reports",
        paths.join_storage_path(
            paths.quality_reports_dir(storage_root), "quality_reports.parquet"
        ),
    )

    required_sample_ids = list(dict.fromkeys(sample_by_run.values()))
    sample_rows = load_and_reconcile_samples(
        paths.ena_samples_path(storage_root),
        required_sample_ids=required_sample_ids,
    )
    write_samples_table(sample_rows, paths.processed_samples_dir(storage_root))

    dataset_manifest_file: str | None = None
    if dataset_id:
        build_dataset_manifest(
            storage_root,
            dataset_id=dataset_id,
            run_ids=manifest_run_ids,
            description=dataset_description,
        )
        dataset_manifest_file = paths.dataset_manifest_path(storage_root, dataset_id)

    return {
        "storage_root": str(storage_root),
        "runs_processed": len(run_rows),
        "samples_written": len(sample_rows),
        "dataset_manifest_path": dataset_manifest_file,
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run Phase 2 preprocessing (FASTQ QC, metadata integration, Parquet export)."
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Path to YAML config file (defaults to KMER_CONFIG or configs/local.yaml).",
    )
    parser.add_argument(
        "--storage-root",
        default=None,
        help="Override storage_root from config.",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=50_000,
        help="Number of reads buffered per Parquet write chunk (default: 50000).",
    )
    parser.add_argument(
        "--verify-md5",
        action="store_true",
        help="Recompute and verify MD5 checksums for all raw FASTQ.gz files.",
    )
    parser.add_argument(
        "--dataset-id",
        default=None,
        help="Optional dataset_id to generate processed/datasets/<dataset_id>.json.",
    )
    parser.add_argument(
        "--description",
        default="",
        help="Description stored in the generated dataset manifest.",
    )
    parser.add_argument(
        "--run-ids",
        default=None,
        help="Optional comma-separated run_ids subset for the dataset manifest.",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = _parse_args()
    storage_root = args.storage_root or load_config(args.config)["storage_root"]
    selected_run_ids = (
        [rid.strip() for rid in args.run_ids.split(",") if rid.strip()]
        if args.run_ids
        else None
    )
    summary = run_preprocessing_pipeline(
        storage_root,
        chunk_size=args.chunk_size,
        verify_md5=args.verify_md5,
        dataset_id=args.dataset_id,
        dataset_description=args.description,
        manifest_run_ids=selected_run_ids,
    )
    print(
        f"Preprocessed {summary['runs_processed']} run(s) and "
        f"{summary['samples_written']} sample(s) in {summary['storage_root']}"
    )
