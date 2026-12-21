"""Shared Parquet schemas defined with PyArrow (see MASTER_PLAN.md §4.2.C)."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

SCHEMAS: dict[str, pa.Schema] = {
    "samples": pa.schema([
        ("sample_id", pa.string()),
        ("ocean", pa.string()),
        ("latitude", pa.float64()),
        ("longitude", pa.float64()),
        ("depth", pa.float64()),
        ("temperature", pa.float64()),
        ("collection_date", pa.string()),
    ]),
    "runs": pa.schema([
        ("run_id", pa.string()),
        ("sample_id", pa.string()),
        ("source_url", pa.string()),
        ("file_size_compressed", pa.int64()),
        ("file_size_uncompressed", pa.int64()),
        ("num_reads", pa.int64()),
        ("num_bases", pa.int64()),
        ("checksum", pa.string()),
    ]),
    "sequences": pa.schema([
        ("read_id", pa.string()),
        ("run_id", pa.string()),
        ("sample_id", pa.string()),
        ("sequence", pa.string()),
    ]),
    "quality_reports": pa.schema([
        ("run_id", pa.string()),
        ("sample_id", pa.string()),
        ("total_reads", pa.int64()),
        ("valid_reads", pa.int64()),
        ("invalid_reads", pa.int64()),
        ("total_bases", pa.int64()),
        ("ambiguous_bases", pa.int64()),
        ("min_read_length", pa.int32()),
        ("mean_read_length", pa.float64()),
        ("max_read_length", pa.int32()),
        ("mean_phred_score", pa.float64()),
        ("length_histogram_json", pa.string()),
    ]),
    "kmer_counts": pa.schema([
        ("kmer", pa.string()),
        ("count", pa.int64()),
    ]),
    "sample_counts": pa.schema([
        ("kmer", pa.string()),
        ("count", pa.int64()),
    ]),
    "sample_summary": pa.schema([
        ("dataset_id", pa.string()),
        ("k", pa.int32()),
        ("sample_id", pa.string()),
        ("total_kmers", pa.int64()),
        ("distinct_kmers", pa.int64()),
        ("singleton_kmers", pa.int64()),
        ("singleton_ratio", pa.float64()),
        ("top_kmers_json", pa.string()),
    ]),
    "kmer_spectrum": pa.schema([
        ("dataset_id", pa.string()),
        ("k", pa.int32()),
        ("sample_id", pa.string()),
        ("frequency", pa.int64()),
        ("num_distinct_kmers", pa.int64()),
    ]),
    "experiments": pa.schema([
        ("experiment_id", pa.string()),
        ("run_timestamp", pa.string()),
        ("engine", pa.string()),
        ("dataset_id", pa.string()),
        ("dataset_size_compressed_bytes", pa.int64()),
        ("dataset_size_uncompressed_bytes", pa.int64()),
        ("total_bases", pa.int64()),
        ("total_kmers", pa.int64()),
        ("distinct_kmers", pa.int64()),
        ("k", pa.int32()),
        ("m", pa.int32()),
        ("partitioning_mode", pa.string()),
        ("use_numba", pa.bool_()),
        ("workers", pa.int32()),
        ("cores", pa.int32()),
        ("executor_memory", pa.string()),
        ("partitions", pa.int32()),
        ("repetition", pa.int32()),
        ("execution_time_sec", pa.float64()),
        ("jit_warmup_sec", pa.float64()),
        ("sampling_time_sec", pa.float64()),
        ("throughput_bytes_sec", pa.float64()),
        ("throughput_bases_sec", pa.float64()),
        ("throughput_kmers_sec", pa.float64()),
        ("shuffle_read_bytes", pa.int64()),
        ("shuffle_write_bytes", pa.int64()),
        ("shuffle_remote_read_bytes", pa.int64()),
        ("disk_spill_bytes", pa.int64()),
        ("memory_spill_bytes", pa.int64()),
        ("stage_count", pa.int32()),
        ("task_count", pa.int32()),
        ("failed_tasks", pa.int32()),
        ("task_duration_min_ms", pa.int64()),
        ("task_duration_median_ms", pa.float64()),
        ("task_duration_p95_ms", pa.float64()),
        ("task_duration_max_ms", pa.int64()),
        ("peak_driver_rss_mb", pa.float64()),
        ("cluster_config", pa.string()),
        ("status", pa.string()),
        ("error_message", pa.string()),
        ("spark_app_id", pa.string()),
    ]),
    "stages": pa.schema([
        ("experiment_id", pa.string()),
        ("spark_app_id", pa.string()),
        ("stage_id", pa.int32()),
        ("stage_name", pa.string()),
        ("duration_ms", pa.int64()),
        ("num_tasks", pa.int32()),
        ("shuffle_read_bytes", pa.int64()),
        ("shuffle_write_bytes", pa.int64()),
        ("disk_spill_bytes", pa.int64()),
        ("task_duration_median_ms", pa.float64()),
        ("task_duration_max_ms", pa.int64()),
    ]),
}


def get_schema(table_name: str) -> pa.Schema:
    """Return the PyArrow schema for a shared table name."""
    if table_name not in SCHEMAS:
        valid_names = ", ".join(sorted(SCHEMAS))
        raise KeyError(
            f"Unknown schema '{table_name}'. Valid tables: {valid_names}"
        )
    return SCHEMAS[table_name]


def validate_parquet_schema(path: str | Path, table_name: str) -> None:
    """Check that a Parquet file or directory matches the expected schema.

    Nullability flags are ignored because Spark always writes nullable Parquet fields.
    """
    expected = get_schema(table_name)
    # Disable hive partitioning inference so we validate the physical file columns.
    dataset = pq.ParquetDataset(str(path), partitioning=None)
    actual = dataset.schema

    expected_fields = [(field.name, field.type) for field in expected]
    actual_fields = [(field.name, field.type) for field in actual]
    if actual_fields == expected_fields:
        return

    expected_map = dict(expected_fields)
    actual_map = dict(actual_fields)
    errors: list[str] = []

    missing = [name for name in expected_map if name not in actual_map]
    extra = [name for name in actual_map if name not in expected_map]
    type_mismatches = [
        f"{name}: expected {expected_map[name]}, got {actual_map[name]}"
        for name in expected_map
        if name in actual_map and actual_map[name] != expected_map[name]
    ]

    if missing:
        errors.append(f"missing columns={missing}")
    if extra:
        errors.append(f"extra columns={extra}")
    if type_mismatches:
        errors.append(f"type mismatches={type_mismatches}")
    if not errors:
        errors.append(
            f"column order mismatch: expected {[n for n, _ in expected_fields]}, "
            f"got {[n for n, _ in actual_fields]}"
        )

    raise ValueError(
        f"Schema mismatch for table '{table_name}' at '{path}': {'; '.join(errors)}"
    )
