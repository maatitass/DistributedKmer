"""Distributed PySpark pipeline implementing the FastKmer-Py engine contract."""

import struct
import time

import numpy as np

from src.common.config import load_config
from src.common.spark import build_spark_session
from src.fastkmer.canonical import canonical_2bit_njit
from src.fastkmer.counting import (
    count_partition_bins,
    count_sorted_u64_njit,
    extract_canonical_kmers_from_blob_njit,
)
from src.fastkmer.encoding import (
    encode_sequence_to_2bit,
    pack_2bit_slice_njit,
    resolve_m,
    validate_k,
)
from src.fastkmer.partitioning import build_lpt_partition_map, make_partition_func
from src.fastkmer.sampling import sample_signature_weights
from src.fastkmer.superkmers import (
    batch_superkmers_from_sequences,
    extract_superkmers_ranges_njit,
)


def warmup_numba_kernels() -> None:
    """Compile or load disk-cached Numba kernels on a tiny synthetic input."""
    dummy_k = 5
    dummy_m = 3
    bases = encode_sequence_to_2bit("ACGTACGTACGTA")
    _ = canonical_2bit_njit(np.uint64(27), dummy_k)
    _, starts, lengths = extract_superkmers_ranges_njit(bases, dummy_k, dummy_m)
    packed = pack_2bit_slice_njit(bases, int(starts[0]), int(lengths[0]))
    blob = struct.pack("<I", int(lengths[0])) + packed.tobytes()
    kmers = extract_canonical_kmers_from_blob_njit(
        np.frombuffer(blob, dtype=np.uint8), dummy_k
    )
    _ = count_sorted_u64_njit(kmers)


def _warmup_worker_partition(_iterator):
    warmup_numba_kernels()
    yield 1


def _validate_inputs(
    sequence_paths: list[str],
    k: int,
    m: int | None,
    partitions: int | None,
    sample_fraction: float,
    partitioning: str,
) -> tuple[int, int]:
    if not sequence_paths or not all(
        isinstance(path, str) and path.strip() for path in sequence_paths
    ):
        raise ValueError("sequence_paths must be a non-empty list of non-empty strings.")

    valid_k = validate_k(k)
    effective_m = resolve_m(valid_k, m)

    if partitioning not in ("lpt", "hash"):
        raise ValueError(
            f"partitioning must be 'lpt' or 'hash', got {partitioning!r}."
        )
    if (
        isinstance(sample_fraction, bool)
        or not isinstance(sample_fraction, (int, float))
        or not (0.0 < float(sample_fraction) <= 1.0)
    ):
        raise ValueError(
            f"sample_fraction must be in (0.0, 1.0], got {sample_fraction!r}."
        )
    if partitions is not None and (
        isinstance(partitions, bool) or not isinstance(partitions, int) or partitions < 1
    ):
        raise ValueError(f"partitions must be a positive integer, got {partitions!r}.")

    return valid_k, effective_m


def run_kmer_count(
    sequence_paths: list[str],
    k: int,
    output_path: str,
    *,
    spark=None,
    partitions: int | None = None,
    m: int | None = None,
    sample_fraction: float = 0.01,
    partitioning: str = "lpt",
    use_numba: bool = True,
    warmup_jit: bool = True,
    **engine_kwargs,
) -> dict:
    """Compute global canonical k-mer counts using FastKmer-Py on Apache Spark.

    Writes Parquet output with schema (kmer: string, count: int64) to output_path
    and returns the shared engine summary dictionary (MASTER_PLAN.md §4.3).
    """
    valid_k, effective_m = _validate_inputs(
        sequence_paths, k, m, partitions, sample_fraction, partitioning
    )

    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    owns_spark = spark is None
    if owns_spark:
        config = load_config()
        spark = build_spark_session("FastKmer-Py", config, partitions=partitions)

    sc = spark.sparkContext
    spark_app_id = sc.applicationId
    effective_partitions = (
        partitions
        if partitions is not None
        else max(1, int(spark.conf.get("spark.sql.shuffle.partitions", str(sc.defaultParallelism))))
    )

    jit_warmup_sec = 0.0
    sampling_time_sec = 0.0
    sig_map_bc = None

    try:
        if use_numba and warmup_jit:
            t_warmup = time.perf_counter()
            warmup_numba_kernels()
            warmup_tasks = max(effective_partitions, sc.defaultParallelism)
            sc.parallelize(range(warmup_tasks), warmup_tasks).mapPartitions(
                _warmup_worker_partition
            ).count()
            jit_warmup_sec = time.perf_counter() - t_warmup

        # Avoid caching the raw input RDD to prevent RAM pressure / OOM on large datasets.
        sequences_rdd = (
            spark.read.parquet(*sequence_paths)
            .select("sequence")
            .rdd.map(lambda row: row[0] or "")
        )

        if partitioning == "lpt":
            t_sample = time.perf_counter()
            sig_weights = sample_signature_weights(
                sequences_rdd,
                valid_k,
                effective_m,
                sample_fraction=sample_fraction,
                use_numba=use_numba,
            )
            sig_to_partition = build_lpt_partition_map(sig_weights, effective_partitions)
            sig_map_bc = sc.broadcast(sig_to_partition)
            sampling_time_sec = time.perf_counter() - t_sample

        partition_func = make_partition_func(
            effective_partitions,
            partitioning=partitioning,
            sig_to_partition_bc=sig_map_bc,
        )

        batched_rdd = sequences_rdd.mapPartitions(
            lambda it: batch_superkmers_from_sequences(
                it, valid_k, effective_m, use_numba=use_numba
            )
        )
        shuffled_rdd = batched_rdd.repartitionAndSortWithinPartitions(
            effective_partitions, partitionFunc=partition_func
        )
        counts_rdd = shuffled_rdd.mapPartitions(
            lambda it: count_partition_bins(it, valid_k, use_numba=use_numba)
        )

        output_schema = StructType(
            [
                StructField("kmer", StringType(), True),
                StructField("count", LongType(), True),
            ]
        )
        spark.createDataFrame(counts_rdd, schema=output_schema).write.mode(
            "overwrite"
        ).parquet(str(output_path))

        # Post-write aggregation is exact under task retries and avoids collecting output.
        agg_row = (
            spark.read.parquet(str(output_path))
            .agg(
                F.sum("count").alias("total_kmers"),
                F.count("*").alias("distinct_kmers"),
            )
            .first()
        )
        total_kmers = int(agg_row["total_kmers"] or 0)
        distinct_kmers = int(agg_row["distinct_kmers"] or 0)
    finally:
        if sig_map_bc is not None:
            sig_map_bc.unpersist()
        if owns_spark:
            spark.stop()

    return {
        "total_kmers": total_kmers,
        "distinct_kmers": distinct_kmers,
        "output_path": str(output_path),
        "spark_app_id": spark_app_id,
        "extra_timings": {
            "jit_warmup_sec": float(jit_warmup_sec),
            "sampling_time_sec": float(sampling_time_sec),
        },
    }
