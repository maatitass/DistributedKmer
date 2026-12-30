"""MapReduce Spark RDD implementation of global canonical k-mer counting."""

from operator import add
from pathlib import Path

from src.common.config import load_config
from src.common.kmer_utils import _validate_k, extract_canonical_kmers
from src.common.spark import build_spark_session


def _validate_inputs(
    sequence_paths: list[str],
    k: int,
    output_path: str | Path,
    partitions: int | None,
) -> None:
    if not sequence_paths or not all(
        isinstance(path, str) and path.strip() for path in sequence_paths
    ):
        raise ValueError("sequence_paths must be a non-empty list of non-empty strings.")
    _validate_k(k)
    if not output_path or not str(output_path).strip():
        raise ValueError("output_path must be a non-empty string or Path.")
    if partitions is not None and (
        isinstance(partitions, bool) or not isinstance(partitions, int) or partitions < 1
    ):
        raise ValueError(f"partitions must be a positive integer, got {partitions!r}.")


def run_kmer_count(
    sequence_paths: list[str],
    k: int,
    output_path: str,
    *,
    spark=None,
    partitions: int | None = None,
    **engine_kwargs,
) -> dict:
    """Compute global canonical k-mer counts using PySpark RDD flatMap + reduceByKey.

    Writes Parquet output with schema (kmer: string, count: int64) to output_path
    and returns the shared engine summary dictionary (MASTER_PLAN.md §4.3).
    """
    _validate_inputs(sequence_paths, k, output_path, partitions)

    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    owns_spark = spark is None
    if owns_spark:
        spark = build_spark_session("SparkRDD-Kmer", load_config(), partitions=partitions)

    sc = spark.sparkContext
    spark_app_id = sc.applicationId
    effective_partitions = (
        partitions
        if partitions is not None
        else max(1, int(spark.conf.get("spark.sql.shuffle.partitions", str(sc.defaultParallelism))))
    )

    try:
        sequences_rdd = (
            spark.read.parquet(*sequence_paths)
            .select("sequence")
            .rdd.map(lambda row: row[0] or "")
        )
        counts_rdd = (
            sequences_rdd.flatMap(lambda seq: extract_canonical_kmers(seq, k))
            .map(lambda kmer: (kmer, 1))
            .reduceByKey(add, numPartitions=effective_partitions)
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
        if owns_spark:
            spark.stop()

    return {
        "total_kmers": total_kmers,
        "distinct_kmers": distinct_kmers,
        "output_path": str(output_path),
        "spark_app_id": spark_app_id,
        "extra_timings": {},
    }
