"""Native Spark SQL DataFrame implementation of global canonical k-mer counting."""

from pathlib import Path

from src.common.config import load_config
from src.common.kmer_utils import _validate_k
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
    """Compute global canonical k-mer counts using native Spark SQL (zero Python UDFs).

    Writes Parquet output with schema (kmer: string, count: int64) to output_path
    and returns the shared engine summary dictionary (MASTER_PLAN.md §4.3).
    """
    _validate_inputs(sequence_paths, k, output_path, partitions)

    from pyspark.sql import functions as F

    owns_spark = spark is None
    if owns_spark:
        spark = build_spark_session("SparkSQL-Kmer", load_config(), partitions=partitions)

    spark_app_id = spark.sparkContext.applicationId
    prev_shuffle_partitions = None

    try:
        if not owns_spark and partitions is not None:
            prev_shuffle_partitions = spark.conf.get("spark.sql.shuffle.partitions", None)
            spark.conf.set("spark.sql.shuffle.partitions", str(partitions))

        segments_df = (
            spark.read.parquet(*sequence_paths)
            .select(
                F.explode(
                    F.split(F.upper(F.coalesce(F.col("sequence"), F.lit(""))), "[^ACGT]+")
                ).alias("seg")
            )
            .filter(F.length("seg") >= k)
        )
        raw_kmers_df = segments_df.select(
            F.col("seg"),
            F.explode(F.sequence(F.lit(1), F.length("seg") - F.lit(k - 1))).alias("pos"),
        ).select(
            # PySpark 3.5 F.substring rejects Column for pos; use SQL expr instead.
            F.expr(f"substring(seg, pos, {k})").alias("raw_kmer")
        )
        counts_df = (
            raw_kmers_df.select(
                F.least(
                    F.col("raw_kmer"),
                    F.reverse(F.translate(F.col("raw_kmer"), "ACGT", "TGCA")),
                ).alias("kmer")
            )
            .groupBy("kmer")
            .agg(F.count(F.lit(1)).cast("bigint").alias("count"))
        )
        counts_df.write.mode("overwrite").parquet(str(output_path))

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
        if prev_shuffle_partitions is not None:
            spark.conf.set("spark.sql.shuffle.partitions", prev_shuffle_partitions)
        if owns_spark:
            spark.stop()

    return {
        "total_kmers": total_kmers,
        "distinct_kmers": distinct_kmers,
        "output_path": str(output_path),
        "spark_app_id": spark_app_id,
        "extra_timings": {},
    }
