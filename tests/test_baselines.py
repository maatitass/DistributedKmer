"""Equivalence, edge-case, and integration tests for Phase 3 baseline engines."""

import random
import shutil

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from preprocessing.conversion import run_preprocessing_pipeline
from src.common import paths
from src.common.config import load_config
from src.common.datasets import load_dataset_manifest, resolve_sequence_paths
from src.common.kmer_utils import assert_kmer_counts_equal, count_kmers_reference
from src.common.schemas import get_schema, validate_parquet_schema
from src.common.spark import build_spark_session
from src.duckdb_engine.engine import run_kmer_count as run_duckdb
from src.spark_rdd.engine import run_kmer_count as run_spark_rdd
from src.spark_sql.engine import run_kmer_count as run_spark_sql
from tests.fixtures.generate_fixtures import generate_all_fixtures

ENGINES = {
    "duckdb": run_duckdb,
    "spark_sql": run_spark_sql,
    "spark_rdd": run_spark_rdd,
}


def _random_dna(length: int, rng: random.Random) -> str:
    return "".join(rng.choice("ACGT") for _ in range(length))


def _write_sequences_parquet(path, sequences: list[str | None]) -> str:
    schema = get_schema("sequences")
    rows = [
        {
            "read_id": f"r{i}",
            "run_id": "RUN_EDGE",
            "sample_id": "S_EDGE",
            "sequence": seq,
        }
        for i, seq in enumerate(sequences)
    ]
    columns = (
        {field.name: [row[field.name] for row in rows] for field in schema}
        if rows
        else {field.name: [] for field in schema}
    )
    table = pa.table(columns, schema=schema)
    out_file = path / "part-0.parquet"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, out_file)
    return str(path)


@pytest.fixture(scope="module")
def spark_session(tmp_path_factory):
    cfg = load_config()
    event_log_dir = tmp_path_factory.mktemp("baselines_event_logs")
    spark = build_spark_session(
        "test-baselines",
        cfg,
        partitions=4,
        event_log_dir=event_log_dir,
    )
    yield spark
    spark.stop()


@pytest.mark.parametrize("engine_name", list(ENGINES))
def test_baselines_equivalence_on_phase0_fixtures(spark_session, tmp_path, engine_name):
    fixtures = generate_all_fixtures(tmp_path / "storage", k=5)
    manifest = fixtures["dataset_manifest"]
    seq_paths = resolve_sequence_paths(manifest, fixtures["storage_root"])
    expected_path = paths.kmer_counts_dir(
        fixtures["storage_root"], manifest["dataset_id"], 5, "reference"
    )
    expected = pq.read_table(expected_path)
    out_dir = str(tmp_path / f"out_{engine_name}")

    result = ENGINES[engine_name](
        seq_paths,
        k=5,
        output_path=out_dir,
        spark=None if engine_name == "duckdb" else spark_session,
        partitions=4,
    )

    validate_parquet_schema(out_dir, "kmer_counts")
    assert_kmer_counts_equal(out_dir, expected)
    assert result["output_path"] == out_dir
    assert result["extra_timings"] == {}
    assert result["total_kmers"] == sum(expected.column("count").to_pylist())
    assert result["distinct_kmers"] == expected.num_rows
    if engine_name == "duckdb":
        assert result["spark_app_id"] is None
    else:
        assert result["spark_app_id"] == spark_session.sparkContext.applicationId


@pytest.mark.parametrize("engine_name", list(ENGINES))
@pytest.mark.parametrize("k", [1, 3, 15, 21, 31])
def test_baselines_edge_k_and_pathological_sequences(spark_session, tmp_path, engine_name, k):
    rng = random.Random(1337 + k)
    sequences: list[str | None] = [
        "NN" + _random_dna(20, rng) + "NNN" + _random_dna(35, rng) + "NN",
        "ACGTRYSWACGTACGT",  # IUPAC ambiguous bases must split sequence
        "ACGT",  # palindrome
        "ACGTACGT" * 5,  # repeated palindrome
        "TGCATGCA" * 5,  # reverse complement
        "atgctagctagctagctagctagctagctagctagc",  # lowercase >= 31 bp
        "ATGATGCA" * 4,
        "ATGATGCA" * 4,  # duplicate read preserved
        "AT",  # shorter than most k
        "",
        None,
        "NNNNNNNNNN",
    ]
    seq_dir = _write_sequences_parquet(tmp_path / "seqs", sequences)
    out_dir = str(tmp_path / f"out_{engine_name}_k{k}")

    result = ENGINES[engine_name](
        [seq_dir],
        k=k,
        output_path=out_dir,
        spark=None if engine_name == "duckdb" else spark_session,
        partitions=4,
    )

    expected = count_kmers_reference([s for s in sequences if s], k)
    validate_parquet_schema(out_dir, "kmer_counts")
    assert_kmer_counts_equal(out_dir, expected)
    assert result["total_kmers"] == sum(expected.values())
    assert result["distinct_kmers"] == len(expected)


@pytest.mark.parametrize("engine_name", list(ENGINES))
def test_baselines_zero_valid_kmers_and_empty_dataset(spark_session, tmp_path, engine_name):
    fixtures = generate_all_fixtures(tmp_path / "storage", k=5)
    run3_dir = paths.run_sequences_dir(fixtures["storage_root"], "SYN_RUN_3")
    empty_dir = _write_sequences_parquet(tmp_path / "empty_seqs", [])

    for label, input_dir in (("zero_kmers", run3_dir), ("empty_rows", empty_dir)):
        out_dir = str(tmp_path / f"out_{engine_name}_{label}")
        result = ENGINES[engine_name](
            [input_dir],
            k=5,
            output_path=out_dir,
            spark=None if engine_name == "duckdb" else spark_session,
            partitions=2,
        )
        validate_parquet_schema(out_dir, "kmer_counts")
        assert_kmer_counts_equal(out_dir, {})
        assert result["total_kmers"] == 0
        assert result["distinct_kmers"] == 0


def test_baselines_explicit_partitions_and_duckdb_options(spark_session, tmp_path):
    fixtures = generate_all_fixtures(tmp_path / "storage", k=5)
    manifest = fixtures["dataset_manifest"]
    seq_paths = resolve_sequence_paths(manifest, fixtures["storage_root"])
    expected_path = paths.kmer_counts_dir(
        fixtures["storage_root"], manifest["dataset_id"], 5, "reference"
    )
    expected = pq.read_table(expected_path)

    # Spark SQL restores original shuffle partitions on shared session.
    original_shuffle = spark_session.conf.get("spark.sql.shuffle.partitions")
    for parts in (2, 6):
        sql_out = str(tmp_path / f"sql_p{parts}")
        run_spark_sql(seq_paths, k=5, output_path=sql_out, spark=spark_session, partitions=parts)
        assert spark_session.conf.get("spark.sql.shuffle.partitions") == original_shuffle
        validate_parquet_schema(sql_out, "kmer_counts")
        assert_kmer_counts_equal(sql_out, expected)

        rdd_out = str(tmp_path / f"rdd_p{parts}")
        run_spark_rdd(seq_paths, k=5, output_path=rdd_out, spark=spark_session, partitions=parts)
        validate_parquet_schema(rdd_out, "kmer_counts")
        assert_kmer_counts_equal(rdd_out, expected)

    # DuckDB respects threads/memory_limit and overwrites cleanly without stale files.
    duck_out = str(tmp_path / "duck_overwrite")
    run_duckdb(seq_paths, k=5, output_path=duck_out, threads=2, memory_limit="1GB")
    run_duckdb(seq_paths, k=5, output_path=duck_out, threads=1, memory_limit="512MB")
    validate_parquet_schema(duck_out, "kmer_counts")
    assert_kmer_counts_equal(duck_out, expected)


@pytest.mark.parametrize("engine_name", list(ENGINES))
def test_baselines_input_validation_errors(tmp_path, engine_name):
    fn = ENGINES[engine_name]
    out_dir = str(tmp_path / "unused")

    with pytest.raises(ValueError):
        fn([], k=5, output_path=out_dir)
    for bad_k in (0, 32, True):
        with pytest.raises(ValueError):
            fn(["some/path"], k=bad_k, output_path=out_dir)  # type: ignore[arg-type]
    for bad_parts in (0, True):
        with pytest.raises(ValueError):
            fn(["some/path"], k=5, output_path=out_dir, partitions=bad_parts)  # type: ignore[arg-type]

    if engine_name == "duckdb":
        with pytest.raises(ValueError):
            fn(["some/path"], k=5, output_path=out_dir, threads=0)
        with pytest.raises(FileNotFoundError):
            fn([str(tmp_path / "does_not_exist")], k=5, output_path=out_dir)


def test_baselines_phase2_integration(spark_session, tmp_path):
    src_root = tmp_path / "src_fixtures"
    generate_all_fixtures(src_root, k=5)

    int_root = tmp_path / "int_storage"
    shutil.copytree(src_root / "raw", int_root / "raw")

    run_preprocessing_pipeline(
        storage_root=str(int_root),
        dataset_id="p2_p3_int",
        dataset_description="Phase 2 to Phase 3 baseline integration test",
        verify_md5=True,
    )

    manifest = load_dataset_manifest(paths.dataset_manifest_path(int_root, "p2_p3_int"))
    seq_paths = resolve_sequence_paths(manifest, int_root)

    sequences: list[str] = []
    for seq_path in seq_paths:
        sequences.extend(
            pq.read_table(seq_path, columns=["sequence"]).column("sequence").to_pylist()
        )
    expected = count_kmers_reference(sequences, k=5)

    for engine_name, fn in ENGINES.items():
        out_dir = str(tmp_path / f"int_{engine_name}")
        result = fn(
            seq_paths,
            k=5,
            output_path=out_dir,
            spark=None if engine_name == "duckdb" else spark_session,
            partitions=4,
        )
        validate_parquet_schema(out_dir, "kmer_counts")
        assert_kmer_counts_equal(out_dir, expected)
        assert result["total_kmers"] == sum(expected.values())
        assert result["distinct_kmers"] == len(expected)
