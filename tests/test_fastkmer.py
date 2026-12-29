"""Unit and Spark E2E tests for Phase 4 FastKmer-Py modules."""

from collections import Counter
import random
import shutil

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from preprocessing.conversion import run_preprocessing_pipeline
from src.common.config import load_config
from src.common.datasets import load_dataset_manifest, resolve_sequence_paths
from src.common.kmer_utils import (
    assert_kmer_counts_equal,
    canonical_kmer,
    count_kmers_reference,
    reverse_complement,
)
from src.common import paths
from src.common.schemas import get_schema, validate_parquet_schema
from src.common.spark import build_spark_session
from src.fastkmer.pipeline import run_kmer_count
from tests.fixtures.generate_fixtures import generate_all_fixtures
from src.fastkmer.canonical import (
    canonical_2bit,
    canonical_2bit_py,
    reverse_complement_2bit,
    reverse_complement_2bit_py,
)
from src.fastkmer.counting import (
    count_partition_bins,
    count_signature_bin,
    count_sorted_u64,
    extract_canonical_kmers_from_blob,
)
from src.fastkmer.encoding import (
    decode_kmer_2bit,
    decode_kmers_batch,
    encode_kmer_2bit,
    encode_sequence_to_2bit,
    pack_superkmer_2bit,
    resolve_m,
    unpack_superkmer_2bit,
    validate_k,
)
from src.fastkmer.partitioning import (
    assign_partition,
    build_lpt_partition_map,
    deterministic_sig_hash,
    hash_partition,
    make_partition_func,
)
from src.fastkmer.sampling import count_signature_weights_local
from src.fastkmer.signatures import (
    compute_kmer_signature,
    is_valid_signature_2bit_njit,
    is_valid_signature_2bit_py,
)
from src.fastkmer.superkmers import (
    batch_superkmers_from_sequences,
    extract_superkmers_strings,
)


def _random_dna(length: int, rng: random.Random) -> str:
    return "".join(rng.choice("ACGT") for _ in range(length))


# --- encoding.py ---

def test_validate_k_and_resolve_m():
    assert validate_k(1) == 1
    assert validate_k(31) == 31
    for bad_k in (0, -3, 32, True, False, 5.0, "5"):
        with pytest.raises(ValueError):
            validate_k(bad_k)  # type: ignore[arg-type]

    assert resolve_m(1) == 1
    assert resolve_m(2) == 1
    assert resolve_m(5) == 4
    assert resolve_m(7) == 6
    assert resolve_m(8) == 7
    assert resolve_m(21) == 7
    assert resolve_m(31) == 7
    assert resolve_m(21, 9) == 9

    for bad_m in (0, -1, 6, True, False, 3.0):
        with pytest.raises(ValueError):
            resolve_m(5, bad_m)  # type: ignore[arg-type]


def test_2bit_encode_decode_roundtrip_and_k31_extremes():
    rng = random.Random(123)
    cases = [
        ("A", 1),
        ("T", 1),
        ("acgt", 4),
        ("ATGATGCA", 8),
        ("A" * 31, 31),
        ("T" * 31, 31),
        (_random_dna(21, rng), 21),
        (_random_dna(31, rng), 31),
    ]
    assert encode_kmer_2bit("A" * 31) == 0
    assert encode_kmer_2bit("T" * 31) == (1 << 62) - 1

    for kmer, k in cases:
        code = encode_kmer_2bit(kmer)
        assert decode_kmer_2bit(code, k) == kmer.upper()

    batch_strs = [_random_dna(15, rng) for _ in range(25)]
    batch_codes = np.array([encode_kmer_2bit(s) for s in batch_strs], dtype=np.uint64)
    assert decode_kmers_batch(batch_codes, 15) == batch_strs
    assert decode_kmers_batch(np.empty(0, dtype=np.uint64), 15) == []

    with pytest.raises(ValueError):
        encode_kmer_2bit("ACGNT")
    with pytest.raises(ValueError):
        decode_kmer_2bit(1 << 6, 3)


@pytest.mark.parametrize("use_numba", [True, False])
@pytest.mark.parametrize("length", [0, 1, 2, 3, 4, 5, 31, 101])
def test_pack_unpack_superkmer_roundtrip(use_numba, length):
    rng = random.Random(1000 + length)
    seq = _random_dna(length, rng)
    bases = encode_sequence_to_2bit(seq)
    packed = pack_superkmer_2bit(bases, 0, length, use_numba=use_numba)
    assert len(packed) == (length + 3) // 4
    unpacked = unpack_superkmer_2bit(packed, length)
    assert np.array_equal(unpacked, bases)


# --- canonical.py ---

@pytest.mark.parametrize("use_numba", [True, False])
def test_canonical_and_reverse_complement_2bit(use_numba):
    rng = random.Random(456)
    test_kmers = [
        "A",
        "C",
        "G",
        "T",
        "ACGT",       # palindrome
        "AACCGGTT",   # palindrome
        "A" * 31,
        "T" * 31,
        "C" * 31,
        "G" * 31,
    ]
    for k in (3, 5, 15, 21, 31):
        test_kmers.extend(_random_dna(k, rng) for _ in range(20))

    for kmer in test_kmers:
        k = len(kmer)
        code = encode_kmer_2bit(kmer)
        rc_code = reverse_complement_2bit(code, k, use_numba=use_numba)
        canon_code = canonical_2bit(code, k, use_numba=use_numba)
        assert decode_kmer_2bit(rc_code, k) == reverse_complement(kmer)
        assert decode_kmer_2bit(canon_code, k) == canonical_kmer(kmer)
        assert reverse_complement_2bit_py(code, k) == rc_code
        assert canonical_2bit_py(code, k) == canon_code


# --- signatures.py ---

def test_kmc2_signature_validity_rules():
    invalid_cases = ["AAA", "ACA", "CAA", "GAA", "TAA", "AAACG", "ACAGT", "CGAA", "CGAAA", "AACAA"]
    valid_cases = ["AAC", "AAG", "AAT", "ACG", "AACG", "ACGT", "GCTA", "CATGC", "AAGGT"]

    for mmer in invalid_cases:
        code = encode_kmer_2bit(mmer)
        m = len(mmer)
        assert is_valid_signature_2bit_py(code, m) is False, f"{mmer} should be invalid"
        assert is_valid_signature_2bit_njit(np.uint64(code), m) is False

    for mmer in valid_cases:
        code = encode_kmer_2bit(mmer)
        m = len(mmer)
        assert is_valid_signature_2bit_py(code, m) is True, f"{mmer} should be valid"
        assert is_valid_signature_2bit_njit(np.uint64(code), m) is True

    # m < 3: all m-mers are valid.
    for mmer in ("A", "C", "G", "T", "AA", "AC", "TT"):
        code = encode_kmer_2bit(mmer)
        m = len(mmer)
        assert is_valid_signature_2bit_py(code, m) is True
        assert is_valid_signature_2bit_njit(np.uint64(code), m) is True


def test_signature_revcomp_invariance_and_numba_parity():
    rng = random.Random(789)
    cases: list[tuple[str, int]] = [
        ("A", 1),
        ("T", 1),
        ("AAA", 3),
        ("TTT", 3),
        ("ACA", 3),
        ("TGT", 3),
        ("ACGT", 3),
        ("A" * 31, 7),
        ("T" * 31, 7),
        ("A" * 31, 31),
        ("T" * 31, 31),
    ]
    for k, m in [(3, 2), (5, 3), (5, 4), (15, 5), (21, 7), (31, 7), (31, 11)]:
        for _ in range(40):
            cases.append((_random_dna(k, rng), m))

    for kmer, m in cases:
        rc = reverse_complement(kmer)
        sig_fwd_njit = compute_kmer_signature(kmer, m, use_numba=True)
        sig_rc_njit = compute_kmer_signature(rc, m, use_numba=True)
        sig_fwd_py = compute_kmer_signature(kmer, m, use_numba=False)
        sig_rc_py = compute_kmer_signature(rc, m, use_numba=False)

        assert sig_fwd_njit == sig_rc_njit, f"Revcomp mismatch for {kmer} (m={m})"
        assert sig_fwd_py == sig_rc_py
        assert sig_fwd_njit == sig_fwd_py


# --- superkmers.py & sampling.py ---

@pytest.mark.parametrize("use_numba", [True, False])
@pytest.mark.parametrize("k,m", [(1, 1), (5, 3), (5, 4), (21, 7), (31, 7)])
def test_superkmers_conserve_exact_kmers_and_weights(use_numba, k, m):
    rng = random.Random(321 + k)
    sequences = [
        "",
        "ACG",
        "NNNNNNNNNN",
        "acgtacgtacgt" * 4,
        "NN" + _random_dna(50, rng) + "NNN" + _random_dna(40, rng) + "N",
        "A" * 40,
        "T" * 40,
        "ATGATGCA" * 5,
        "ATGATGCA" * 5,  # duplicate read preserved
    ]
    rebuilt_counts: Counter[str] = Counter()
    expected_weights: Counter[int] = Counter()

    for seq in sequences:
        superkmers = extract_superkmers_strings(seq, k, m, use_numba=use_numba)
        for sig_id, sk in superkmers:
            assert len(sk) >= k
            expected_weights[sig_id] += len(sk) - k + 1
            for start in range(len(sk) - k + 1):
                kmer = sk[start : start + k]
                assert compute_kmer_signature(kmer, m, use_numba=use_numba) == sig_id
                rebuilt_counts[canonical_kmer(kmer)] += 1

    assert_kmer_counts_equal(dict(rebuilt_counts), count_kmers_reference(sequences, k))
    assert count_signature_weights_local(sequences, k, m, use_numba=use_numba) == dict(expected_weights)


@pytest.mark.parametrize("use_numba", [True, False])
def test_batch_superkmers_multiflush_and_local_counting(use_numba):
    rng = random.Random(654)
    sequences = [
        _random_dna(60, rng) + "NN" + _random_dna(45, rng),
        "A" * 35 + "CGTACGTACG",
        "acgt" * 12,
        "SHORT",
    ]
    k, m = 11, 5
    emitted = list(
        batch_superkmers_from_sequences(
            sequences, k, m, use_numba=use_numba, flush_bytes=16
        )
    )
    assert len(emitted) > len({sig for sig, _ in emitted})  # forced multiple flushes

    sorted_batches = sorted(emitted, key=lambda kv: kv[0])
    counts = dict(count_partition_bins(sorted_batches, k, use_numba=use_numba))
    assert_kmer_counts_equal(counts, count_kmers_reference(sequences, k))

    with pytest.raises(ValueError):
        list(batch_superkmers_from_sequences(sequences, k, m, flush_bytes=0))


# --- partitioning.py ---

def test_lpt_balance_determinism_and_unseen_fallback():
    weights = {10: 100, 20: 90, 30: 50, 40: 40, 50: 30, 60: 20, 70: 10}
    mapping = build_lpt_partition_map(weights, num_partitions=3)
    assert mapping == build_lpt_partition_map(weights, num_partitions=3)

    loads = [0, 0, 0]
    for sig_id, weight in weights.items():
        loads[mapping[sig_id]] += weight
    # Greedy LPT on [100, 90, 50, 40, 30, 20, 10] across 3 partitions gives [110, 120, 110].
    assert sorted(loads) == [110, 110, 120]

    unseen_sig = 999999
    assert assign_partition(unseen_sig, 3, mapping) == hash_partition(unseen_sig, 3)
    assert 0 <= assign_partition(unseen_sig, 3, mapping) < 3

    hash_fn = make_partition_func(8, partitioning="hash")
    assert len({hash_fn(i) for i in range(64)}) >= 6
    assert all(deterministic_sig_hash(i) == deterministic_sig_hash(i) for i in range(10))

    assert build_lpt_partition_map({}, 4) == {}
    with pytest.raises(ValueError):
        build_lpt_partition_map({1: -5}, 2)
    with pytest.raises(ValueError):
        hash_partition(1, 0)
    with pytest.raises(ValueError):
        make_partition_func(2, partitioning="invalid")


# --- counting.py ---

@pytest.mark.parametrize("use_numba", [True, False])
def test_local_counting_empty_edges_and_corrupt_blobs(use_numba):
    assert count_signature_bin([], 5, use_numba=use_numba) == []
    assert count_signature_bin([b""], 5, use_numba=use_numba) == []

    empty_codes, empty_counts = count_sorted_u64(
        np.empty(0, dtype=np.uint64), use_numba=use_numba
    )
    assert empty_codes.size == 0 and empty_counts.size == 0

    # k=1 and k=31 multi-record round-trip via batch_superkmers_from_sequences.
    for k, m in ((1, 1), (31, 7)):
        seqs = ["A" * 35, "T" * 35, "ACGT" * 10]
        emitted = sorted(
            batch_superkmers_from_sequences(seqs, k, m, use_numba=use_numba),
            key=lambda kv: kv[0],
        )
        counts = dict(count_partition_bins(emitted, k, use_numba=use_numba))
        assert_kmer_counts_equal(counts, count_kmers_reference(seqs, k))

    # Corrupt header, length < k, and truncated payload must fail loudly.
    with pytest.raises(ValueError):
        extract_canonical_kmers_from_blob(b"\x01\x02", 5, use_numba=use_numba)
    with pytest.raises(ValueError):
        extract_canonical_kmers_from_blob(b"\x03\x00\x00\x00\x00", 5, use_numba=use_numba)
    with pytest.raises(ValueError):
        extract_canonical_kmers_from_blob(b"\x08\x00\x00\x00\x00", 5, use_numba=use_numba)


# --- pipeline.py (PySpark local[*] E2E & integration) ---

@pytest.fixture(scope="module")
def spark_session(tmp_path_factory):
    cfg = load_config()
    event_log_dir = tmp_path_factory.mktemp("fastkmer_event_logs")
    spark = build_spark_session(
        "test-fastkmer",
        cfg,
        partitions=4,
        event_log_dir=event_log_dir,
    )
    yield spark
    spark.stop()


def _write_sequences_parquet(path, sequences: list[str]) -> str:
    rows = [
        {"read_id": f"r{i}", "run_id": "RUN_EDGE", "sample_id": "S_EDGE", "sequence": seq}
        for i, seq in enumerate(sequences)
    ]
    schema = get_schema("sequences")
    table = pa.table(
        {field.name: [row[field.name] for row in rows] for field in schema},
        schema=schema,
    )
    out_file = path / "part-0.parquet"
    out_file.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, out_file)
    return str(path)


@pytest.mark.parametrize(
    "use_numba,partitioning",
    [
        (True, "lpt"),
        (False, "lpt"),
        (True, "hash"),
        (False, "hash"),
    ],
)
def test_spark_fastkmer_equivalence_all_modes(spark_session, tmp_path, use_numba, partitioning):
    fixtures = generate_all_fixtures(tmp_path / "storage", k=5)
    manifest = fixtures["dataset_manifest"]
    seq_paths = resolve_sequence_paths(manifest, fixtures["storage_root"])
    out_dir = str(tmp_path / f"out_{use_numba}_{partitioning}")

    result = run_kmer_count(
        seq_paths,
        k=5,
        output_path=out_dir,
        spark=spark_session,
        partitions=4,
        sample_fraction=1.0,
        partitioning=partitioning,
        use_numba=use_numba,
        warmup_jit=use_numba,
    )

    validate_parquet_schema(out_dir, "kmer_counts")
    assert_kmer_counts_equal(out_dir, fixtures["global_counts"])
    assert result["total_kmers"] == sum(fixtures["global_counts"].values())
    assert result["distinct_kmers"] == len(fixtures["global_counts"])
    assert result["output_path"] == out_dir
    assert result["spark_app_id"] == spark_session.sparkContext.applicationId

    timings = result["extra_timings"]
    if use_numba:
        assert timings["jit_warmup_sec"] > 0.0
    else:
        assert timings["jit_warmup_sec"] == 0.0
    if partitioning == "hash":
        assert timings["sampling_time_sec"] == 0.0
    else:
        assert timings["sampling_time_sec"] >= 0.0


@pytest.mark.parametrize(
    "k,m",
    [
        (1, None),
        (3, None),
        (21, None),
        (31, None),
        (31, 11),
    ],
)
def test_spark_fastkmer_edge_k_values(spark_session, tmp_path, k, m):
    rng = random.Random(2026 + k)
    sequences = [
        _random_dna(80, rng),
        "A" * 35,
        "T" * 35,
        "ACGT" * 12,
        "TGCA" * 12,
        "NN" + _random_dna(40, rng) + "NNN" + _random_dna(35, rng) + "N",
        "acgtacgtacgt" * 4,
        "ATG",
        "ATGATGCA" * 6,
        "ATGATGCA" * 6,  # duplicate read preserved
    ]
    seq_dir = _write_sequences_parquet(tmp_path / "seqs", sequences)
    out_dir = str(tmp_path / f"out_k{k}_m{m}")

    result = run_kmer_count(
        [seq_dir],
        k=k,
        output_path=out_dir,
        spark=spark_session,
        partitions=4,
        m=m,
        sample_fraction=0.5,
        partitioning="lpt",
        use_numba=True,
        warmup_jit=False,
    )

    expected = count_kmers_reference(sequences, k)
    validate_parquet_schema(out_dir, "kmer_counts")
    assert_kmer_counts_equal(out_dir, expected)
    assert result["total_kmers"] == sum(expected.values())
    assert result["distinct_kmers"] == len(expected)


def test_spark_fastkmer_zero_valid_kmers_and_warmup_flags(spark_session, tmp_path):
    fixtures = generate_all_fixtures(tmp_path / "storage", k=5)
    run3_dir = paths.run_sequences_dir(fixtures["storage_root"], "SYN_RUN_3")

    out_warm = str(tmp_path / "out_warm")
    res_warm = run_kmer_count(
        [run3_dir],
        k=5,
        output_path=out_warm,
        spark=spark_session,
        partitions=2,
        sample_fraction=1.0,
        partitioning="lpt",
        use_numba=True,
        warmup_jit=True,
    )
    validate_parquet_schema(out_warm, "kmer_counts")
    assert_kmer_counts_equal(out_warm, {})
    assert res_warm["total_kmers"] == 0
    assert res_warm["distinct_kmers"] == 0
    assert res_warm["extra_timings"]["jit_warmup_sec"] > 0.0

    out_cold = str(tmp_path / "out_cold")
    res_cold = run_kmer_count(
        [run3_dir],
        k=5,
        output_path=out_cold,
        spark=spark_session,
        partitions=2,
        sample_fraction=1.0,
        partitioning="hash",
        use_numba=True,
        warmup_jit=False,
    )
    validate_parquet_schema(out_cold, "kmer_counts")
    assert res_cold["total_kmers"] == 0
    assert res_cold["distinct_kmers"] == 0
    assert res_cold["extra_timings"]["jit_warmup_sec"] == 0.0
    assert res_cold["extra_timings"]["sampling_time_sec"] == 0.0


def test_spark_fastkmer_validation_errors(tmp_path):
    out_dir = str(tmp_path / "unused")
    with pytest.raises(ValueError):
        run_kmer_count([], k=5, output_path=out_dir)
    with pytest.raises(ValueError):
        run_kmer_count(["some/path"], k=0, output_path=out_dir)
    with pytest.raises(ValueError):
        run_kmer_count(["some/path"], k=5, output_path=out_dir, m=6)
    with pytest.raises(ValueError):
        run_kmer_count(["some/path"], k=5, output_path=out_dir, partitioning="round_robin")
    with pytest.raises(ValueError):
        run_kmer_count(["some/path"], k=5, output_path=out_dir, sample_fraction=0.0)
    with pytest.raises(ValueError):
        run_kmer_count(["some/path"], k=5, output_path=out_dir, partitions=0)


def test_spark_fastkmer_phase2_integration_pipeline(spark_session, tmp_path):
    src_root = tmp_path / "src_fixtures"
    generate_all_fixtures(src_root, k=5)

    int_root = tmp_path / "int_storage"
    shutil.copytree(src_root / "raw", int_root / "raw")

    run_preprocessing_pipeline(
        storage_root=str(int_root),
        dataset_id="p2_p4_int",
        dataset_description="Phase 2 to Phase 4 integration test",
        verify_md5=True,
    )

    manifest = load_dataset_manifest(paths.dataset_manifest_path(int_root, "p2_p4_int"))
    seq_paths = resolve_sequence_paths(manifest, int_root)

    sequences = []
    for seq_path in seq_paths:
        sequences.extend(
            pq.read_table(seq_path, columns=["sequence"]).column("sequence").to_pylist()
        )
    expected = count_kmers_reference(sequences, k=5)

    out_dir = str(tmp_path / "int_counts")
    result = run_kmer_count(
        seq_paths,
        k=5,
        output_path=out_dir,
        spark=spark_session,
        partitions=4,
        sample_fraction=1.0,
        partitioning="lpt",
        use_numba=True,
        warmup_jit=False,
    )

    validate_parquet_schema(out_dir, "kmer_counts")
    assert_kmer_counts_equal(out_dir, expected)
    assert result["total_kmers"] == sum(expected.values())
    assert result["distinct_kmers"] == len(expected)
