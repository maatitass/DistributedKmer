"""Unit and Spark E2E tests for Phase 4 FastKmer-Py modules."""

import random

import numpy as np
import pytest

from src.common.kmer_utils import canonical_kmer, reverse_complement
from src.fastkmer.canonical import (
    canonical_2bit,
    canonical_2bit_py,
    reverse_complement_2bit,
    reverse_complement_2bit_py,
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
from src.fastkmer.signatures import (
    compute_kmer_signature,
    is_valid_signature_2bit_njit,
    is_valid_signature_2bit_py,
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
