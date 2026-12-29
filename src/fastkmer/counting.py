"""Streaming per-signature k-mer reconstruction and sort-based local counting."""

from collections.abc import Iterable, Iterator
import itertools

from numba import njit
import numpy as np

from src.fastkmer.encoding import decode_kmers_batch, validate_k


@njit(cache=True)
def extract_canonical_kmers_from_blob_njit(buf: np.ndarray, k: int) -> np.ndarray:
    """Extract canonical uint64 k-mers from concatenated [uint32_le len][packed] records."""
    n_bytes = buf.shape[0]
    total_kmers = 0
    offset = 0

    while offset < n_bytes:
        if offset + 4 > n_bytes:
            raise ValueError("Truncated super-k-mer length header in batch blob.")
        length = (
            int(buf[offset])
            | (int(buf[offset + 1]) << 8)
            | (int(buf[offset + 2]) << 16)
            | (int(buf[offset + 3]) << 24)
        )
        offset += 4
        if length < k:
            raise ValueError("Super-k-mer length is smaller than k.")
        packed_len = (length + 3) >> 2
        if offset + packed_len > n_bytes:
            raise ValueError("Truncated super-k-mer packed payload in batch blob.")
        total_kmers += length - k + 1
        offset += packed_len

    out = np.empty(total_kmers, dtype=np.uint64)
    if total_kmers == 0:
        return out

    mask = (np.uint64(1) << np.uint64(2 * k)) - np.uint64(1)
    rev_shift = np.uint64(2 * (k - 1))
    two = np.uint64(2)
    three = np.uint64(3)
    three_u8 = np.uint8(3)

    offset = 0
    out_pos = 0
    while offset < n_bytes:
        length = (
            int(buf[offset])
            | (int(buf[offset + 1]) << 8)
            | (int(buf[offset + 2]) << 16)
            | (int(buf[offset + 3]) << 24)
        )
        offset += 4
        packed_len = (length + 3) >> 2

        fwd = np.uint64(0)
        rev = np.uint64(0)
        for i in range(length):
            byte_val = buf[offset + (i >> 2)]
            shift = np.uint8(6 - 2 * (i & 3))
            base = np.uint64((byte_val >> shift) & three_u8)
            fwd = ((fwd << two) | base) & mask
            rev = (rev >> two) | ((three ^ base) << rev_shift)
            if i >= k - 1:
                out[out_pos] = fwd if fwd <= rev else rev
                out_pos += 1

        offset += packed_len

    return out


def extract_canonical_kmers_from_blob(
    blob: bytes, k: int, *, use_numba: bool = True
) -> np.ndarray:
    validate_k(k)
    buf = np.frombuffer(blob, dtype=np.uint8)
    fn = (
        extract_canonical_kmers_from_blob_njit
        if use_numba
        else extract_canonical_kmers_from_blob_njit.py_func
    )
    return fn(buf, k)


@njit(cache=True)
def count_sorted_u64_njit(kmers: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Sort kmers in place and run-length count occurrences."""
    n = kmers.shape[0]
    if n == 0:
        return np.empty(0, dtype=np.uint64), np.empty(0, dtype=np.int64)

    kmers.sort()
    unique_codes = np.empty(n, dtype=np.uint64)
    counts = np.empty(n, dtype=np.int64)

    out_idx = 0
    current = kmers[0]
    run_len = 1
    for i in range(1, n):
        value = kmers[i]
        if value == current:
            run_len += 1
        else:
            unique_codes[out_idx] = current
            counts[out_idx] = run_len
            out_idx += 1
            current = value
            run_len = 1

    unique_codes[out_idx] = current
    counts[out_idx] = run_len
    out_idx += 1
    return unique_codes[:out_idx], counts[:out_idx]


def count_sorted_u64(
    kmers: np.ndarray, *, use_numba: bool = True
) -> tuple[np.ndarray, np.ndarray]:
    if use_numba:
        return count_sorted_u64_njit(kmers)
    return np.unique(kmers, return_counts=True)


def _count_signature_blobs(
    blobs: Iterable[bytes], k: int, *, use_numba: bool
) -> list[tuple[str, int]]:
    joined = b"".join(blobs)
    if not joined:
        return []

    buf = np.frombuffer(joined, dtype=np.uint8)
    extractor = (
        extract_canonical_kmers_from_blob_njit
        if use_numba
        else extract_canonical_kmers_from_blob_njit.py_func
    )
    kmers = extractor(buf, k)
    unique_codes, counts = count_sorted_u64(kmers, use_numba=use_numba)
    kmer_strings = decode_kmers_batch(unique_codes, k)
    return list(zip(kmer_strings, counts.tolist()))


def count_signature_bin(
    blobs: Iterable[bytes], k: int, *, use_numba: bool = True
) -> list[tuple[str, int]]:
    validate_k(k)
    return _count_signature_blobs(blobs, k, use_numba=use_numba)


def count_partition_bins(
    sorted_kv_iter: Iterable[tuple[int, bytes]],
    k: int,
    *,
    use_numba: bool = True,
) -> Iterator[tuple[str, int]]:
    """Stream counts one signature bin at a time from a signature-sorted iterator."""
    validate_k(k)
    for _, group in itertools.groupby(sorted_kv_iter, key=lambda kv: kv[0]):
        blobs = (payload for _, payload in group)
        yield from _count_signature_blobs(blobs, k, use_numba=use_numba)
