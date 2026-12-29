"""Super-k-mer extraction (splitting on ambiguous bases) and local per-signature batching."""

from collections.abc import Iterable, Iterator
import struct

from numba import njit
import numpy as np

from src.fastkmer.encoding import (
    encode_sequence_to_2bit,
    pack_2bit_slice_njit,
    resolve_m,
    validate_k,
)
from src.fastkmer.signatures import compute_segment_signatures_njit

DEFAULT_FLUSH_BYTES = 16 * 1024 * 1024
_LEN_HEADER = struct.Struct("<I")


@njit(cache=True)
def extract_superkmers_ranges_njit(
    bases: np.ndarray, k: int, m: int
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Split on non-ACGT (< 0) and group consecutive k-mers sharing the same signature."""
    n = bases.shape[0]
    if n < k:
        return (
            np.empty(0, dtype=np.uint64),
            np.empty(0, dtype=np.int64),
            np.empty(0, dtype=np.int64),
        )

    max_runs = n - k + 1
    sig_ids = np.empty(max_runs, dtype=np.uint64)
    starts = np.empty(max_runs, dtype=np.int64)
    lengths = np.empty(max_runs, dtype=np.int64)
    out_count = 0

    pos = 0
    while pos < n:
        while pos < n and bases[pos] < 0:
            pos += 1
        seg_start = pos
        while pos < n and bases[pos] >= 0:
            pos += 1
        seg_end = pos

        if seg_end - seg_start < k:
            continue

        sigs = compute_segment_signatures_njit(bases, seg_start, seg_end, k, m)
        num_kmers = sigs.shape[0]
        run_start = 0
        current_sig = sigs[0]

        for idx in range(1, num_kmers):
            if sigs[idx] != current_sig:
                sig_ids[out_count] = current_sig
                starts[out_count] = seg_start + run_start
                lengths[out_count] = (idx - run_start) + k - 1
                out_count += 1
                run_start = idx
                current_sig = sigs[idx]

        sig_ids[out_count] = current_sig
        starts[out_count] = seg_start + run_start
        lengths[out_count] = (num_kmers - run_start) + k - 1
        out_count += 1

    return sig_ids[:out_count], starts[:out_count], lengths[:out_count]


def extract_superkmers_ranges_py(
    bases: np.ndarray, k: int, m: int
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Pure-Python reference for extract_superkmers_ranges_njit."""
    n = int(bases.shape[0])
    if n < k:
        return (
            np.empty(0, dtype=np.uint64),
            np.empty(0, dtype=np.int64),
            np.empty(0, dtype=np.int64),
        )

    sig_list: list[int] = []
    start_list: list[int] = []
    len_list: list[int] = []

    pos = 0
    while pos < n:
        while pos < n and bases[pos] < 0:
            pos += 1
        seg_start = pos
        while pos < n and bases[pos] >= 0:
            pos += 1
        seg_end = pos

        if seg_end - seg_start < k:
            continue

        sigs = compute_segment_signatures_njit.py_func(bases, seg_start, seg_end, k, m)
        num_kmers = int(sigs.shape[0])
        run_start = 0
        current_sig = int(sigs[0])

        for idx in range(1, num_kmers):
            sig_val = int(sigs[idx])
            if sig_val != current_sig:
                sig_list.append(current_sig)
                start_list.append(seg_start + run_start)
                len_list.append((idx - run_start) + k - 1)
                run_start = idx
                current_sig = sig_val

        sig_list.append(current_sig)
        start_list.append(seg_start + run_start)
        len_list.append((num_kmers - run_start) + k - 1)

    return (
        np.array(sig_list, dtype=np.uint64),
        np.array(start_list, dtype=np.int64),
        np.array(len_list, dtype=np.int64),
    )


def extract_superkmers_ranges(
    bases: np.ndarray, k: int, m: int, *, use_numba: bool = True
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Extract (sig_ids, starts, lengths) arrays from a 2-bit int8 sequence array."""
    validate_k(k)
    effective_m = resolve_m(k, m)
    fn = extract_superkmers_ranges_njit if use_numba else extract_superkmers_ranges_py
    return fn(bases, k, effective_m)


def extract_superkmers_strings(
    sequence: str, k: int, m: int, *, use_numba: bool = True
) -> list[tuple[int, str]]:
    """Return (sig_id, superkmer_string) pairs for readable inspection and tests."""
    validate_k(k)
    effective_m = resolve_m(k, m)
    upper = sequence.upper()
    bases = encode_sequence_to_2bit(upper)
    sig_ids, starts, lengths = extract_superkmers_ranges(
        bases, k, effective_m, use_numba=use_numba
    )
    return [
        (int(sig_ids[i]), upper[int(starts[i]) : int(starts[i]) + int(lengths[i])])
        for i in range(int(sig_ids.shape[0]))
    ]


def batch_superkmers_from_sequences(
    sequences: Iterable[str],
    k: int,
    m: int,
    *,
    use_numba: bool = True,
    flush_bytes: int = DEFAULT_FLUSH_BYTES,
) -> Iterator[tuple[int, bytes]]:
    """Emit (sig_id, packed_batch_bytes) pairs bounded by flush_bytes.

    Each record inside packed_batch_bytes has layout:
        [uint32_le length][ceil(length / 4) MSB-first 2-bit packed bytes].
    """
    validate_k(k)
    effective_m = resolve_m(k, m)
    if isinstance(flush_bytes, bool) or not isinstance(flush_bytes, int) or flush_bytes <= 0:
        raise ValueError(f"flush_bytes must be a positive integer, got {flush_bytes!r}.")

    batches: dict[int, bytearray] = {}
    buffered_bytes = 0
    extractor = extract_superkmers_ranges_njit if use_numba else extract_superkmers_ranges_py
    packer = pack_2bit_slice_njit if use_numba else pack_2bit_slice_njit.py_func
    pack_header = _LEN_HEADER.pack

    for sequence in sequences:
        if not sequence or len(sequence) < k:
            continue
        bases = encode_sequence_to_2bit(sequence)
        sig_ids, starts, lengths = extractor(bases, k, effective_m)
        num_runs = int(sig_ids.shape[0])
        for idx in range(num_runs):
            # Convert NumPy uint64 scalar to Python int to avoid NumPy 2.x dict/pickle issues.
            sig_key = int(sig_ids[idx])
            start = int(starts[idx])
            length = int(lengths[idx])
            packed = packer(bases, start, length).tobytes()

            buf = batches.get(sig_key)
            if buf is None:
                buf = bytearray()
                batches[sig_key] = buf
            buf.extend(pack_header(length))
            buf.extend(packed)
            buffered_bytes += 4 + len(packed)

        if buffered_bytes >= flush_bytes:
            for sig_key, buf in batches.items():
                yield (sig_key, bytes(buf))
            batches.clear()
            buffered_bytes = 0

    for sig_key, buf in batches.items():
        yield (sig_key, bytes(buf))
