"""KMC2/FastKmer canonical signature selection with O(L) monotonic deque."""

from numba import njit
import numpy as np

from src.fastkmer.encoding import encode_sequence_to_2bit, resolve_m, validate_k

# Bit 62 ranks invalid m-mers strictly after all valid m-mers (2 * m <= 62 bits).
INVALID_SIG_FLAG = np.uint64(1) << np.uint64(62)
SIG_VALUE_MASK = INVALID_SIG_FLAG - np.uint64(1)


@njit(cache=True)
def is_valid_signature_2bit_njit(canon_mmer: np.uint64, m: int) -> bool:
    """Return True if a canonical m-mer obeys KMC2 signature exclusion rules.

    For m >= 3: disallow prefixes 'AAA' and 'ACA', and disallow 'AA' anywhere
    at position >= 1 (allowing 'AA' only at positions (0, 1) if not 'AAA').
    """
    if m < 3:
        return True

    max_shift = 2 * (m - 3)
    prefix3 = canon_mmer >> np.uint64(max_shift)
    if prefix3 == np.uint64(0) or prefix3 == np.uint64(4):  # AAA=000000, ACA=000100
        return False

    fifteen = np.uint64(0xF)
    zero = np.uint64(0)
    for shift in range(0, max_shift + 1, 2):
        if ((canon_mmer >> np.uint64(shift)) & fifteen) == zero:
            return False
    return True


def is_valid_signature_2bit(
    canon_mmer: int, m: int, *, use_numba: bool = True
) -> bool:
    fn = is_valid_signature_2bit_njit if use_numba else is_valid_signature_2bit_njit.py_func
    return bool(fn(np.uint64(canon_mmer), m))


@njit(cache=True)
def compute_segment_signatures_njit(
    bases: np.ndarray, start: int, end: int, k: int, m: int
) -> np.ndarray:
    """Compute canonical signature IDs for every k-mer in valid ACGT segment bases[start:end]."""
    seg_len = end - start
    num_kmers = seg_len - k + 1
    out = np.empty(num_kmers, dtype=np.uint64)

    num_mmers = seg_len - m + 1
    window = k - m + 1

    dq_idx = np.empty(num_mmers, dtype=np.int64)
    dq_val = np.empty(num_mmers, dtype=np.uint64)
    head = 0
    tail = 0

    mask_m = (np.uint64(1) << np.uint64(2 * m)) - np.uint64(1)
    rev_shift_m = np.uint64(2 * (m - 1))
    two = np.uint64(2)
    three = np.uint64(3)
    zero = np.uint64(0)
    four = np.uint64(4)
    fifteen = np.uint64(0xF)
    max_shift = 2 * (m - 3)

    fwd = np.uint64(0)
    rev = np.uint64(0)

    for i in range(seg_len):
        base = np.uint64(bases[start + i])
        fwd = ((fwd << two) | base) & mask_m
        rev = (rev >> two) | ((three ^ base) << rev_shift_m)

        if i >= m - 1:
            m_idx = i - (m - 1)
            canon = fwd if fwd <= rev else rev

            # Inlined KMC2 check keeps this a leaf kernel so .py_func skips Numba JIT.
            valid = True
            if m >= 3:
                prefix3 = canon >> np.uint64(max_shift)
                if prefix3 == zero or prefix3 == four:
                    valid = False
                else:
                    for shift in range(0, max_shift + 1, 2):
                        if ((canon >> np.uint64(shift)) & fifteen) == zero:
                            valid = False
                            break

            rank = canon if valid else (canon | INVALID_SIG_FLAG)

            while head < tail and dq_val[tail - 1] >= rank:
                tail -= 1
            dq_idx[tail] = m_idx
            dq_val[tail] = rank
            tail += 1

            win_start = m_idx - window + 1
            if win_start >= 0:
                while head < tail and dq_idx[head] < win_start:
                    head += 1
                out[win_start] = dq_val[head] & SIG_VALUE_MASK

    return out


def compute_kmer_signature(kmer: str, m: int, *, use_numba: bool = True) -> int:
    k = validate_k(len(kmer))
    effective_m = resolve_m(k, m)
    bases = encode_sequence_to_2bit(kmer)
    if np.any(bases < 0):
        raise ValueError(f"K-mer contains non-ACGT characters: {kmer!r}")

    fn = (
        compute_segment_signatures_njit
        if use_numba
        else compute_segment_signatures_njit.py_func
    )
    sigs = fn(bases, 0, k, k, effective_m)
    return int(sigs[0])
