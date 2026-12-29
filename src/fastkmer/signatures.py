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


def is_valid_signature_2bit_py(canon_mmer: int, m: int) -> bool:
    """Pure-Python reference for is_valid_signature_2bit_njit."""
    if m < 3:
        return True

    value = int(canon_mmer)
    max_shift = 2 * (m - 3)
    prefix3 = value >> max_shift
    if prefix3 == 0 or prefix3 == 4:
        return False

    for shift in range(0, max_shift + 1, 2):
        if ((value >> shift) & 0xF) == 0:
            return False
    return True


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
    inv_flag = np.uint64(1) << np.uint64(62)
    val_mask = inv_flag - np.uint64(1)

    fwd = np.uint64(0)
    rev = np.uint64(0)

    for i in range(seg_len):
        base = np.uint64(bases[start + i])
        fwd = ((fwd << two) | base) & mask_m
        rev = (rev >> two) | ((three ^ base) << rev_shift_m)

        if i >= m - 1:
            m_idx = i - (m - 1)
            canon = fwd if fwd <= rev else rev
            rank = canon if is_valid_signature_2bit_njit(canon, m) else (canon | inv_flag)

            while head < tail and dq_val[tail - 1] >= rank:
                tail -= 1
            dq_idx[tail] = m_idx
            dq_val[tail] = rank
            tail += 1

            win_start = m_idx - window + 1
            if win_start >= 0:
                while head < tail and dq_idx[head] < win_start:
                    head += 1
                out[win_start] = dq_val[head] & val_mask

    return out


def compute_segment_signatures_py(
    bases: np.ndarray, start: int, end: int, k: int, m: int
) -> np.ndarray:
    """Pure-Python reference for compute_segment_signatures_njit."""
    seg_len = end - start
    num_kmers = seg_len - k + 1
    out = np.empty(num_kmers, dtype=np.uint64)

    num_mmers = seg_len - m + 1
    window = k - m + 1

    dq_idx = [0] * num_mmers
    dq_val = [0] * num_mmers
    head = 0
    tail = 0

    mask_m = (1 << (2 * m)) - 1
    rev_shift_m = 2 * (m - 1)
    inv_flag = 1 << 62
    val_mask = inv_flag - 1

    fwd = 0
    rev = 0

    for i in range(seg_len):
        base = int(bases[start + i])
        fwd = ((fwd << 2) | base) & mask_m
        rev = (rev >> 2) | ((3 ^ base) << rev_shift_m)

        if i >= m - 1:
            m_idx = i - (m - 1)
            canon = fwd if fwd <= rev else rev
            rank = canon if is_valid_signature_2bit_py(canon, m) else (canon | inv_flag)

            while head < tail and dq_val[tail - 1] >= rank:
                tail -= 1
            dq_idx[tail] = m_idx
            dq_val[tail] = rank
            tail += 1

            win_start = m_idx - window + 1
            if win_start >= 0:
                while head < tail and dq_idx[head] < win_start:
                    head += 1
                out[win_start] = dq_val[head] & val_mask

    return out


def compute_kmer_signature(kmer: str, m: int, *, use_numba: bool = True) -> int:
    """Compute the canonical signature ID for a single ACGT k-mer string."""
    k = validate_k(len(kmer))
    effective_m = resolve_m(k, m)
    bases = encode_sequence_to_2bit(kmer)
    if np.any(bases < 0):
        raise ValueError(f"K-mer contains non-ACGT characters: {kmer!r}")

    fn = compute_segment_signatures_njit if use_numba else compute_segment_signatures_py
    sigs = fn(bases, 0, k, k, effective_m)
    return int(sigs[0])
