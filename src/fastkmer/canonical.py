"""2-bit DNA reverse complement and canonical k-mer helpers."""

from numba import njit
import numpy as np

from src.fastkmer.encoding import validate_k


@njit(cache=True)
def reverse_complement_2bit_njit(code: np.uint64, k: int) -> np.uint64:
    """Compute the reverse complement of a 2-bit encoded k-mer."""
    rc = np.uint64(0)
    x = code
    three = np.uint64(3)
    two = np.uint64(2)
    for _ in range(k):
        rc = (rc << two) | (three ^ (x & three))
        x >>= two
    return rc


@njit(cache=True)
def canonical_2bit_njit(code: np.uint64, k: int) -> np.uint64:
    """Return the canonical form min(code, reverse_complement(code))."""
    rc = reverse_complement_2bit_njit(code, k)
    return code if code <= rc else rc


def _validate_kmer_code(code: int, k: int) -> int:
    validate_k(k)
    if isinstance(code, bool) or not isinstance(code, (int, np.integer)):
        raise ValueError(f"code must be an integer, got {code!r}.")
    value = int(code)
    if not (0 <= value < (1 << (2 * k))):
        raise ValueError(f"code={value} out of range for k={k}.")
    return value


def reverse_complement_2bit(code: int, k: int, *, use_numba: bool = True) -> int:
    value = _validate_kmer_code(code, k)
    fn = reverse_complement_2bit_njit if use_numba else reverse_complement_2bit_njit.py_func
    return int(fn(np.uint64(value), k))


def canonical_2bit(code: int, k: int, *, use_numba: bool = True) -> int:
    value = _validate_kmer_code(code, k)
    rc = reverse_complement_2bit(value, k, use_numba=use_numba)
    return value if value <= rc else rc
