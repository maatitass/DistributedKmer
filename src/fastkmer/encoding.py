"""2-bit DNA encoding, parameter validation, and super-k-mer bit packing."""

from numba import njit
import numpy as np

BASE_TO_2BIT = np.full(256, -1, dtype=np.int8)
BASE_TO_2BIT[ord("A")] = 0
BASE_TO_2BIT[ord("a")] = 0
BASE_TO_2BIT[ord("C")] = 1
BASE_TO_2BIT[ord("c")] = 1
BASE_TO_2BIT[ord("G")] = 2
BASE_TO_2BIT[ord("g")] = 2
BASE_TO_2BIT[ord("T")] = 3
BASE_TO_2BIT[ord("t")] = 3

BIT2_TO_ASCII = np.array([ord("A"), ord("C"), ord("G"), ord("T")], dtype=np.uint8)


def validate_k(k: int) -> int:
    """Validate that k is an integer in [1, 31] (excluding bool)."""
    if isinstance(k, bool) or not isinstance(k, int) or not (1 <= k <= 31):
        raise ValueError(f"k must be an integer between 1 and 31, got {k!r}.")
    return k


def resolve_m(k: int, m: int | None = None) -> int:
    """Resolve and validate signature length m for a given k-mer length k."""
    validate_k(k)
    if m is None:
        return 7 if k >= 8 else max(1, k - 1)
    if isinstance(m, bool) or not isinstance(m, int) or not (1 <= m <= k):
        raise ValueError(f"m must be an integer between 1 and k={k}, got {m!r}.")
    return m


def encode_sequence_to_2bit(sequence: str) -> np.ndarray:
    """Encode a DNA string into an int8 array (A=0, C=1, G=2, T=3, other=-1)."""
    raw = np.frombuffer(sequence.encode("ascii", errors="replace"), dtype=np.uint8)
    return BASE_TO_2BIT[raw]


def encode_kmer_2bit(kmer: str) -> int:
    """Encode an ACGT k-mer (1 <= k <= 31) into a big-endian 2-bit integer."""
    k = validate_k(len(kmer))
    encoded = encode_sequence_to_2bit(kmer)
    if np.any(encoded < 0):
        raise ValueError(f"K-mer contains non-ACGT characters: {kmer!r}")

    code = 0
    for idx in range(k):
        code = (code << 2) | int(encoded[idx])
    return code


def decode_kmer_2bit(code: int, k: int) -> str:
    """Decode a big-endian 2-bit integer into an uppercase k-mer string."""
    validate_k(k)
    if isinstance(code, bool) or not isinstance(code, (int, np.integer)):
        raise ValueError(f"code must be an integer, got {code!r}.")

    value = int(code)
    max_code = 1 << (2 * k)
    if not (0 <= value < max_code):
        raise ValueError(f"code={value} out of range for k={k} (expected [0, {max_code})).")

    chars = bytearray(k)
    for pos in range(k - 1, -1, -1):
        chars[pos] = int(BIT2_TO_ASCII[value & 3])
        value >>= 2
    return chars.decode("ascii")


def decode_kmers_batch(codes: np.ndarray, k: int) -> list[str]:
    """Vectorized decoding of a 1D uint64 array of k-mer codes into strings."""
    validate_k(k)
    codes_u64 = np.asarray(codes, dtype=np.uint64)
    n = int(codes_u64.shape[0])
    if n == 0:
        return []

    out = np.empty((n, k), dtype=np.uint8)
    mask = np.uint64(3)
    for pos in range(k):
        shift = np.uint64(2 * (k - 1 - pos))
        out[:, pos] = BIT2_TO_ASCII[(codes_u64 >> shift) & mask]

    flat = out.tobytes().decode("ascii")
    return [flat[i * k : (i + 1) * k] for i in range(n)]


@njit(cache=True)
def pack_2bit_slice_njit(bases: np.ndarray, start: int, length: int) -> np.ndarray:
    """Pack bases[start : start + length] (values 0..3) at 4 bases per byte, MSB-first."""
    num_bytes = (length + 3) // 4
    packed = np.zeros(num_bytes, dtype=np.uint8)
    for i in range(length):
        byte_idx = i >> 2
        shift = np.uint8(6 - 2 * (i & 3))
        packed[byte_idx] |= np.uint8(bases[start + i]) << shift
    return packed


def pack_2bit_slice_py(bases: np.ndarray, start: int, length: int) -> np.ndarray:
    """Pure-Python reference for pack_2bit_slice_njit."""
    num_bytes = (length + 3) // 4
    packed = np.zeros(num_bytes, dtype=np.uint8)
    for i in range(length):
        byte_idx = i >> 2
        shift = 6 - 2 * (i & 3)
        packed[byte_idx] |= (int(bases[start + i]) & 3) << shift
    return packed


def pack_superkmer_2bit(
    bases: np.ndarray, start: int, length: int, *, use_numba: bool = True
) -> bytes:
    """Pack a valid ACGT super-k-mer slice into compact 2-bit bytes."""
    if start < 0 or length < 0 or start + length > len(bases):
        raise ValueError(
            f"Invalid slice start={start}, length={length} for array of length {len(bases)}."
        )
    packer = pack_2bit_slice_njit if use_numba else pack_2bit_slice_py
    return packer(bases, start, length).tobytes()


def unpack_superkmer_2bit(packed: bytes | np.ndarray, length: int) -> np.ndarray:
    """Unpack length bases (0..3) from an MSB-first 2-bit packed buffer."""
    if isinstance(length, bool) or not isinstance(length, int) or length < 0:
        raise ValueError(f"length must be a non-negative integer, got {length!r}.")

    buf = np.frombuffer(packed, dtype=np.uint8) if isinstance(packed, (bytes, bytearray, memoryview)) else np.asarray(packed, dtype=np.uint8)
    needed_bytes = (length + 3) // 4
    if buf.shape[0] < needed_bytes:
        raise ValueError(
            f"Packed buffer too short for length={length}: need {needed_bytes} bytes, got {buf.shape[0]}."
        )

    bases = np.empty(length, dtype=np.int8)
    for i in range(length):
        byte_val = int(buf[i >> 2])
        shift = 6 - 2 * (i & 3)
        bases[i] = (byte_val >> shift) & 3
    return bases
