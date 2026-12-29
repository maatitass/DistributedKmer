"""Shuffle-free sampling to estimate k-mer load per signature bin."""

from collections.abc import Iterable

from src.fastkmer.encoding import encode_sequence_to_2bit, resolve_m, validate_k
from src.fastkmer.superkmers import (
    extract_superkmers_ranges_njit,
    extract_superkmers_ranges_py,
)


def count_signature_weights_local(
    sequences: Iterable[str],
    k: int,
    m: int,
    *,
    use_numba: bool = True,
) -> dict[int, int]:
    """Estimate k-mer count per signature across local sequences without bit packing."""
    validate_k(k)
    effective_m = resolve_m(k, m)
    extractor = extract_superkmers_ranges_njit if use_numba else extract_superkmers_ranges_py
    weights: dict[int, int] = {}

    for sequence in sequences:
        if not sequence or len(sequence) < k:
            continue
        bases = encode_sequence_to_2bit(sequence)
        sig_ids, _, lengths = extractor(bases, k, effective_m)
        for idx in range(int(sig_ids.shape[0])):
            sig_key = int(sig_ids[idx])
            kmer_count = int(lengths[idx]) - k + 1
            weights[sig_key] = weights.get(sig_key, 0) + kmer_count

    return weights


def sample_signature_weights(
    sequences_rdd,
    k: int,
    m: int,
    *,
    sample_fraction: float = 0.01,
    seed: int = 42,
    use_numba: bool = True,
) -> dict[int, int]:
    """Sample sequences_rdd and merge per-signature k-mer weight estimates on the driver."""
    validate_k(k)
    effective_m = resolve_m(k, m)
    if (
        isinstance(sample_fraction, bool)
        or not isinstance(sample_fraction, (int, float))
        or not (0.0 < float(sample_fraction) <= 1.0)
    ):
        raise ValueError(
            f"sample_fraction must be in (0.0, 1.0], got {sample_fraction!r}."
        )

    sampled = sequences_rdd.sample(
        withReplacement=False, fraction=float(sample_fraction), seed=seed
    )
    partition_maps = sampled.mapPartitions(
        lambda it: [count_signature_weights_local(it, k, effective_m, use_numba=use_numba)]
    ).collect()

    merged: dict[int, int] = {}
    for part_map in partition_maps:
        for sig_key, weight in part_map.items():
            merged[sig_key] = merged.get(sig_key, 0) + weight
    return merged
