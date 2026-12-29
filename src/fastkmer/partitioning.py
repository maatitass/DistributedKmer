"""Deterministic signature hashing and LPT workload-balancing partitioning."""

import heapq

_U64_MASK = 0xFFFFFFFFFFFFFFFF


def _validate_num_partitions(num_partitions: int) -> int:
    if (
        isinstance(num_partitions, bool)
        or not isinstance(num_partitions, int)
        or num_partitions < 1
    ):
        raise ValueError(
            f"num_partitions must be a positive integer, got {num_partitions!r}."
        )
    return num_partitions


def deterministic_sig_hash(sig_id: int) -> int:
    """SplitMix64 finalizer in pure Python int arithmetic (cross-process deterministic)."""
    x = int(sig_id) & _U64_MASK
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & _U64_MASK
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & _U64_MASK
    return (x ^ (x >> 31)) & _U64_MASK


def hash_partition(sig_id: int, num_partitions: int) -> int:
    """Map a signature deterministically to [0, num_partitions)."""
    _validate_num_partitions(num_partitions)
    return deterministic_sig_hash(sig_id) % num_partitions


def build_lpt_partition_map(
    sig_weights: dict[int, int], num_partitions: int
) -> dict[int, int]:
    """Assign signatures to partitions using Longest Processing Time (LPT) scheduling."""
    _validate_num_partitions(num_partitions)
    if not sig_weights:
        return {}

    loads: list[tuple[int, int]] = [(0, p) for p in range(num_partitions)]
    heapq.heapify(loads)

    ordered = sorted(
        ((int(sig_id), weight) for sig_id, weight in sig_weights.items()),
        key=lambda item: (-item[1], item[0]),
    )

    mapping: dict[int, int] = {}
    for sig_id, weight in ordered:
        if isinstance(weight, bool) or not isinstance(weight, int) or weight < 0:
            raise ValueError(
                f"Weight for signature {sig_id} must be a non-negative integer, got {weight!r}."
            )
        current_load, partition_id = heapq.heappop(loads)
        mapping[sig_id] = partition_id
        heapq.heappush(loads, (current_load + weight, partition_id))
    return mapping


def assign_partition(
    sig_id: int,
    num_partitions: int,
    sig_to_partition: dict[int, int] | None = None,
) -> int:
    _validate_num_partitions(num_partitions)
    sig_key = int(sig_id)
    if sig_to_partition is not None:
        assigned = sig_to_partition.get(sig_key)
        if assigned is not None:
            return assigned
    return deterministic_sig_hash(sig_key) % num_partitions


def make_partition_func(
    num_partitions: int,
    *,
    partitioning: str = "lpt",
    sig_to_partition_bc=None,
):
    """Build a picklable partitionFunc for RDD.repartitionAndSortWithinPartitions."""
    _validate_num_partitions(num_partitions)
    if partitioning not in ("lpt", "hash"):
        raise ValueError(
            f"partitioning must be 'lpt' or 'hash', got {partitioning!r}."
        )

    if partitioning == "hash":
        def _hash_part(sig_id: int) -> int:
            return deterministic_sig_hash(sig_id) % num_partitions

        return _hash_part

    def _lpt_part(sig_id: int) -> int:
        sig_key = int(sig_id)
        if sig_to_partition_bc is not None:
            assigned = sig_to_partition_bc.value.get(sig_key)
            if assigned is not None:
                return assigned
        return deterministic_sig_hash(sig_key) % num_partitions

    return _lpt_part
