"""Pure-Python reference k-mer utilities and cross-engine equality checks."""

from collections import Counter
from collections.abc import Iterable
import numbers
from pathlib import Path
import re

import pyarrow.parquet as pq

_COMPLEMENT = str.maketrans("ACGT", "TGCA")
_NON_ACGT_RE = re.compile(r"[^ACGT]+")


def _validate_k(k: int) -> None:
    if isinstance(k, bool) or not isinstance(k, int) or not (1 <= k <= 31):
        raise ValueError(f"k must be an integer between 1 and 31, got {k!r}.")


def reverse_complement(sequence: str) -> str:
    """Return the uppercase DNA reverse complement; reject non-ACGT bases."""
    upper = sequence.upper()
    if _NON_ACGT_RE.search(upper):
        raise ValueError(f"Sequence contains non-ACGT characters: {sequence!r}")
    return upper.translate(_COMPLEMENT)[::-1]


def canonical_kmer(kmer: str) -> str:
    """Return the lexicographically smaller of a k-mer and its reverse complement."""
    upper = kmer.upper()
    revcomp = reverse_complement(upper)
    return upper if upper <= revcomp else revcomp


def extract_canonical_kmers(sequence: str, k: int) -> list[str]:
    """Extract canonical k-mers, splitting on ambiguous/non-ACGT characters.

    Splitting prevents creating artificial k-mers across 'N' or IUPAC bases.
    """
    _validate_k(k)
    kmers: list[str] = []
    for segment in _NON_ACGT_RE.split(sequence.upper()):
        if len(segment) < k:
            continue
        for start in range(len(segment) - k + 1):
            kmer = segment[start : start + k]
            kmers.append(canonical_kmer(kmer))
    return kmers


def count_kmers_reference(sequences: Iterable[str], k: int) -> dict[str, int]:
    """Count canonical k-mers across sequences, preserving duplicate reads."""
    _validate_k(k)
    counts: Counter[str] = Counter()
    for sequence in sequences:
        counts.update(extract_canonical_kmers(sequence, k))
    return dict(counts)


def _to_count_int(value: object, kmer: str) -> int:
    if isinstance(value, bool) or not isinstance(value, numbers.Integral):
        raise ValueError(f"Count for k-mer '{kmer}' must be an integer, got {value!r}.")
    return int(value)


def _pairs_to_counts_dict(pairs: Iterable[tuple[object, object]], label: str) -> dict[str, int]:
    """Build a dict from (kmer, count) pairs, failing on duplicate k-mers."""
    result: dict[str, int] = {}
    for kmer, count in pairs:
        if not isinstance(kmer, str):
            raise ValueError(f"{label} contains non-string k-mer: {kmer!r}")
        if kmer in result:
            raise ValueError(f"{label} contains duplicate k-mer: '{kmer}'")
        result[kmer] = _to_count_int(count, kmer)
    return result


def _normalize_counts(data: object, label: str) -> dict[str, int]:
    """Convert supported k-mer count containers into dict[str, int] without importing Spark."""
    if isinstance(data, dict):
        return _pairs_to_counts_dict(data.items(), label)

    if isinstance(data, (str, Path)):
        table = pq.read_table(str(data), columns=["kmer", "count"])
        columns = table.to_pydict()
        return _pairs_to_counts_dict(zip(columns["kmer"], columns["count"]), label)

    # Duck-type PySpark DataFrame to avoid importing pyspark when not needed.
    if hasattr(data, "collect") and hasattr(data, "select"):
        rows = data.select("kmer", "count").collect()
        return _pairs_to_counts_dict(((r["kmer"], r["count"]) for r in rows), label)

    if hasattr(data, "to_pydict") and hasattr(data, "column_names"):
        if "kmer" not in data.column_names or "count" not in data.column_names:
            raise ValueError(f"{label} table must contain 'kmer' and 'count' columns.")
        columns = data.to_pydict()
        return _pairs_to_counts_dict(zip(columns["kmer"], columns["count"]), label)

    if hasattr(data, "columns") and hasattr(data, "itertuples"):
        if "kmer" not in data.columns or "count" not in data.columns:
            raise ValueError(f"{label} DataFrame must contain 'kmer' and 'count' columns.")
        return _pairs_to_counts_dict(zip(data["kmer"], data["count"]), label)

    raise TypeError(
        f"Unsupported k-mer counts type for {label}: {type(data).__name__}"
    )


def assert_kmer_counts_equal(actual: object, expected: object) -> None:
    """Assert exact equality of two k-mer count tables (totals, keys, and values)."""
    actual_counts = _normalize_counts(actual, "actual")
    expected_counts = _normalize_counts(expected, "expected")

    actual_total = sum(actual_counts.values())
    expected_total = sum(expected_counts.values())
    missing = sorted(set(expected_counts) - set(actual_counts))
    extra = sorted(set(actual_counts) - set(expected_counts))
    mismatched = sorted(
        kmer
        for kmer in (set(actual_counts) & set(expected_counts))
        if actual_counts[kmer] != expected_counts[kmer]
    )

    if not missing and not extra and not mismatched and actual_total == expected_total:
        return

    details = [
        f"total actual={actual_total} expected={expected_total}",
        f"distinct actual={len(actual_counts)} expected={len(expected_counts)}",
    ]
    if missing:
        details.append(f"missing={missing[:5]}")
    if extra:
        details.append(f"extra={extra[:5]}")
    if mismatched:
        sample = [
            f"{kmer}: {actual_counts[kmer]} != {expected_counts[kmer]}"
            for kmer in mismatched[:5]
        ]
        details.append(f"mismatched={sample}")
    raise AssertionError("K-mer counts differ: " + "; ".join(details))
