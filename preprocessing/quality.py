"""Streaming quality-control (QC) statistics accumulator for FASTQ runs."""

from collections import Counter
import json


def count_ambiguous_bases(sequence: str) -> int:
    """Count bases outside the canonical {A, C, G, T} alphabet."""
    upper = sequence.upper()
    canonical = (
        upper.count("A") + upper.count("C") + upper.count("G") + upper.count("T")
    )
    return len(upper) - canonical


def sum_phred_scores(quality: str) -> int:
    """Return the sum of Phred+33 quality scores for an ASCII quality string."""
    # Encoding to ASCII bytes lets sum() run in C instead of a per-character Python loop.
    return sum(quality.encode("ascii")) - 33 * len(quality)


def init_quality_stats(run_id: str, sample_id: str) -> dict:
    """Initialize a mutable QC accumulator for one sequencing run."""
    return {
        "run_id": run_id,
        "sample_id": sample_id,
        "valid_reads": 0,
        "invalid_reads": 0,
        "total_bases": 0,
        "ambiguous_bases": 0,
        "min_read_length": None,
        "max_read_length": 0,
        "phred_sum": 0,
        "length_counts": Counter(),
    }


def update_quality_stats(stats: dict, sequence: str, quality: str) -> None:
    """Accumulate length, ambiguity, and Phred metrics for one valid read."""
    read_len = len(sequence)
    stats["valid_reads"] += 1
    stats["total_bases"] += read_len
    stats["ambiguous_bases"] += count_ambiguous_bases(sequence)
    stats["phred_sum"] += sum_phred_scores(quality)
    stats["length_counts"][read_len] += 1

    if stats["min_read_length"] is None or read_len < stats["min_read_length"]:
        stats["min_read_length"] = read_len
    if read_len > stats["max_read_length"]:
        stats["max_read_length"] = read_len


def record_invalid_read(stats: dict) -> None:
    """Count one malformed or truncated FASTQ record."""
    stats["invalid_reads"] += 1


def finalize_quality_report(stats: dict) -> dict:
    """Produce a row dict matching src.common.schemas.SCHEMAS['quality_reports']."""
    valid_reads = stats["valid_reads"]
    invalid_reads = stats["invalid_reads"]
    total_bases = stats["total_bases"]

    if valid_reads > 0:
        min_len = int(stats["min_read_length"])
        max_len = int(stats["max_read_length"])
        mean_len = float(total_bases / valid_reads)
        mean_phred = float(stats["phred_sum"] / total_bases) if total_bases > 0 else 0.0
        histogram = {
            str(length): count
            for length, count in sorted(stats["length_counts"].items())
        }
    else:
        min_len = 0
        max_len = 0
        mean_len = 0.0
        mean_phred = 0.0
        histogram = {}

    return {
        "run_id": stats["run_id"],
        "sample_id": stats["sample_id"],
        "total_reads": valid_reads + invalid_reads,
        "valid_reads": valid_reads,
        "invalid_reads": invalid_reads,
        "total_bases": total_bases,
        "ambiguous_bases": stats["ambiguous_bases"],
        "min_read_length": min_len,
        "mean_read_length": mean_len,
        "max_read_length": max_len,
        "mean_phred_score": mean_phred,
        "length_histogram_json": json.dumps(histogram),
    }
