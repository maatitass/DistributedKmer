"""Phase 6 genomic analytics package (per-sample counts and descriptive comparisons)."""

from analytics.genomic_statistics import (
    group_sequence_paths_by_sample,
    run_genomic_analytics,
)
from analytics.sample_comparison import (
    build_top_kmers_table,
    compare_top_kmers_matrix,
    load_sample_comparison,
    summarize_by_ocean,
)

__all__ = [
    "build_top_kmers_table",
    "compare_top_kmers_matrix",
    "group_sequence_paths_by_sample",
    "load_sample_comparison",
    "run_genomic_analytics",
    "summarize_by_ocean",
]
