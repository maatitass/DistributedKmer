"""Home overview page for the Distributed K-mer Counting Streamlit dashboard."""

from pathlib import Path
import sys

import streamlit as st

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dashboard.queries import get_storage_overview, resolve_storage_root


@st.cache_data
def _cached_overview(storage_root: str) -> dict:
    return get_storage_overview(storage_root)


def main() -> None:
    st.set_page_config(page_title="Distributed K-mer Analytics", layout="wide")
    st.title("Distributed K-mer Counting — Analytics Dashboard")

    storage_root = resolve_storage_root()
    st.caption(f"Active storage root: `{storage_root}` (read-only Parquet queries via DuckDB)")

    overview = _cached_overview(storage_root)

    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric(
        "Benchmark Runs (OK)",
        overview["experiments_ok"],
        f"{overview['experiments_failed']} failed" if overview["experiments_failed"] else None,
        delta_color="inverse" if overview["experiments_failed"] else "off",
    )
    col2.metric("Spark Stages", overview["stages_count"])
    col3.metric("Sample Summaries", overview["sample_summary_rows"])
    col4.metric("QC Report Runs", overview["quality_runs_count"])
    col5.metric("Sample Metadata Rows", overview["samples_count"])

    st.divider()

    left, right = st.columns(2)
    with left:
        st.subheader("Performance Analytics")
        st.write(
            "Compare execution time, throughput, strong and weak scaling, "
            "shuffle/spill volumes, load balance, Spark stages, and failed runs "
            "across DuckDB, Spark SQL, Spark RDD, and FastKmer-Py."
        )
    with right:
        st.subheader("Genomic Analytics")
        st.write(
            "Explore per-sample k-mer KPIs, relative frequencies of top k-mers, "
            "canonical k-mer search, k-mer spectra, read quality metrics, "
            "and environmental context on an offline world map."
        )

    if overview["genomic_datasets"]:
        datasets_str = ", ".join(f"`{d}`" for d in overview["genomic_datasets"])
        ks_str = ", ".join(f"`{k}`" for k in overview["genomic_k_values"])
        st.info(f"Available genomic analytics — datasets: {datasets_str} | k values: {ks_str}")

    if overview["experiments_total"] == 0 and overview["sample_summary_rows"] == 0:
        st.info(
            "No benchmark or genomic analytics Parquet files were found under the active "
            "storage root. Generate results with:\n"
            "- `uv run python -m benchmarks.runner --suite dev_smoke`\n"
            "- `uv run python -m analytics.genomic_statistics --dataset dev --k 21 --engine fastkmer`"
        )


if __name__ == "__main__":
    main()
