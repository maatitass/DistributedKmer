"""Main entrypoint and navigation shell for the Streamlit analytics dashboard."""

from pathlib import Path
import sys

import streamlit as st

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dashboard.queries import get_storage_overview, resolve_storage_root

PAGES_DIR = Path(__file__).resolve().parent / "pages"
PERF_PAGE = str(PAGES_DIR / "1_performance.py")
GENOMIC_PAGE = str(PAGES_DIR / "2_genomic.py")


@st.cache_data
def _cached_overview(storage_root: str) -> dict:
    return get_storage_overview(storage_root)


def render_home() -> None:
    st.title("Distributed K-mer Analytics")
    storage_root = resolve_storage_root()
    st.caption(f"Storage: `{storage_root}` · Read-only Parquet via DuckDB")

    overview = _cached_overview(storage_root)

    c1, c2, c3, c4 = st.columns(4)
    c1.metric(
        "Benchmark Runs",
        f"{overview['experiments_ok']} OK",
        f"{overview['experiments_failed']} failed" if overview["experiments_failed"] else None,
        delta_color="inverse" if overview["experiments_failed"] else "off",
        border=True,
    )
    c2.metric("Genomic Samples", overview["sample_summary_rows"], border=True)
    c3.metric("QC Runs", overview["quality_runs_count"], border=True)
    c4.metric("Spark Stages", overview["stages_count"], border=True)

    st.write("")
    left, right = st.columns(2)
    with left:
        with st.container(border=True):
            st.subheader(":material/speed: Performance Analytics")
            st.write(
                "Compare execution time, throughput, scaling, shuffle volume, "
                "and task balance across DuckDB, Spark, and FastKmer-Py."
            )
            st.page_link(
                PERF_PAGE,
                label="Open Performance Analytics",
                icon=":material/arrow_forward:",
            )

    with right:
        with st.container(border=True):
            st.subheader(":material/biotech: Genomic Analytics")
            st.write(
                "Explore per-sample k-mer stats, top frequent k-mers, search, "
                "spectra, read quality, and geographic metadata offline."
            )
            st.page_link(
                GENOMIC_PAGE,
                label="Open Genomic Analytics",
                icon=":material/arrow_forward:",
            )

    if overview["experiments_total"] == 0 and overview["sample_summary_rows"] == 0:
        st.info(
            "No results found under the active storage root. Run:\n"
            "- `uv run python -m benchmarks.runner --suite dev_smoke`\n"
            "- `uv run python -m analytics.genomic_statistics --dataset dev --k 21 --engine fastkmer`"
        )


def main() -> None:
    st.set_page_config(page_title="Distributed K-mer Analytics", layout="wide")
    pg = st.navigation(
        [
            st.Page(render_home, title="Overview", icon=":material/home:", default=True),
            st.Page(PERF_PAGE, title="Performance Analytics", icon=":material/speed:"),
            st.Page(GENOMIC_PAGE, title="Genomic Analytics", icon=":material/biotech:"),
        ]
    )
    pg.run()


if __name__ == "__main__":
    main()
