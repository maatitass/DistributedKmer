"""Genomic Analytics page (SPEC.md §19.2, offline scatter_geo map)."""

from pathlib import Path
import sys

import pandas as pd
import plotly.express as px
import streamlit as st

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from dashboard.queries import (
    compare_top_kmers_matrix,
    load_kmer_spectrum,
    load_quality_reports,
    load_sample_comparison,
    parse_read_length_histogram,
    resolve_storage_root,
    search_kmer,
    summarize_by_ocean,
)


@st.cache_data
def _cached_comparison(storage_root: str) -> pd.DataFrame:
    return load_sample_comparison(storage_root)


@st.cache_data
def _cached_spectrum(storage_root: str, dataset_id: str, k: int) -> pd.DataFrame:
    return load_kmer_spectrum(storage_root, dataset_id=dataset_id, k=k)


@st.cache_data
def _cached_quality(storage_root: str) -> pd.DataFrame:
    return load_quality_reports(storage_root)


def _clean_ocean(value: object) -> str:
    if value is None or pd.isna(value):
        return "Unknown"
    text = str(value).strip()
    return text if text else "Unknown"


def _render_overview_tab(
    filtered_df: pd.DataFrame,
    storage_root: str,
    dataset_id: str,
    k: int,
    sample_ids: list[str],
) -> None:
    st.subheader("Per-Sample K-mer Summary")
    display_cols = [
        "sample_id",
        "ocean_label",
        "total_kmers",
        "distinct_kmers",
        "singleton_kmers",
        "singleton_ratio",
        "distinct_ratio",
        "depth",
        "temperature",
    ]
    summary_view = filtered_df[display_cols].rename(columns={"ocean_label": "ocean"}).copy()
    summary_view["singleton_pct"] = summary_view["singleton_ratio"] * 100.0
    st.dataframe(summary_view, hide_index=True)

    c_left, c_right = st.columns(2)
    with c_left:
        counts_long = summary_view.melt(
            id_vars=["sample_id"],
            value_vars=["total_kmers", "distinct_kmers"],
            var_name="metric",
            value_name="value",
        )
        counts_long["metric"] = counts_long["metric"].map(
            {"total_kmers": "Total K-mers", "distinct_kmers": "Distinct K-mers"}
        )
        fig_counts = px.bar(
            counts_long,
            x="sample_id",
            y="value",
            color="metric",
            barmode="group",
            title="Total vs Distinct K-mers",
            labels={"sample_id": "Sample", "value": "Count", "metric": "Metric"},
        )
        st.plotly_chart(fig_counts)

    with c_right:
        fig_sing = px.bar(
            summary_view,
            x="sample_id",
            y="singleton_pct",
            color="ocean",
            title="Singleton K-mers (%)",
            labels={
                "sample_id": "Sample",
                "singleton_pct": "Singletons (% of distinct)",
                "ocean": "Ocean",
            },
        )
        st.plotly_chart(fig_sing)

    st.subheader("Most Frequent K-mers Across Selected Samples")
    ctrl_a, ctrl_b = st.columns([2, 1])
    with ctrl_a:
        top_n = st.slider("Top N k-mers", min_value=1, max_value=30, value=10)
    with ctrl_b:
        freq_mode = st.radio(
            "Display scale",
            ["Relative Frequency (%)", "Raw Count"],
            horizontal=True,
        )

    matrix_df = compare_top_kmers_matrix(filtered_df, top_n=top_n)
    if matrix_df.empty:
        st.info("No top k-mers available for the selected samples.")
    else:
        matrix_view = matrix_df.copy()
        matrix_view["relative_frequency_pct"] = matrix_view["relative_frequency"] * 100.0
        y_col = "relative_frequency_pct" if freq_mode == "Relative Frequency (%)" else "count"
        y_label = "Relative Frequency (%)" if freq_mode == "Relative Frequency (%)" else "Count"
        fig_top = px.bar(
            matrix_view,
            x="kmer",
            y=y_col,
            color="sample_id",
            barmode="group",
            hover_data=["ocean", "count", "relative_frequency_pct"],
            labels={"kmer": f"Canonical {k}-mer", y_col: y_label, "sample_id": "Sample"},
        )
        fig_top.update_layout(xaxis_tickangle=-35)
        st.plotly_chart(fig_top)
        st.dataframe(matrix_view, hide_index=True)

    st.subheader("K-mer Search")
    query_kmer = st.text_input(
        f"Search for a specific {k}-mer (case-insensitive, auto-canonicalized)",
        placeholder=f"Enter a {k}-mer sequence (A, C, G, T)",
    )
    if query_kmer.strip():
        res = search_kmer(
            storage_root,
            query_kmer,
            dataset_id=dataset_id,
            k=k,
            sample_ids=sample_ids,
        )
        if not res["valid"]:
            st.warning(res["error"])
        else:
            if res["input_kmer"] != res["canonical_kmer"]:
                st.caption(
                    f"Input `{res['input_kmer']}` canonicalized to `{res['canonical_kmer']}`."
                )
            if res["source"] == "top_kmers_fallback":
                st.info(
                    "Full per-sample count tables are not present; searching stored "
                    "top-N k-mers from `sample_summary.parquet` only."
                )
            if not res["found"]:
                st.info(
                    f"K-mer `{res['canonical_kmer']}` was not found in the selected samples."
                )
            else:
                res_df = res["results"].copy()
                res_df["relative_frequency_pct"] = res_df["relative_frequency"] * 100.0
                fig_search = px.bar(
                    res_df,
                    x="sample_id",
                    y="relative_frequency_pct",
                    color="ocean",
                    hover_data=["count", "total_kmers"],
                    title=f"Relative Frequency of {res['canonical_kmer']}",
                    labels={
                        "sample_id": "Sample",
                        "relative_frequency_pct": "Relative Frequency (%)",
                    },
                )
                st.plotly_chart(fig_search)
                st.dataframe(res_df, hide_index=True)


def _render_spectrum_tab(spectrum_df: pd.DataFrame, sample_ids: list[str]) -> None:
    st.subheader("K-mer Frequency Spectrum")
    sub = spectrum_df[spectrum_df["sample_id"].isin(sample_ids)]
    if sub.empty:
        st.info("No k-mer spectrum entries available for the selected samples.")
        return

    c1, c2 = st.columns(2)
    with c1:
        log_x = st.checkbox("Log X axis", value=True)
    with c2:
        log_y = st.checkbox("Log Y axis", value=True)

    fig_spec = px.line(
        sub,
        x="frequency",
        y="num_distinct_kmers",
        color="sample_id",
        markers=True,
        log_x=log_x,
        log_y=log_y,
        labels={
            "frequency": "K-mer Frequency (occurrences)",
            "num_distinct_kmers": "Number of Distinct K-mers",
            "sample_id": "Sample",
        },
    )
    st.plotly_chart(fig_spec)


def _render_quality_tab(quality_df: pd.DataFrame, sample_ids: list[str]) -> None:
    st.subheader("Sequencing Read Quality")
    sub = quality_df[quality_df["sample_id"].isin(sample_ids)].copy()
    if sub.empty:
        st.info("No quality reports found for the selected samples.")
        return

    valid_total = int(sub["valid_reads"].sum())
    invalid_total = int(sub["invalid_reads"].sum())
    ambiguous_total = int(sub["ambiguous_bases"].sum())
    if valid_total > 0:
        weighted_phred = float(
            (sub["mean_phred_score"] * sub["valid_reads"]).sum() / valid_total
        )
        phred_label = f"{weighted_phred:.2f}"
    else:
        phred_label = "n/a"

    q1, q2, q3, q4 = st.columns(4)
    q1.metric("Valid Reads", f"{valid_total:,}")
    q2.metric("Invalid Reads", f"{invalid_total:,}")
    q3.metric("Ambiguous Bases", f"{ambiguous_total:,}")
    q4.metric("Weighted Mean Phred", phred_label)

    st.dataframe(sub.drop(columns=["length_histogram_json"]), hide_index=True)

    hist_df = parse_read_length_histogram(sub)
    if hist_df.empty:
        st.info("No read length histogram data available.")
    else:
        st.subheader("Read Length Distribution")
        fig_len = px.line(
            hist_df,
            x="read_length",
            y="read_count",
            color="sample_id",
            labels={
                "read_length": "Read Length (bp)",
                "read_count": "Number of Reads",
                "sample_id": "Sample",
            },
        )
        st.plotly_chart(fig_len)


def _render_environmental_tab(filtered_df: pd.DataFrame) -> None:
    st.subheader("Sample Locations (Offline Map)")
    map_metric = st.selectbox(
        "Map color metric",
        ["ocean_label", "distinct_kmers", "singleton_ratio", "total_kmers"],
        format_func=lambda c: {
            "ocean_label": "Ocean Region",
            "distinct_kmers": "Distinct K-mers",
            "singleton_ratio": "Singleton Ratio",
            "total_kmers": "Total K-mers",
        }[c],
    )

    map_df = filtered_df.dropna(subset=["latitude", "longitude"]).copy()
    if map_df.empty:
        st.info("No latitude/longitude coordinates available for the selected samples.")
    else:
        # Clamp marker size so samples with 0 valid k-mers still render cleanly.
        if map_df["total_kmers"].max() > 0:
            map_df["marker_size"] = map_df["total_kmers"].clip(lower=1)
            size_col = "marker_size"
        else:
            size_col = None

        fig_map = px.scatter_geo(
            map_df,
            lat="latitude",
            lon="longitude",
            color=map_metric,
            size=size_col,
            hover_name="sample_id",
            hover_data=["ocean_label", "depth", "temperature", "total_kmers", "distinct_kmers"],
            projection="natural earth",
        )
        fig_map.update_geos(
            showcountries=True,
            showcoastlines=True,
            showland=True,
            landcolor="#EAEAEA",
            showocean=True,
            oceancolor="#D6EAF8",
        )
        fig_map.update_layout(margin={"r": 0, "t": 10, "l": 0, "b": 0})
        st.plotly_chart(fig_map)

    st.subheader("Summary by Ocean Region")
    ocean_df = summarize_by_ocean(filtered_df)
    st.dataframe(ocean_df, hide_index=True)

    st.subheader("Environmental Relationships")
    y_metric = st.selectbox(
        "Y-axis k-mer metric",
        ["distinct_kmers", "singleton_ratio", "total_kmers"],
        format_func=lambda c: {
            "distinct_kmers": "Distinct K-mers",
            "singleton_ratio": "Singleton Ratio",
            "total_kmers": "Total K-mers",
        }[c],
    )

    col_d, col_t = st.columns(2)
    with col_d:
        depth_df = filtered_df.dropna(subset=["depth"]).copy()
        missing_depth = len(filtered_df) - len(depth_df)
        if depth_df.empty:
            st.info("No depth measurements available for the selected samples.")
        else:
            fig_depth = px.scatter(
                depth_df,
                x="depth",
                y=y_metric,
                color="ocean_label",
                hover_name="sample_id",
                title="K-mer Metric vs Depth",
                labels={"depth": "Depth (m)", "ocean_label": "Ocean"},
            )
            st.plotly_chart(fig_depth)
        if missing_depth:
            st.caption(f"{missing_depth} sample(s) excluded due to missing depth.")

    with col_t:
        temp_df = filtered_df.dropna(subset=["temperature"]).copy()
        missing_temp = len(filtered_df) - len(temp_df)
        if temp_df.empty:
            st.info("No temperature measurements available for the selected samples.")
        else:
            fig_temp = px.scatter(
                temp_df,
                x="temperature",
                y=y_metric,
                color="ocean_label",
                hover_name="sample_id",
                title="K-mer Metric vs Temperature",
                labels={"temperature": "Temperature (°C)", "ocean_label": "Ocean"},
            )
            st.plotly_chart(fig_temp)
        if missing_temp:
            st.caption(f"{missing_temp} sample(s) excluded due to missing temperature.")


def main() -> None:
    st.set_page_config(page_title="Genomic Analytics", layout="wide")
    st.title("Genomic Analytics")

    storage_root = resolve_storage_root()
    comp_df = _cached_comparison(storage_root)
    if comp_df.empty:
        st.info(
            "No genomic statistics found in `results/genomic_statistics/sample_summary.parquet`. "
            "Run `uv run python -m analytics.genomic_statistics --dataset dev --k 21 --engine fastkmer` first."
        )
        return

    with st.sidebar:
        st.header("Filters")
        dataset_opts = sorted(comp_df["dataset_id"].dropna().astype(str).unique().tolist())
        sel_dataset = st.selectbox("Dataset", dataset_opts)

        ds_df = comp_df[comp_df["dataset_id"] == sel_dataset].copy()
        k_opts = sorted(int(v) for v in ds_df["k"].dropna().unique().tolist())
        sel_k = st.selectbox("k", k_opts)

        k_df = ds_df[ds_df["k"] == sel_k].copy()
        k_df["ocean_label"] = k_df["ocean"].apply(_clean_ocean)

        ocean_opts = sorted(k_df["ocean_label"].unique().tolist())
        sel_oceans = st.multiselect("Ocean", ocean_opts, default=ocean_opts)
        ocean_filtered = k_df[k_df["ocean_label"].isin(sel_oceans)]

        sample_opts = sorted(ocean_filtered["sample_id"].astype(str).unique().tolist())
        sel_samples = st.multiselect("Samples", sample_opts, default=sample_opts)
        filtered_df = ocean_filtered[ocean_filtered["sample_id"].isin(sel_samples)].copy()

        include_missing = st.checkbox(
            "Include samples with missing environmental metadata", value=True
        )
        depth_vals = filtered_df["depth"].dropna()
        if depth_vals.nunique() >= 2:
            d_min, d_max = float(depth_vals.min()), float(depth_vals.max())
            d_range = st.slider("Depth (m)", d_min, d_max, (d_min, d_max))
            in_depth = filtered_df["depth"].between(d_range[0], d_range[1])
            filtered_df = filtered_df[
                in_depth | (filtered_df["depth"].isna() & include_missing)
            ]

        temp_vals = filtered_df["temperature"].dropna()
        if temp_vals.nunique() >= 2:
            t_min, t_max = float(temp_vals.min()), float(temp_vals.max())
            t_range = st.slider("Temperature (°C)", t_min, t_max, (t_min, t_max))
            in_temp = filtered_df["temperature"].between(t_range[0], t_range[1])
            filtered_df = filtered_df[
                in_temp | (filtered_df["temperature"].isna() & include_missing)
            ]

    if filtered_df.empty:
        st.warning("No samples match the selected filters.")
        return

    active_sample_ids = sorted(filtered_df["sample_id"].astype(str).unique().tolist())
    spectrum_df = _cached_spectrum(storage_root, sel_dataset, sel_k)
    quality_df = _cached_quality(storage_root)

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Samples", len(filtered_df))
    k2.metric("Total K-mers", f"{int(filtered_df['total_kmers'].sum()):,}")
    k3.metric("Mean Distinct K-mers", f"{filtered_df['distinct_kmers'].mean():,.0f}")
    k4.metric("Mean Singleton %", f"{filtered_df['singleton_ratio'].mean() * 100:.2f}%")

    tab1, tab2, tab3, tab4 = st.tabs(
        ["Overview & Top K-mers", "K-mer Spectrum", "Read Quality", "Environmental & Map"]
    )
    with tab1:
        _render_overview_tab(filtered_df, storage_root, sel_dataset, sel_k, active_sample_ids)
    with tab2:
        _render_spectrum_tab(spectrum_df, active_sample_ids)
    with tab3:
        _render_quality_tab(quality_df, active_sample_ids)
    with tab4:
        _render_environmental_tab(filtered_df)


if __name__ == "__main__":
    main()
