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

PLOT_CONFIG = {"displaylogo": False}


def _safe_page_config() -> None:
    try:
        st.set_page_config(page_title="Genomic Analytics", layout="wide")
    except st.errors.StreamlitAPIException:
        pass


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


def _render_overview_tab(filtered_df: pd.DataFrame) -> None:
    summary_view = filtered_df[
        [
            "sample_id",
            "ocean_label",
            "total_kmers",
            "distinct_kmers",
            "singleton_ratio",
            "depth",
            "temperature",
        ]
    ].rename(columns={"ocean_label": "ocean"}).copy()
    summary_view["singleton_pct"] = summary_view["singleton_ratio"] * 100.0

    c_left, c_right = st.columns(2)
    with c_left:
        st.subheader("Total vs Distinct K-mers")
        counts_long = summary_view.melt(
            id_vars=["sample_id"],
            value_vars=["total_kmers", "distinct_kmers"],
            var_name="Metric",
            value_name="value",
        )
        counts_long["Metric"] = counts_long["Metric"].map(
            {"total_kmers": "Total", "distinct_kmers": "Distinct"}
        )
        fig_counts = px.bar(
            counts_long,
            x="sample_id",
            y="value",
            color="Metric",
            color_discrete_map={"Total": "#2563EB", "Distinct": "#0F766E"},
            barmode="group",
            labels={"sample_id": "", "value": "K-mers"},
            height=340,
        )
        fig_counts.update_layout(
            legend={"title": None, "orientation": "h", "y": 1.13},
            margin={"t": 35, "b": 35, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_counts, config=PLOT_CONFIG)

    with c_right:
        st.subheader("Singletons (%)")
        summary_view["sing_text"] = [f"{v:.1f}%" for v in summary_view["singleton_pct"]]
        fig_sing = px.bar(
            summary_view,
            x="sample_id",
            y="singleton_pct",
            color="ocean",
            text="sing_text",
            labels={"sample_id": "", "singleton_pct": "% of distinct k-mers", "ocean": "Ocean"},
            height=340,
        )
        fig_sing.update_traces(textposition="outside", cliponaxis=False)
        fig_sing.update_layout(
            legend={"title": None, "orientation": "h", "y": 1.13},
            margin={"t": 35, "b": 35, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_sing, config=PLOT_CONFIG)

    st.subheader("Per-Sample Summary")
    st.dataframe(
        summary_view[
            [
                "sample_id",
                "ocean",
                "total_kmers",
                "distinct_kmers",
                "singleton_pct",
                "depth",
                "temperature",
            ]
        ],
        hide_index=True,
        column_config={
            "sample_id": st.column_config.TextColumn("Sample"),
            "ocean": st.column_config.TextColumn("Ocean"),
            "total_kmers": st.column_config.NumberColumn("Total K-mers", format="%d"),
            "distinct_kmers": st.column_config.NumberColumn("Distinct K-mers", format="%d"),
            "singleton_pct": st.column_config.NumberColumn("Singletons (%)", format="%.1f"),
            "depth": st.column_config.NumberColumn("Depth (m)", format="%.1f"),
            "temperature": st.column_config.NumberColumn("Temp (°C)", format="%.1f"),
        },
    )


def _render_top_kmers_tab(
    filtered_df: pd.DataFrame,
    storage_root: str,
    dataset_id: str,
    k: int,
    sample_ids: list[str],
) -> None:
    st.subheader("Most Frequent K-mers")
    ctrl_a, ctrl_b = st.columns([2, 1])
    with ctrl_a:
        top_n = st.slider("Top N k-mers", min_value=1, max_value=20, value=8)
    with ctrl_b:
        freq_mode = st.radio(
            "Scale",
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
        x_label = "Relative Frequency (%)" if freq_mode == "Relative Frequency (%)" else "Count"
        fig_top = px.bar(
            matrix_view,
            x=y_col,
            y="kmer",
            color="sample_id",
            orientation="h",
            barmode="group",
            hover_data=["ocean", "count", "relative_frequency_pct"],
            labels={"kmer": "", y_col: x_label, "sample_id": "Sample"},
            height=max(320, top_n * 44),
        )
        fig_top.update_layout(
            yaxis={"autorange": "reversed"},
            legend={"title": None, "orientation": "h", "y": 1.08},
            margin={"t": 35, "b": 30, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_top, config=PLOT_CONFIG)

        with st.expander("View top k-mers table"):
            st.dataframe(
                matrix_view[["kmer", "sample_id", "ocean", "count", "relative_frequency_pct"]],
                hide_index=True,
                column_config={
                    "kmer": st.column_config.TextColumn(f"Canonical {k}-mer"),
                    "sample_id": st.column_config.TextColumn("Sample"),
                    "ocean": st.column_config.TextColumn("Ocean"),
                    "count": st.column_config.NumberColumn("Count", format="%d"),
                    "relative_frequency_pct": st.column_config.NumberColumn(
                        "Rel. Freq (%)", format="%.4f"
                    ),
                },
            )

    st.divider()
    st.subheader("K-mer Search")
    search_col, _ = st.columns([2, 1])
    with search_col:
        query_kmer = st.text_input(
            f"Enter a {k}-mer (case-insensitive, auto-canonicalized)",
            placeholder=f"e.g. paste a {k}-mer from the chart above",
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
                    f"Canonicalized `{res['input_kmer']}` → `{res['canonical_kmer']}`."
                )
            if res["source"] == "top_kmers_fallback":
                st.info(
                    "Full per-sample count tables are absent; searching stored top-N k-mers "
                    "from `sample_summary.parquet` only."
                )
            if not res["found"]:
                st.info(
                    f"K-mer `{res['canonical_kmer']}` not found in the selected samples."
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
                    labels={
                        "sample_id": "",
                        "relative_frequency_pct": "Relative Frequency (%)",
                        "ocean": "Ocean",
                    },
                    height=280,
                )
                fig_search.update_layout(margin={"t": 20, "b": 30, "l": 10, "r": 10})
                st.plotly_chart(fig_search, config=PLOT_CONFIG)
                st.dataframe(
                    res_df[["sample_id", "ocean", "count", "total_kmers", "relative_frequency_pct"]],
                    hide_index=True,
                    column_config={
                        "sample_id": st.column_config.TextColumn("Sample"),
                        "ocean": st.column_config.TextColumn("Ocean"),
                        "count": st.column_config.NumberColumn("Count", format="%d"),
                        "total_kmers": st.column_config.NumberColumn("Total K-mers", format="%d"),
                        "relative_frequency_pct": st.column_config.NumberColumn(
                            "Rel. Freq (%)", format="%.4f"
                        ),
                    },
                )


def _render_spectrum_and_quality_tab(
    spectrum_df: pd.DataFrame, quality_df: pd.DataFrame, sample_ids: list[str]
) -> None:
    st.subheader("K-mer Frequency Spectrum")
    spec_sub = spectrum_df[spectrum_df["sample_id"].isin(sample_ids)]
    if spec_sub.empty:
        st.info("No k-mer spectrum entries available for the selected samples.")
    else:
        c1, c2, _ = st.columns([0.8, 0.8, 3.4])
        with c1:
            log_x = st.checkbox("Log X", value=True)
        with c2:
            log_y = st.checkbox("Log Y", value=True)
        fig_spec = px.line(
            spec_sub,
            x="frequency",
            y="num_distinct_kmers",
            color="sample_id",
            markers=True,
            log_x=log_x,
            log_y=log_y,
            labels={
                "frequency": "Occurrences",
                "num_distinct_kmers": "Distinct K-mers",
                "sample_id": "Sample",
            },
            height=340,
        )
        fig_spec.update_layout(
            legend={"title": None, "orientation": "h", "y": 1.13},
            margin={"t": 35, "b": 30, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_spec, config=PLOT_CONFIG)

    st.divider()
    st.subheader("Read Quality")
    qc_sub = quality_df[quality_df["sample_id"].isin(sample_ids)].copy()
    if qc_sub.empty:
        st.info("No quality reports found for the selected samples.")
        return

    valid_total = int(qc_sub["valid_reads"].sum())
    invalid_total = int(qc_sub["invalid_reads"].sum())
    ambiguous_total = int(qc_sub["ambiguous_bases"].sum())
    if valid_total > 0:
        weighted_phred = float(
            (qc_sub["mean_phred_score"] * qc_sub["valid_reads"]).sum() / valid_total
        )
        phred_label = f"{weighted_phred:.1f}"
    else:
        phred_label = "n/a"

    q1, q2, q3, q4 = st.columns(4)
    q1.metric("Valid Reads", f"{valid_total:,}", border=True)
    q2.metric("Invalid Reads", f"{invalid_total:,}", border=True)
    q3.metric("Ambiguous Bases", f"{ambiguous_total:,}", border=True)
    q4.metric("Mean Phred", phred_label, border=True)

    hist_df = parse_read_length_histogram(qc_sub)
    if not hist_df.empty:
        fig_len = px.line(
            hist_df,
            x="read_length",
            y="read_count",
            color="sample_id",
            labels={"read_length": "Read Length (bp)", "read_count": "Reads", "sample_id": "Sample"},
            height=300,
        )
        fig_len.update_layout(
            legend={"title": None, "orientation": "h", "y": 1.13},
            margin={"t": 35, "b": 30, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_len, config=PLOT_CONFIG)

    with st.expander("Per-run QC metrics"):
        st.dataframe(
            qc_sub[
                [
                    "run_id",
                    "sample_id",
                    "valid_reads",
                    "invalid_reads",
                    "ambiguous_bases",
                    "mean_read_length",
                    "mean_phred_score",
                ]
            ],
            hide_index=True,
            column_config={
                "run_id": st.column_config.TextColumn("Run"),
                "sample_id": st.column_config.TextColumn("Sample"),
                "valid_reads": st.column_config.NumberColumn("Valid Reads", format="%d"),
                "invalid_reads": st.column_config.NumberColumn("Invalid Reads", format="%d"),
                "ambiguous_bases": st.column_config.NumberColumn("Ambiguous Bases", format="%d"),
                "mean_read_length": st.column_config.NumberColumn("Mean Length (bp)", format="%.1f"),
                "mean_phred_score": st.column_config.NumberColumn("Mean Phred", format="%.1f"),
            },
        )


def _render_environmental_tab(filtered_df: pd.DataFrame) -> None:
    map_head, map_ctrl = st.columns([2, 1])
    with map_head:
        st.subheader("Sample Locations (Offline Map)")
    with map_ctrl:
        map_metric = st.selectbox(
            "Color by",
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
        st.info("No coordinates available for the selected samples.")
    else:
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
            height=380,
        )
        fig_map.update_geos(
            showcountries=True,
            showcoastlines=True,
            showland=True,
            landcolor="#F1F5F9",
            showocean=True,
            oceancolor="#E0F2FE",
        )
        fig_map.update_layout(margin={"r": 0, "t": 10, "l": 0, "b": 0})
        st.plotly_chart(fig_map, config=PLOT_CONFIG)

    st.subheader("Ocean Summary")
    ocean_df = summarize_by_ocean(filtered_df).copy()
    ocean_df["mean_singleton_pct"] = ocean_df["mean_singleton_ratio"] * 100.0
    st.dataframe(
        ocean_df[
            [
                "ocean",
                "num_samples",
                "total_kmers_sum",
                "mean_distinct_kmers",
                "mean_singleton_pct",
                "mean_depth",
                "mean_temperature",
            ]
        ],
        hide_index=True,
        column_config={
            "ocean": st.column_config.TextColumn("Ocean"),
            "num_samples": st.column_config.NumberColumn("Samples", format="%d"),
            "total_kmers_sum": st.column_config.NumberColumn("Total K-mers", format="%d"),
            "mean_distinct_kmers": st.column_config.NumberColumn("Mean Distinct", format="%.0f"),
            "mean_singleton_pct": st.column_config.NumberColumn("Mean Singletons (%)", format="%.1f"),
            "mean_depth": st.column_config.NumberColumn("Mean Depth (m)", format="%.1f"),
            "mean_temperature": st.column_config.NumberColumn("Mean Temp (°C)", format="%.1f"),
        },
    )

    env_head, env_ctrl = st.columns([2, 1])
    with env_head:
        st.subheader("Depth & Temperature")
    with env_ctrl:
        y_metric = st.selectbox(
            "Y metric",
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
            st.info("No depth values available.")
        else:
            fig_depth = px.scatter(
                depth_df,
                x="depth",
                y=y_metric,
                color="ocean_label",
                hover_name="sample_id",
                labels={"depth": "Depth (m)", "ocean_label": "Ocean"},
                height=300,
            )
            fig_depth.update_layout(
                legend={"title": None, "orientation": "h", "y": 1.15},
                margin={"t": 30, "b": 30, "l": 10, "r": 10},
            )
            st.plotly_chart(fig_depth, config=PLOT_CONFIG)
        if missing_depth:
            st.caption(f"{missing_depth} sample(s) excluded (missing depth).")

    with col_t:
        temp_df = filtered_df.dropna(subset=["temperature"]).copy()
        missing_temp = len(filtered_df) - len(temp_df)
        if temp_df.empty:
            st.info("No temperature values available.")
        else:
            fig_temp = px.scatter(
                temp_df,
                x="temperature",
                y=y_metric,
                color="ocean_label",
                hover_name="sample_id",
                labels={"temperature": "Temperature (°C)", "ocean_label": "Ocean"},
                height=300,
            )
            fig_temp.update_layout(
                legend={"title": None, "orientation": "h", "y": 1.15},
                margin={"t": 30, "b": 30, "l": 10, "r": 10},
            )
            st.plotly_chart(fig_temp, config=PLOT_CONFIG)
        if missing_temp:
            st.caption(f"{missing_temp} sample(s) excluded (missing temperature).")


def main() -> None:
    _safe_page_config()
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

        depth_vals = filtered_df["depth"].dropna()
        temp_vals = filtered_df["temperature"].dropna()
        if depth_vals.nunique() >= 2 or temp_vals.nunique() >= 2:
            with st.expander("Environmental filters"):
                include_missing = st.checkbox("Include missing metadata", value=True)
                if depth_vals.nunique() >= 2:
                    d_min, d_max = float(depth_vals.min()), float(depth_vals.max())
                    d_range = st.slider("Depth (m)", d_min, d_max, (d_min, d_max))
                    in_depth = filtered_df["depth"].between(d_range[0], d_range[1])
                    filtered_df = filtered_df[
                        in_depth | (filtered_df["depth"].isna() & include_missing)
                    ]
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

    st.caption(f"Dataset: `{sel_dataset}` · k = `{sel_k}`")

    active_sample_ids = sorted(filtered_df["sample_id"].astype(str).unique().tolist())
    spectrum_df = _cached_spectrum(storage_root, sel_dataset, sel_k)
    quality_df = _cached_quality(storage_root)

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Samples", len(filtered_df), border=True)
    k2.metric("Total K-mers", f"{int(filtered_df['total_kmers'].sum()):,}", border=True)
    k3.metric("Mean Distinct K-mers", f"{filtered_df['distinct_kmers'].mean():,.0f}", border=True)
    k4.metric("Mean Singletons", f"{filtered_df['singleton_ratio'].mean() * 100:.1f}%", border=True)

    tab1, tab2, tab3, tab4 = st.tabs(
        ["Overview", "Top K-mers & Search", "Spectrum & Quality", "Map & Environment"]
    )
    with tab1:
        _render_overview_tab(filtered_df)
    with tab2:
        _render_top_kmers_tab(filtered_df, storage_root, sel_dataset, sel_k, active_sample_ids)
    with tab3:
        _render_spectrum_and_quality_tab(spectrum_df, quality_df, active_sample_ids)
    with tab4:
        _render_environmental_tab(filtered_df)


if __name__ == "__main__":
    main()
