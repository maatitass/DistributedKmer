"""Genomic Analytics page (SPEC.md §19.2, scatter_geo map)."""

import math
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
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
    storage_mtime_token,
    summarize_by_ocean,
)

PLOT_CONFIG = {"displaylogo": False}
METRIC_LABELS = {
    "ocean_label": "Ocean",
    "distinct_kmers": "Distinct K-mers",
    "singleton_ratio": "Singleton Ratio",
    "total_kmers": "Total K-mers",
    "depth": "Depth (m)",
    "temperature": "Temperature (°C)",
}
OCEAN_COLOR_MAP = {"Unknown": "#64748B"}
SERIES_PALETTE = px.colors.qualitative.D3


def _safe_page_config() -> None:
    try:
        st.set_page_config(page_title="Genomic Analytics", layout="wide")
    except st.errors.StreamlitAPIException:
        pass


@st.cache_data
def _cached_comparison(storage_root: str, _mtime_token: tuple[int, ...]) -> pd.DataFrame:
    return load_sample_comparison(storage_root)


@st.cache_data
def _cached_spectrum(
    storage_root: str, dataset_id: str, k: int, _mtime_token: tuple[int, ...]
) -> pd.DataFrame:
    return load_kmer_spectrum(storage_root, dataset_id=dataset_id, k=k)


@st.cache_data
def _cached_quality(
    storage_root: str, dataset_id: str, _mtime_token: tuple[int, ...]
) -> pd.DataFrame:
    return load_quality_reports(storage_root, dataset_id=dataset_id)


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
        pos_totals = summary_view.loc[summary_view["total_kmers"] > 0, "total_kmers"]
        skewed_scale = len(pos_totals) >= 2 and (pos_totals.max() / pos_totals.min()) > 20
        cnt_head, cnt_ctrl = st.columns([2.2, 0.8], vertical_alignment="center")
        with cnt_head:
            st.subheader("Total vs Distinct K-mers")
        with cnt_ctrl:
            counts_log_y = st.checkbox("Log Y", value=bool(skewed_scale), key="counts_log_y")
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
            log_y=counts_log_y,
            labels={"sample_id": "", "value": "K-mers"},
            height=340,
        )
        fig_counts.update_layout(
            legend={"title": None, "orientation": "h", "y": 1.13},
            xaxis={"tickangle": -25 if len(summary_view) > 6 else 0, "automargin": True},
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
            color_discrete_map=OCEAN_COLOR_MAP,
            text="sing_text",
            labels={"sample_id": "", "singleton_pct": "% of distinct k-mers", "ocean": "Ocean"},
            height=340,
        )
        fig_sing.update_traces(textposition="outside", cliponaxis=False)
        fig_sing.update_layout(
            legend={"title": None, "orientation": "h", "y": 1.13},
            xaxis={"tickangle": -25 if len(summary_view) > 6 else 0, "automargin": True},
            yaxis={"range": [0, 108]},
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
            "total_kmers": st.column_config.NumberColumn("Total K-mers", format="localized"),
            "distinct_kmers": st.column_config.NumberColumn("Distinct K-mers", format="localized"),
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

    rank_by = "count" if freq_mode == "Raw Count" else "relative_frequency"
    matrix_df = compare_top_kmers_matrix(filtered_df, top_n=top_n, rank_by=rank_by)
    if matrix_df.empty:
        st.info("No top k-mers available for the selected samples.")
    else:
        matrix_view = matrix_df.copy()
        matrix_view["relative_frequency_pct"] = matrix_view["relative_frequency"] * 100.0
        ranked_kmers = list(dict.fromkeys(matrix_view["kmer"].astype(str)))
        plot_matrix = matrix_view[matrix_view["count"] > 0].copy()
        y_col = "relative_frequency_pct" if freq_mode == "Relative Frequency (%)" else "count"
        x_label = "Relative Frequency (%)" if freq_mode == "Relative Frequency (%)" else "Count"
        fig_top = px.bar(
            plot_matrix,
            x=y_col,
            y="kmer",
            color="sample_id",
            color_discrete_sequence=SERIES_PALETTE,
            orientation="h",
            barmode="stack",
            category_orders={"kmer": ranked_kmers},
            hover_data=["ocean", "count", "relative_frequency_pct"],
            labels={"kmer": "", y_col: x_label, "sample_id": "Sample"},
            height=max(320, top_n * 44),
        )
        fig_top.update_layout(
            yaxis={"tickfont": {"family": "monospace"}},
            legend={"title": None, "orientation": "h", "y": 1.12},
            margin={"t": 38, "b": 30, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_top, config=PLOT_CONFIG)

        with st.expander("View top k-mers table"):
            st.dataframe(
                plot_matrix[["kmer", "sample_id", "ocean", "count", "relative_frequency_pct"]],
                hide_index=True,
                column_config={
                    "kmer": st.column_config.TextColumn(f"Canonical {k}-mer"),
                    "sample_id": st.column_config.TextColumn("Sample"),
                    "ocean": st.column_config.TextColumn("Ocean"),
                    "count": st.column_config.NumberColumn("Count", format="localized"),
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
        with st.spinner("Searching k-mer..."):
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
            else:
                st.caption(f"Canonical {k}-mer: `{res['canonical_kmer']}`.")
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
                res_df["freq_text"] = [f"{v:.4f}%" if v > 0 else "0%" for v in res_df["relative_frequency_pct"]]
                max_freq = float(res_df["relative_frequency_pct"].max() or 0.0)
                fig_search = px.bar(
                    res_df,
                    x="sample_id",
                    y="relative_frequency_pct",
                    color="ocean",
                    color_discrete_map=OCEAN_COLOR_MAP,
                    text="freq_text",
                    hover_data=["count", "total_kmers"],
                    labels={
                        "sample_id": "",
                        "relative_frequency_pct": "Relative Frequency (%)",
                        "ocean": "Ocean",
                    },
                    height=290,
                )
                fig_search.update_traces(textposition="outside", cliponaxis=False)
                fig_search.update_layout(
                    legend={"title": None, "orientation": "h", "y": 1.15},
                    yaxis={"rangemode": "tozero", "range": [0, max_freq * 1.2]} if max_freq > 0 else {},
                    margin={"t": 35, "b": 30, "l": 10, "r": 10},
                )
                st.plotly_chart(fig_search, config=PLOT_CONFIG)
                st.dataframe(
                    res_df[["sample_id", "ocean", "count", "total_kmers", "relative_frequency_pct"]],
                    hide_index=True,
                    column_config={
                        "sample_id": st.column_config.TextColumn("Sample"),
                        "ocean": st.column_config.TextColumn("Ocean"),
                        "count": st.column_config.NumberColumn("Count", format="localized"),
                        "total_kmers": st.column_config.NumberColumn("Total K-mers", format="localized"),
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
        c1, c2, _ = st.columns([0.15, 0.15, 0.70])
        with c1:
            log_x = st.checkbox("Log X", value=True)
        with c2:
            log_y = st.checkbox("Log Y", value=True)
        fig_spec = go.Figure()
        for idx, (sid, grp) in enumerate(spec_sub.groupby("sample_id")):
            grp_sorted = grp.sort_values("frequency")
            color = SERIES_PALETTE[idx % len(SERIES_PALETTE)]
            mode = "lines+markers" if len(grp_sorted) <= 15 else "lines"
            fig_spec.add_trace(
                go.Scatter(
                    x=grp_sorted["frequency"],
                    y=grp_sorted["num_distinct_kmers"],
                    mode=mode,
                    name=str(sid),
                    line={"color": color, "width": 2},
                    marker={"color": color, "size": 7},
                )
            )
        xaxis_cfg: dict = {"title": "Occurrences"}
        if log_x:
            max_freq = float(spec_sub["frequency"].max() or 1.0)
            xaxis_cfg.update(
                {"type": "log", "range": [0, max(0.4, math.log10(max_freq) + 0.1)], "dtick": 1}
            )
        yaxis_cfg: dict = {"title": "Distinct K-mers"}
        if log_y:
            yaxis_cfg["type"] = "log"
        fig_spec.update_layout(
            xaxis=xaxis_cfg,
            yaxis=yaxis_cfg,
            legend={"title": None, "orientation": "h", "y": 1.13},
            height=340,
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
    bases_total = int(qc_sub["total_bases"].sum()) if "total_bases" in qc_sub.columns else 0
    if bases_total > 0:
        weighted_phred = float(
            (qc_sub["mean_phred_score"] * qc_sub["total_bases"]).sum() / bases_total
        )
        phred_label = f"{weighted_phred:.1f}"
    elif valid_total > 0:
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
        st.caption("Read Length Distribution (% of reads per sample)")
        hist_plot = hist_df.copy()
        if hist_plot["read_length"].nunique() > 40:
            hist_plot["read_length"] = (hist_plot["read_length"] // 5) * 5
            hist_plot = hist_plot.groupby(["sample_id", "read_length"], as_index=False)["read_count"].sum()
        totals = hist_plot.groupby("sample_id")["read_count"].transform("sum")
        hist_plot["read_pct"] = (hist_plot["read_count"] / totals * 100.0).where(totals > 0, 0.0)
        fig_len = px.line(
            hist_plot,
            x="read_length",
            y="read_pct",
            color="sample_id",
            color_discrete_sequence=SERIES_PALETTE,
            labels={"read_length": "Read Length (bp)", "read_pct": "Reads (%)", "sample_id": "Sample"},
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
                "valid_reads": st.column_config.NumberColumn("Valid Reads", format="localized"),
                "invalid_reads": st.column_config.NumberColumn("Invalid Reads", format="localized"),
                "ambiguous_bases": st.column_config.NumberColumn("Ambiguous Bases", format="localized"),
                "mean_read_length": st.column_config.NumberColumn("Mean Length (bp)", format="%.1f"),
                "mean_phred_score": st.column_config.NumberColumn("Mean Phred", format="%.1f"),
            },
        )


def _render_environmental_tab(filtered_df: pd.DataFrame) -> None:
    map_head, map_ctrl = st.columns([2, 1], vertical_alignment="center")
    with map_head:
        st.subheader("Sample Locations")
    with map_ctrl:
        map_metric = st.selectbox(
            "Color by",
            ["ocean_label", "distinct_kmers", "singleton_ratio", "total_kmers"],
            format_func=lambda c: METRIC_LABELS[c],
        )

    map_df = filtered_df.dropna(subset=["latitude", "longitude"]).copy()
    if map_df.empty:
        st.info("No coordinates available for the selected samples.")
    else:
        if map_df["total_kmers"].max() > 0:
            map_df["marker_size"] = np.log10(map_df["total_kmers"].clip(lower=1) + 1.0) + 1.0
            size_col = "marker_size"
        else:
            size_col = None

        fig_map = px.scatter_geo(
            map_df,
            lat="latitude",
            lon="longitude",
            color=map_metric,
            size=size_col,
            size_max=18,
            color_discrete_map=OCEAN_COLOR_MAP if map_metric == "ocean_label" else None,
            color_continuous_scale="Viridis" if map_metric != "ocean_label" else None,
            hover_name="sample_id",
            hover_data={
                "marker_size": False,
                "ocean_label": True,
                "depth": True,
                "temperature": True,
                "total_kmers": True,
                "distinct_kmers": True,
            },
            labels=METRIC_LABELS,
            projection="natural earth",
            height=380,
        )
        fig_map.update_traces(
            marker={"line": {"width": 1.2, "color": "#0F172A"}, "opacity": 0.85}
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
            "total_kmers_sum": st.column_config.NumberColumn("Total K-mers", format="localized"),
            "mean_distinct_kmers": st.column_config.NumberColumn("Mean Distinct", format="localized"),
            "mean_singleton_pct": st.column_config.NumberColumn("Mean Singletons (%)", format="%.1f"),
            "mean_depth": st.column_config.NumberColumn("Mean Depth (m)", format="%.1f"),
            "mean_temperature": st.column_config.NumberColumn("Mean Temp (°C)", format="%.1f"),
        },
    )

    env_head, env_ctrl = st.columns([2, 1], vertical_alignment="center")
    with env_head:
        st.subheader("Depth & Temperature")
    with env_ctrl:
        y_metric = st.selectbox(
            "Y metric",
            ["distinct_kmers", "singleton_ratio", "total_kmers"],
            format_func=lambda c: METRIC_LABELS[c],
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
                color_discrete_map=OCEAN_COLOR_MAP,
                hover_name="sample_id",
                labels=METRIC_LABELS,
                height=310,
            )
            fig_depth.update_traces(
                marker={"size": 10, "line": {"width": 1, "color": "#0F172A"}, "opacity": 0.85}
            )
            fig_depth.update_layout(
                legend={"title": None, "orientation": "h", "y": -0.28, "x": 0.5, "xanchor": "center"},
                margin={"t": 15, "b": 65, "l": 10, "r": 10},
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
                color_discrete_map=OCEAN_COLOR_MAP,
                hover_name="sample_id",
                labels=METRIC_LABELS,
                height=310,
            )
            fig_temp.update_traces(
                marker={"size": 10, "line": {"width": 1, "color": "#0F172A"}, "opacity": 0.85}
            )
            fig_temp.update_layout(
                legend={"title": None, "orientation": "h", "y": -0.28, "x": 0.5, "xanchor": "center"},
                margin={"t": 15, "b": 65, "l": 10, "r": 10},
            )
            st.plotly_chart(fig_temp, config=PLOT_CONFIG)
        if missing_temp:
            st.caption(f"{missing_temp} sample(s) excluded (missing temperature).")


def main() -> None:
    _safe_page_config()
    st.title("Genomic Analytics")

    storage_root = resolve_storage_root()
    mtime_token = storage_mtime_token(storage_root)
    comp_df = _cached_comparison(storage_root, mtime_token)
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
    spectrum_df = _cached_spectrum(storage_root, sel_dataset, sel_k, mtime_token)
    quality_df = _cached_quality(storage_root, sel_dataset, mtime_token)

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
