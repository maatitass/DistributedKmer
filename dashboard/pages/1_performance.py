"""Performance Analytics page (SPEC.md §16 & §19.1)."""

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
    aggregate_experiment_metrics,
    compute_dataset_scaling,
    compute_load_balance_metrics,
    compute_strong_scaling,
    compute_weak_scaling,
    display_engine_name,
    filter_experiments,
    format_engine_label,
    get_failed_experiments,
    load_experiments,
    load_stages,
    resolve_storage_root,
    shorten_stage_name,
    storage_mtime_token,
)

ENGINE_COLORS = {
    "DuckDB": "#0F766E",
    "FastKmer (LPT)": "#2563EB",
    "FastKmer (Hash)": "#60A5FA",
    "FastKmer (LPT, No Numba)": "#1E40AF",
    "FastKmer (Hash, No Numba)": "#93C5FD",
    "Spark SQL": "#D97706",
    "Spark RDD": "#DC2626",
}

TIMING_COMPONENT_COLORS = {
    "Count (incl. sampling)": "#334155",
    "Sampling (subset)": "#0284C7",
    "JIT Warmup (excluded)": "#F59E0B",
}

PLOT_CONFIG = {"displaylogo": False}


def _safe_page_config() -> None:
    try:
        st.set_page_config(page_title="Performance Analytics", layout="wide")
    except st.errors.StreamlitAPIException:
        pass


@st.cache_data
def _cached_experiments(storage_root: str, _mtime_token: tuple[int, ...]) -> pd.DataFrame:
    return load_experiments(storage_root)


@st.cache_data
def _cached_stages(storage_root: str, _mtime_token: tuple[int, ...]) -> pd.DataFrame:
    return load_stages(storage_root)


def _short_bar_labels(df: pd.DataFrame) -> pd.Series:
    """Build concise chart labels, adding only parameters that actually vary."""
    base = df["engine_label"].map(display_engine_name)
    varying_workers = df.groupby("engine_label", dropna=False)["workers"].nunique().to_dict()
    varying_cores = (
        df.groupby(["engine_label", "workers"], dropna=False)["cores"].nunique().to_dict()
    )
    varying_m = (
        df.groupby("engine_label", dropna=False)["m"].nunique(dropna=True).to_dict()
    )
    varying_parts = (
        df.groupby(["engine_label", "workers", "m"], dropna=False)["partitions"]
        .nunique()
        .to_dict()
    )

    labels: list[str] = []
    for row, name in zip(df.to_dict(orient="records"), base.tolist()):
        eng_label = row["engine_label"]
        parts = [name]
        if varying_workers.get(eng_label, 1) > 1:
            parts.append(f"{int(row['workers'])}w")
        if varying_cores.get((eng_label, row["workers"]), 1) > 1:
            parts.append(f"{int(row['cores'])}c")
        m_val = row.get("m")
        if varying_m.get(eng_label, 0) > 1 and m_val is not None and not pd.isna(m_val):
            parts.append(f"m={int(m_val)}")
        if varying_parts.get((eng_label, row["workers"], m_val), 1) > 1:
            parts.append(f"p={int(row['partitions'])}")
        labels.append(" · ".join(parts))

    # Disambiguate any remaining collisions (e.g. different cluster configs) so bars never stack.
    counts = pd.Series(labels).value_counts()
    if (counts > 1).any():
        deduped: list[str] = []
        for label, row in zip(labels, df.to_dict(orient="records")):
            if counts[label] > 1:
                cfg = str(row.get("cluster_config") or "").strip()
                if cfg:
                    label = f"{label} ({cfg})"
            deduped.append(label)
        labels = deduped
    return pd.Series(labels, index=df.index)


def _adaptive_tick_angle(labels: pd.Series) -> int:
    n = len(labels)
    max_len = int(labels.astype(str).str.len().max()) if n > 0 else 0
    if n > 8:
        return -35
    if n >= 4 or max_len > 12:
        return -20
    return 0


def _format_ms_text(series: pd.Series) -> list[str]:
    out: list[str] = []
    for v in series:
        val = float(v)
        if val >= 1000.0:
            out.append(f"{val / 1000.0:.1f}k")
        else:
            out.append(f"{int(np.floor(val + 0.5))}")
    return out


def _format_throughput_text(series: pd.Series, metric_mode: str) -> list[str]:
    if metric_mode == "MB/s":
        return [f"{v:.2f}" for v in series]
    out: list[str] = []
    for v in series:
        if v >= 1e6:
            out.append(f"{v / 1e6:.2f}M")
        elif v >= 1e3:
            out.append(f"{v / 1e3:.1f}k")
        else:
            out.append(f"{v:.0f}")
    return out


def _render_overview_tab(agg_df: pd.DataFrame) -> None:
    if agg_df.empty:
        st.info("No completed (OK) experiments match the current selection.")
        return

    plot_df = agg_df.copy()
    plot_df["display_engine"] = plot_df["engine_label"].map(display_engine_name)
    plot_df["bar_label"] = _short_bar_labels(plot_df)
    plot_df = plot_df.sort_values("median_time_sec").reset_index(drop=True)
    plot_df["time_text"] = [f"{t:.2f}s" for t in plot_df["median_time_sec"]]
    plot_df["throughput_mb_s"] = plot_df["median_throughput_bytes_sec"] / 1e6
    plot_df["shuffle_write_mb"] = plot_df["median_shuffle_write_bytes"] / 1e6

    has_dispersion = bool((plot_df["max_time_sec"] > plot_df["min_time_sec"]).any())
    err_plus = (plot_df["max_time_sec"] - plot_df["median_time_sec"]).clip(lower=0.0)
    err_minus = (plot_df["median_time_sec"] - plot_df["min_time_sec"]).clip(lower=0.0)
    tick_angle = _adaptive_tick_angle(plot_df["bar_label"])
    max_time = float((plot_df["max_time_sec"] if has_dispersion else plot_df["median_time_sec"]).max() or 0.0)

    col_time, col_tp = st.columns(2)
    with col_time:
        st.subheader("Execution Time (s)")
        fig_time = px.bar(
            plot_df,
            x="bar_label",
            y="median_time_sec",
            color="display_engine",
            color_discrete_map=ENGINE_COLORS,
            text="time_text",
            error_y=err_plus if has_dispersion else None,
            error_y_minus=err_minus if has_dispersion else None,
            labels={"bar_label": "", "median_time_sec": "Seconds (lower is faster)"},
            height=350,
        )
        fig_time.update_traces(textposition="outside", cliponaxis=False)
        fig_time.update_layout(
            showlegend=False,
            xaxis={"tickangle": tick_angle, "automargin": True},
            yaxis={"rangemode": "tozero", "range": [0, max_time * 1.16]} if max_time > 0 else {},
            margin={"t": 28, "b": 40, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_time, config=PLOT_CONFIG)

    with col_tp:
        tp_head, tp_toggle = st.columns([1.1, 1.6], vertical_alignment="center")
        with tp_head:
            st.subheader("Throughput")
        with tp_toggle:
            metric_mode = st.radio(
                "Throughput unit",
                ["MB/s", "Bases/s", "K-mers/s"],
                horizontal=True,
                label_visibility="collapsed",
            )
        if metric_mode == "MB/s":
            plot_df["tp_val"] = plot_df["throughput_mb_s"]
            y_label = "MB/s (uncompressed, higher is better)"
        elif metric_mode == "Bases/s":
            plot_df["tp_val"] = plot_df["median_throughput_bases_sec"]
            y_label = "Bases/s (higher is better)"
        else:
            plot_df["tp_val"] = plot_df["median_throughput_kmers_sec"]
            y_label = "K-mers/s (higher is better)"
        plot_df["tp_text"] = _format_throughput_text(plot_df["tp_val"], metric_mode)
        max_tp = float(plot_df["tp_val"].max() or 0.0)

        fig_tp = px.bar(
            plot_df,
            x="bar_label",
            y="tp_val",
            color="display_engine",
            color_discrete_map=ENGINE_COLORS,
            text="tp_text",
            labels={"bar_label": "", "tp_val": y_label},
            height=350,
        )
        fig_tp.update_traces(textposition="outside", cliponaxis=False)
        fig_tp.update_layout(
            showlegend=False,
            xaxis={"tickangle": tick_angle, "automargin": True},
            yaxis={"rangemode": "tozero", "range": [0, max_tp * 1.16]} if max_tp > 0 else {},
            margin={"t": 28, "b": 40, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_tp, config=PLOT_CONFIG)

    summary_cols = [
        "display_engine",
        "workers",
        "partitions",
        "median_time_sec",
        "throughput_mb_s",
        "shuffle_write_mb",
        "median_peak_driver_rss_mb",
    ]
    if int(plot_df["repetitions"].max()) > 1:
        summary_cols.append("repetitions")
    st.dataframe(
        plot_df[summary_cols],
        hide_index=True,
        column_config={
            "display_engine": st.column_config.TextColumn("Engine"),
            "workers": st.column_config.NumberColumn("Workers", format="%d"),
            "partitions": st.column_config.NumberColumn("Partitions", format="%d"),
            "median_time_sec": st.column_config.NumberColumn("Time (s)", format="%.2f"),
            "throughput_mb_s": st.column_config.NumberColumn("Throughput (MB/s)", format="%.2f"),
            "shuffle_write_mb": st.column_config.NumberColumn("Shuffle Write (MB)", format="%.2f"),
            "median_peak_driver_rss_mb": st.column_config.NumberColumn(
                "Peak Driver RAM (MB)",
                format="%d",
                help="Peak RSS of driver process tree (driver-only on remote cluster).",
            ),
            "repetitions": st.column_config.NumberColumn("Reps", format="%d"),
        },
    )

    fk_df = plot_df[plot_df["engine"] == "fastkmer"]
    if not fk_df.empty:
        with st.expander("FastKmer timing breakdown (Sampling vs JIT Warmup)"):
            st.caption(
                "Count time includes sampling. JIT warmup is a one-time Numba compilation cost "
                "and is excluded from execution time."
            )
            fk_long = fk_df.melt(
                id_vars=["bar_label"],
                value_vars=[
                    "median_time_sec",
                    "median_sampling_time_sec",
                    "median_jit_warmup_sec",
                ],
                var_name="Component",
                value_name="seconds",
            )
            fk_long["Component"] = fk_long["Component"].map(
                {
                    "median_time_sec": "Count (incl. sampling)",
                    "median_sampling_time_sec": "Sampling (subset)",
                    "median_jit_warmup_sec": "JIT Warmup (excluded)",
                }
            )
            fk_long["label"] = [f"{v:.2f}s" for v in fk_long["seconds"]]
            fig_fk = px.bar(
                fk_long,
                x="bar_label",
                y="seconds",
                color="Component",
                color_discrete_map=TIMING_COMPONENT_COLORS,
                barmode="group",
                text="label",
                labels={"bar_label": "", "seconds": "Seconds"},
                height=300,
            )
            fig_fk.update_traces(textposition="outside", cliponaxis=False)
            fig_fk.update_layout(
                legend={"title": None, "orientation": "h", "y": 1.15},
                margin={"t": 35, "b": 30, "l": 10, "r": 10},
            )
            st.plotly_chart(fig_fk, config=PLOT_CONFIG)

            st.dataframe(
                fk_df[
                    [
                        "bar_label",
                        "partitions",
                        "median_time_sec",
                        "median_sampling_time_sec",
                        "median_jit_warmup_sec",
                    ]
                ],
                hide_index=True,
                column_config={
                    "bar_label": st.column_config.TextColumn("Variant"),
                    "partitions": st.column_config.NumberColumn("Partitions", format="%d"),
                    "median_time_sec": st.column_config.NumberColumn("Count (s)", format="%.2f"),
                    "median_sampling_time_sec": st.column_config.NumberColumn("Sampling (s)", format="%.2f"),
                    "median_jit_warmup_sec": st.column_config.NumberColumn("JIT Warmup (s)", format="%.2f"),
                },
            )


def _render_scaling_tab(
    selected_dataset: str,
    selected_k: int,
    dataset_df: pd.DataFrame,
    cross_dataset_df: pd.DataFrame,
    sel_workers: list[int] | None,
) -> None:
    st.subheader("Dataset Scaling")
    ds_plot = compute_dataset_scaling(
        cross_dataset_df, k=selected_k, workers=sel_workers
    )
    if ds_plot.empty or ds_plot["dataset_id"].nunique() < 2:
        st.caption(
            f"Only one dataset found for k={selected_k}. Add more datasets (e.g. small, medium, large) "
            "to view time vs size curves."
        )
    else:
        ds_plot = ds_plot.copy()
        ds_plot["display_engine"] = ds_plot["engine_label"].map(display_engine_name)
        ds_plot["size_mb"] = ds_plot["dataset_size_uncompressed_bytes"] / 1e6
        ds_plot = ds_plot.sort_values(["display_engine", "size_mb"])
        fig_ds = px.line(
            ds_plot,
            x="size_mb",
            y="median_time_sec",
            color="display_engine",
            color_discrete_map=ENGINE_COLORS,
            markers=True,
            hover_data=["dataset_id", "workers", "cores"],
            labels={
                "size_mb": "Uncompressed Size (MB)",
                "median_time_sec": "Time (s)",
                "display_engine": "Engine",
            },
            height=320,
        )
        fig_ds.update_layout(
            legend={"title": None, "orientation": "h", "y": 1.15},
            margin={"t": 35, "b": 30, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_ds, config=PLOT_CONFIG)

    st.divider()
    st.subheader(f"Strong Scaling — {selected_dataset} (k={selected_k})")
    if sel_workers:
        st.info("Clear the Workers filter to view strong scaling curves.")
    dist_df, duck_df = compute_strong_scaling(
        dataset_df, dataset_id=selected_dataset, k=selected_k
    )
    if not sel_workers and (dist_df.empty or dist_df["workers"].nunique() < 2):
        st.info(
            "Strong scaling curves need at least two worker counts for the selected dataset "
            "(e.g. 1, 2, 3, 4 workers on Azure)."
        )
    elif not sel_workers:
        dist_plot = dist_df.copy()
        dist_plot["display_engine"] = dist_plot["engine_label"].map(display_engine_name)
        c1, c2, c3 = st.columns(3)
        with c1:
            fig_t = px.line(
                dist_plot,
                x="workers",
                y="median_time_sec",
                color="display_engine",
                color_discrete_map=ENGINE_COLORS,
                markers=True,
                title="Time T(p)",
                labels={"workers": "Workers", "median_time_sec": "Seconds"},
                height=300,
            )
            fig_t.update_layout(legend={"title": None}, margin={"t": 40, "b": 30})
            st.plotly_chart(fig_t, config=PLOT_CONFIG)

        with c2:
            sp_df = dist_plot.dropna(subset=["speedup"])
            fig_sp = go.Figure()
            for label, grp in sp_df.groupby("display_engine"):
                fig_sp.add_trace(
                    go.Scatter(
                        x=grp["workers"],
                        y=grp["speedup"],
                        mode="lines+markers",
                        name=str(label),
                        line={"color": ENGINE_COLORS.get(str(label))},
                    )
                )
            if not sp_df.empty:
                w_vals = sorted(sp_df["workers"].unique().tolist())
                fig_sp.add_trace(
                    go.Scatter(
                        x=w_vals,
                        y=w_vals,
                        mode="lines",
                        name="Ideal",
                        line={"dash": "dash", "color": "#94A3B8"},
                    )
                )
            fig_sp.update_layout(
                title="Speedup T(1)/T(p)",
                xaxis_title="Workers",
                yaxis_title="Speedup",
                height=300,
                margin={"t": 40, "b": 30},
            )
            st.plotly_chart(fig_sp, config=PLOT_CONFIG)

        with c3:
            ef_df = dist_plot.dropna(subset=["efficiency"])
            fig_ef = go.Figure()
            for label, grp in ef_df.groupby("display_engine"):
                fig_ef.add_trace(
                    go.Scatter(
                        x=grp["workers"],
                        y=grp["efficiency"],
                        mode="lines+markers",
                        name=str(label),
                        line={"color": ENGINE_COLORS.get(str(label))},
                    )
                )
            if not ef_df.empty:
                w_vals = sorted(ef_df["workers"].unique().tolist())
                fig_ef.add_trace(
                    go.Scatter(
                        x=w_vals,
                        y=[1.0] * len(w_vals),
                        mode="lines",
                        name="Ideal",
                        line={"dash": "dash", "color": "#94A3B8"},
                    )
                )
            fig_ef.update_layout(
                title="Efficiency",
                xaxis_title="Workers",
                yaxis_title="Speedup / p",
                height=300,
                margin={"t": 40, "b": 30},
            )
            st.plotly_chart(fig_ef, config=PLOT_CONFIG)

    st.caption("DuckDB Scale-Up Baseline (reported separately from Spark speedup)")
    if duck_df.empty:
        st.caption(f"No DuckDB baseline for `{selected_dataset}` (k={selected_k}).")
    else:
        duck_view = duck_df.copy()
        duck_view["throughput_mb_s"] = duck_view["median_throughput_bytes_sec"] / 1e6
        st.dataframe(
            duck_view[["cores", "cluster_config", "median_time_sec", "throughput_mb_s"]],
            hide_index=True,
            column_config={
                "cores": st.column_config.NumberColumn("Cores", format="%d"),
                "cluster_config": st.column_config.TextColumn("Cluster Config"),
                "median_time_sec": st.column_config.NumberColumn("Time (s)", format="%.2f"),
                "throughput_mb_s": st.column_config.NumberColumn("Throughput (MB/s)", format="%.2f"),
            },
        )

    if not dist_df.empty:
        with st.expander("Show Spark scaling data table"):
            st_view = dist_df.copy()
            st_view["display_engine"] = st_view["engine_label"].map(display_engine_name)
            st_view["throughput_mb_s"] = st_view["median_throughput_bytes_sec"] / 1e6
            st_view = st_view.sort_values(["workers", "median_time_sec"])
            st.dataframe(
                st_view[
                    ["display_engine", "workers", "median_time_sec", "throughput_mb_s", "speedup", "efficiency"]
                ],
                hide_index=True,
                column_config={
                    "display_engine": st.column_config.TextColumn("Engine"),
                    "workers": st.column_config.NumberColumn("Workers", format="%d"),
                    "median_time_sec": st.column_config.NumberColumn("Time (s)", format="%.2f"),
                    "throughput_mb_s": st.column_config.NumberColumn("Throughput (MB/s)", format="%.2f"),
                    "speedup": st.column_config.NumberColumn("Speedup", format="%.2f"),
                    "efficiency": st.column_config.NumberColumn("Efficiency", format="%.2f"),
                },
            )

    st.divider()
    st.subheader("Weak Scaling")
    weak_df = compute_weak_scaling(cross_dataset_df, k=selected_k)
    if not weak_df.empty:
        weak_view = weak_df.copy()
        weak_view["display_engine"] = weak_view["engine_label"].map(display_engine_name)
        weak_view["size_mb"] = weak_view["dataset_size_uncompressed_bytes"] / 1e6
        fig_w = px.line(
            weak_view,
            x="workers",
            y="median_time_sec",
            color="display_engine",
            color_discrete_map=ENGINE_COLORS,
            markers=True,
            hover_data=["dataset_id", "size_mb", "weak_efficiency"],
            labels={"workers": "Workers", "median_time_sec": "Time (s)", "display_engine": "Engine"},
            height=300,
        )
        fig_w.update_layout(legend={"title": None}, margin={"t": 20, "b": 30})
        st.plotly_chart(fig_w, config=PLOT_CONFIG)
    else:
        st.caption("No multi-worker growing-dataset series recorded yet.")


def _render_shuffle_tab(
    filtered_df: pd.DataFrame, agg_df: pd.DataFrame, stages_df: pd.DataFrame
) -> None:
    spark_agg = agg_df[agg_df["engine"] != "duckdb"].copy() if not agg_df.empty else pd.DataFrame()
    if spark_agg.empty:
        st.info("Shuffle, spill, and task metrics apply only to distributed Spark engines.")
        return

    spark_agg["bar_label"] = _short_bar_labels(spark_agg)
    spark_agg = spark_agg.sort_values("median_shuffle_write_bytes", ascending=False).reset_index(drop=True)
    tick_angle = _adaptive_tick_angle(spark_agg["bar_label"])

    col_left, col_right = st.columns(2)
    with col_left:
        st.subheader("Shuffle Volume (MB)")
        val_cols = ["median_shuffle_write_bytes", "median_shuffle_read_bytes"]
        label_map = {
            "median_shuffle_write_bytes": "Write",
            "median_shuffle_read_bytes": "Read",
            "median_shuffle_remote_read_bytes": "Remote Read",
        }
        if bool((spark_agg["median_shuffle_remote_read_bytes"] > 0).any()):
            val_cols.append("median_shuffle_remote_read_bytes")

        shuf_long = spark_agg.melt(
            id_vars=["bar_label"], value_vars=val_cols, var_name="Metric", value_name="bytes"
        )
        shuf_long["mb"] = shuf_long["bytes"] / 1e6
        shuf_long["Metric"] = shuf_long["Metric"].map(label_map)
        shuf_long["mb_text"] = [f"{v:.1f}" for v in shuf_long["mb"]]
        max_mb = float(shuf_long["mb"].max() or 0.0)
        fig_shuf = px.bar(
            shuf_long,
            x="bar_label",
            y="mb",
            color="Metric",
            color_discrete_map={"Write": "#2563EB", "Read": "#93C5FD", "Remote Read": "#64748B"},
            barmode="group",
            text="mb_text",
            labels={"bar_label": "", "mb": "MB"},
            height=340,
        )
        fig_shuf.update_traces(textposition="outside", cliponaxis=False)
        fig_shuf.update_layout(
            legend={"title": None, "orientation": "h", "y": 1.15},
            xaxis={"tickangle": tick_angle, "automargin": True},
            yaxis={"rangemode": "tozero", "range": [0, max_mb * 1.18]} if max_mb > 0 else {},
            margin={"t": 38, "b": 35, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_shuf, config=PLOT_CONFIG)

        max_disk_spill = float(spark_agg["median_disk_spill_bytes"].max() or 0.0) / 1e6
        max_mem_spill = float(spark_agg["median_memory_spill_bytes"].max() or 0.0) / 1e6
        if max_disk_spill == 0.0 and max_mem_spill == 0.0:
            st.caption("Spill: 0.00 MB disk · 0.00 MB memory across selected Spark runs.")
        else:
            st.caption(f"Peak Spill: {max_disk_spill:.2f} MB disk · {max_mem_spill:.2f} MB memory.")

    with col_right:
        st.subheader("Task Duration (ms)")
        task_long = spark_agg.melt(
            id_vars=["bar_label"],
            value_vars=[
                "median_task_median_ms",
                "median_task_p95_ms",
                "median_task_max_ms",
            ],
            var_name="Quantile",
            value_name="ms",
        )
        task_long["Quantile"] = task_long["Quantile"].map(
            {
                "median_task_median_ms": "Median",
                "median_task_p95_ms": "P95",
                "median_task_max_ms": "Max",
            }
        )
        task_long["ms_text"] = _format_ms_text(task_long["ms"])
        max_ms = float(task_long["ms"].max() or 0.0)
        fig_task = px.bar(
            task_long,
            x="bar_label",
            y="ms",
            color="Quantile",
            color_discrete_map={"Median": "#0F766E", "P95": "#F59E0B", "Max": "#DC2626"},
            barmode="group",
            text="ms_text",
            labels={"bar_label": "", "ms": "Milliseconds"},
            height=340,
        )
        fig_task.update_traces(textposition="outside", cliponaxis=False)
        fig_task.update_layout(
            legend={"title": None, "orientation": "h", "y": 1.15},
            xaxis={"tickangle": tick_angle, "automargin": True},
            yaxis={"rangemode": "tozero", "range": [0, max_ms * 1.18]} if max_ms > 0 else {},
            margin={"t": 38, "b": 35, "l": 10, "r": 10},
        )
        st.plotly_chart(fig_task, config=PLOT_CONFIG)

    st.subheader("Stage Breakdown")
    valid_exp_ids = set(filtered_df["experiment_id"].astype(str))
    rel_stages = stages_df[stages_df["experiment_id"].astype(str).isin(valid_exp_ids)]
    if rel_stages.empty:
        st.caption("No stage-level records found in stages.parquet for this selection.")
    else:
        meta_rows = filtered_df[filtered_df["experiment_id"].astype(str).isin(set(rel_stages["experiment_id"].astype(str)))].copy()
        meta_rows["engine_label"] = meta_rows.apply(format_engine_label, axis=1)
        exp_labels = {
            str(r["experiment_id"]): (
                f"{display_engine_name(r['engine_label'])} — "
                f"{r['dataset_id']} ({int(r['workers'])}w, p={int(r['partitions'])}, r={int(r['repetition'])})"
            )
            for r in meta_rows.to_dict(orient="records")
        }
        exp_options = sorted(exp_labels.keys(), key=lambda eid: exp_labels[eid])
        pick_col, _ = st.columns([1.4, 1.6])
        with pick_col:
            selected_exp = st.selectbox(
                "Run",
                exp_options,
                format_func=lambda eid: exp_labels.get(eid, eid),
            )
        exp_stages = rel_stages[rel_stages["experiment_id"] == selected_exp].sort_values("stage_id").copy()
        exp_stages["stage_label"] = [
            f"S{int(r['stage_id'])} · {shorten_stage_name(r['stage_name'])}"
            for r in exp_stages.to_dict(orient="records")
        ]
        exp_stages["dur_text"] = [f"{int(v)} ms" for v in exp_stages["duration_ms"]]
        fig_stage = px.bar(
            exp_stages,
            x="duration_ms",
            y="stage_label",
            orientation="h",
            text="dur_text",
            labels={"duration_ms": "Duration (ms)", "stage_label": ""},
            height=max(240, len(exp_stages) * 42),
        )
        fig_stage.update_traces(marker_color="#2563EB", textposition="outside", cliponaxis=False)
        fig_stage.update_layout(
            yaxis={"autorange": "reversed"},
            margin={"t": 15, "b": 25, "l": 10, "r": 50},
        )
        st.plotly_chart(fig_stage, config=PLOT_CONFIG)

    with st.expander("Detailed task balance, RAM & spill table"):
        lb_df = compute_load_balance_metrics(filtered_df, stages_df)
        if not lb_df.empty:
            lb_view = lb_df.copy()
            lb_view["display_engine"] = lb_view["engine_label"].map(display_engine_name)
            lb_view["shuffle_write_mb"] = lb_view["shuffle_write_bytes"] / 1e6
            lb_view["disk_spill_mb"] = lb_view["disk_spill_bytes"] / 1e6
            st.dataframe(
                lb_view[
                    [
                        "display_engine",
                        "workers",
                        "partitions",
                        "stage_count",
                        "task_count",
                        "failed_tasks",
                        "task_duration_median_ms",
                        "task_duration_max_ms",
                        "skew_ratio",
                        "shuffle_write_mb",
                        "disk_spill_mb",
                        "peak_driver_rss_mb",
                    ]
                ],
                hide_index=True,
                column_config={
                    "display_engine": st.column_config.TextColumn("Engine", width=135),
                    "workers": st.column_config.NumberColumn("W", format="%d", width=42),
                    "partitions": st.column_config.NumberColumn("P", format="%d", width=42),
                    "stage_count": st.column_config.NumberColumn("Stages", format="%d", width=60),
                    "task_count": st.column_config.NumberColumn("Tasks", format="%d", width=58),
                    "failed_tasks": st.column_config.NumberColumn("Failed", format="%d", width=58),
                    "task_duration_median_ms": st.column_config.NumberColumn(
                        "Stg Med (ms)",
                        format="%d",
                        width=95,
                        help="Median task duration of the dominant multi-task stage (excludes JIT warmup).",
                    ),
                    "task_duration_max_ms": st.column_config.NumberColumn(
                        "Stg Max (ms)",
                        format="%d",
                        width=95,
                        help="Max task duration of the dominant multi-task stage (excludes JIT warmup).",
                    ),
                    "skew_ratio": st.column_config.NumberColumn(
                        "Skew",
                        format="%.2f",
                        width=62,
                        help="Max / median task duration of the dominant multi-task stage (excludes JIT warmup).",
                    ),
                    "shuffle_write_mb": st.column_config.NumberColumn("Shuf W (MB)", format="%.2f", width=92),
                    "disk_spill_mb": st.column_config.NumberColumn("Spill (MB)", format="%.2f", width=78),
                    "peak_driver_rss_mb": st.column_config.NumberColumn(
                        "Driver RAM",
                        format="%d",
                        width=90,
                        help="Peak RSS (MB) of driver process tree (driver-only on remote cluster).",
                    ),
                },
            )


def _render_failures_tab(filtered_df: pd.DataFrame) -> None:
    st.subheader("Failed Runs")
    failed_df = get_failed_experiments(filtered_df)
    if failed_df.empty:
        st.success("No failed experiments in this selection.")
    else:
        f_view = failed_df.copy()
        f_view["engine_label"] = f_view.apply(format_engine_label, axis=1)
        f_view["display_engine"] = f_view["engine_label"].map(display_engine_name)
        st.dataframe(
            f_view[["display_engine", "dataset_id", "k", "workers", "status", "error_message"]],
            hide_index=True,
            column_config={
                "display_engine": st.column_config.TextColumn("Engine"),
                "dataset_id": st.column_config.TextColumn("Dataset"),
                "k": st.column_config.NumberColumn("k", format="%d"),
                "workers": st.column_config.NumberColumn("Workers", format="%d"),
                "status": st.column_config.TextColumn("Status"),
                "error_message": st.column_config.TextColumn("Error"),
            },
        )

    st.subheader("Run History")
    hist = filtered_df.copy()
    hist["engine_label"] = hist.apply(format_engine_label, axis=1)
    hist["display_engine"] = hist["engine_label"].map(display_engine_name)
    hist["throughput_mb_s"] = hist["throughput_bytes_sec"] / 1e6
    hist["shuffle_write_mb"] = hist["shuffle_write_bytes"] / 1e6
    hist_cols = [
        "display_engine",
        "dataset_id",
        "k",
        "workers",
        "partitions",
    ]
    if "repetition" in hist.columns and hist["repetition"].nunique() > 1:
        hist_cols.append("repetition")
    hist_cols.extend(
        [
            "execution_time_sec",
            "throughput_mb_s",
            "shuffle_write_mb",
            "peak_driver_rss_mb",
            "status",
        ]
    )
    st.dataframe(
        hist[hist_cols],
        hide_index=True,
        column_config={
            "display_engine": st.column_config.TextColumn("Engine"),
            "dataset_id": st.column_config.TextColumn("Dataset"),
            "k": st.column_config.NumberColumn("k", format="%d"),
            "workers": st.column_config.NumberColumn("Workers", format="%d"),
            "partitions": st.column_config.NumberColumn("Partitions", format="%d"),
            "repetition": st.column_config.NumberColumn("Rep", format="%d"),
            "execution_time_sec": st.column_config.NumberColumn("Time (s)", format="%.2f"),
            "throughput_mb_s": st.column_config.NumberColumn("Throughput (MB/s)", format="%.2f"),
            "shuffle_write_mb": st.column_config.NumberColumn("Shuffle W (MB)", format="%.2f"),
            "peak_driver_rss_mb": st.column_config.NumberColumn(
                "Driver RAM (MB)",
                format="%d",
                help="Peak RSS of driver process tree (driver-only on remote cluster).",
            ),
            "status": st.column_config.TextColumn("Status"),
        },
    )


def main() -> None:
    _safe_page_config()
    st.title("Performance Analytics")

    storage_root = resolve_storage_root()
    mtime_token = storage_mtime_token(storage_root)
    exp_df = _cached_experiments(storage_root, mtime_token)
    stages_df = _cached_stages(storage_root, mtime_token)

    if exp_df.empty:
        st.info(
            "No benchmark results found in `results/benchmarks/experiments.parquet`. "
            "Run `uv run python -m benchmarks.runner --suite dev_smoke` first."
        )
        return

    with st.sidebar:
        st.header("Filters")
        dataset_opts = sorted(exp_df["dataset_id"].dropna().astype(str).unique().tolist())
        sel_dataset = st.selectbox("Dataset", dataset_opts)

        ds_k_opts = sorted(
            int(v)
            for v in exp_df[exp_df["dataset_id"] == sel_dataset]["k"].dropna().unique().tolist()
        )
        sel_k = st.selectbox("k", ds_k_opts)

        engine_opts = sorted(exp_df["engine"].dropna().astype(str).unique().tolist())
        sel_engines = st.multiselect(
            "Engines",
            engine_opts,
            default=engine_opts,
            format_func=display_engine_name,
        )

        scoped = exp_df[(exp_df["dataset_id"] == sel_dataset) & (exp_df["k"] == sel_k)]
        worker_opts = sorted(int(v) for v in scoped["workers"].dropna().unique().tolist())
        sel_workers: list[int] | None = None
        if len(worker_opts) > 1:
            w_choice = st.selectbox("Workers", ["All", *worker_opts])
            if w_choice != "All":
                sel_workers = [int(w_choice)]

        sel_m: list[int] | None = None
        with st.expander("Advanced filters"):
            part_opts = sorted(int(v) for v in exp_df["partitions"].dropna().unique().tolist())
            sel_parts = st.multiselect("Partitions", part_opts, default=part_opts)
            m_opts = sorted(int(v) for v in exp_df["m"].dropna().unique().tolist())
            if len(m_opts) > 1:
                chosen_m = st.multiselect("FastKmer m", m_opts, default=m_opts)
                if len(chosen_m) < len(m_opts):
                    sel_m = chosen_m
            cluster_opts = sorted(exp_df["cluster_config"].dropna().astype(str).unique().tolist())
            sel_clusters = st.multiselect("Cluster Config", cluster_opts, default=cluster_opts)

    filtered_df = filter_experiments(
        exp_df,
        engines=sel_engines,
        datasets=[sel_dataset],
        workers=sel_workers,
        ks=[sel_k],
        partitions=sel_parts,
        cluster_configs=sel_clusters,
    )
    cross_dataset_df = filter_experiments(
        exp_df,
        engines=sel_engines,
        ks=[sel_k],
        partitions=sel_parts,
        cluster_configs=sel_clusters,
    )
    if sel_m is not None:
        m_mask_f = filtered_df["m"].isna() | filtered_df["m"].isin(sel_m)
        filtered_df = filtered_df[m_mask_f].copy()
        m_mask_c = cross_dataset_df["m"].isna() | cross_dataset_df["m"].isin(sel_m)
        cross_dataset_df = cross_dataset_df[m_mask_c].copy()

    if filtered_df.empty:
        st.warning("No experiments match the selected filters.")
        return

    st.caption(f"Dataset: `{sel_dataset}` · k = `{sel_k}`")

    agg_df = aggregate_experiment_metrics(filtered_df)
    ok_count = int((filtered_df["status"] == "OK").sum())
    fail_count = int((filtered_df["status"] != "OK").sum())
    if not agg_df.empty:
        best_row = agg_df.sort_values("median_time_sec").iloc[0]
        fastest_name = display_engine_name(best_row["engine_label"])
        fastest_delta = f"{float(best_row['median_time_sec']):.2f} s"
        peak_tp = f"{float(agg_df['median_throughput_bytes_sec'].max()) / 1e6:.2f} MB/s"
    else:
        fastest_name = "n/a"
        fastest_delta = None
        peak_tp = "n/a"

    k1, k2, k3, k4 = st.columns(4)
    k1.metric(
        "Fastest Engine",
        fastest_name,
        fastest_delta,
        delta_color="off",
        delta_arrow="off",
        border=True,
        height="stretch",
    )
    k2.metric("Peak Throughput", peak_tp, border=True, height="stretch")
    k3.metric("Completed Runs", ok_count, border=True, height="stretch")
    k4.metric("Failed Runs", fail_count, border=True, height="stretch")

    tab1, tab2, tab3, tab4 = st.tabs(
        ["Overview", "Scaling", "Shuffle & Resources", "Failures & History"]
    )
    with tab1:
        _render_overview_tab(agg_df)
    with tab2:
        _render_scaling_tab(sel_dataset, sel_k, filtered_df, cross_dataset_df, sel_workers)
    with tab3:
        _render_shuffle_tab(filtered_df, agg_df, stages_df)
    with tab4:
        _render_failures_tab(filtered_df)


if __name__ == "__main__":
    main()
