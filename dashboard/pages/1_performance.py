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
    compute_load_balance_metrics,
    compute_strong_scaling,
    compute_weak_scaling,
    filter_experiments,
    get_failed_experiments,
    load_experiments,
    load_stages,
    resolve_storage_root,
)


@st.cache_data
def _cached_experiments(storage_root: str) -> pd.DataFrame:
    return load_experiments(storage_root)


@st.cache_data
def _cached_stages(storage_root: str) -> pd.DataFrame:
    return load_stages(storage_root)


def _render_overview_tab(agg_df: pd.DataFrame) -> None:
    if agg_df.empty:
        st.info("No completed (OK) experiments match the current filters.")
        return

    plot_df = agg_df.copy()
    plot_df["err_plus"] = (plot_df["max_time_sec"] - plot_df["median_time_sec"]).clip(lower=0.0)
    plot_df["err_minus"] = (plot_df["median_time_sec"] - plot_df["min_time_sec"]).clip(lower=0.0)
    plot_df["config_label"] = (
        plot_df["engine_label"]
        + " | "
        + plot_df["dataset_id"].astype(str)
        + " | k="
        + plot_df["k"].astype(str)
        + " | w="
        + plot_df["workers"].astype(str)
        + " | p="
        + plot_df["partitions"].astype(str)
    )

    st.subheader("Execution Time (Median with Min–Max Range)")
    fig_time = px.bar(
        plot_df,
        x="config_label",
        y="median_time_sec",
        color="engine_label",
        error_y="err_plus",
        error_y_minus="err_minus",
        hover_data=["repetitions", "std_time_sec", "cluster_config", "cores"],
        labels={
            "config_label": "Configuration",
            "median_time_sec": "Execution Time (s)",
            "engine_label": "Engine",
        },
    )
    fig_time.update_layout(xaxis_tickangle=-25)
    st.plotly_chart(fig_time)

    has_fastkmer = bool((plot_df["engine"] == "fastkmer").any())
    if has_fastkmer and st.checkbox(
        "Show FastKmer JIT warmup & sampling breakdown", value=False
    ):
        fk_df = plot_df[plot_df["engine"] == "fastkmer"][
            [
                "engine_label",
                "dataset_id",
                "k",
                "workers",
                "partitions",
                "median_time_sec",
                "median_sampling_time_sec",
                "median_jit_warmup_sec",
            ]
        ].copy()
        fk_long = fk_df.melt(
            id_vars=["engine_label", "dataset_id", "k", "workers", "partitions"],
            value_vars=["median_time_sec", "median_sampling_time_sec", "median_jit_warmup_sec"],
            var_name="component",
            value_name="seconds",
        )
        fk_long["component"] = fk_long["component"].map(
            {
                "median_time_sec": "Count Time (includes sampling)",
                "median_sampling_time_sec": "Sampling Time (subset)",
                "median_jit_warmup_sec": "JIT Warmup (excluded)",
            }
        )
        fig_fk = px.bar(
            fk_long,
            x="engine_label",
            y="seconds",
            color="component",
            barmode="group",
            facet_col="dataset_id" if fk_long["dataset_id"].nunique() > 1 else None,
            labels={"seconds": "Time (s)", "engine_label": "FastKmer Variant"},
        )
        st.plotly_chart(fig_fk)
        st.dataframe(fk_df, hide_index=True)

    st.subheader("Throughput Comparison")
    metric_choice = st.selectbox(
        "Throughput metric",
        [
            "Throughput (MB/s, uncompressed)",
            "Throughput (Bases/s)",
            "Throughput (K-mers/s)",
        ],
    )
    if metric_choice == "Throughput (MB/s, uncompressed)":
        plot_df["throughput_value"] = plot_df["median_throughput_bytes_sec"] / 1e6
        y_label = "MB/s (uncompressed)"
    elif metric_choice == "Throughput (Bases/s)":
        plot_df["throughput_value"] = plot_df["median_throughput_bases_sec"]
        y_label = "Bases/s"
    else:
        plot_df["throughput_value"] = plot_df["median_throughput_kmers_sec"]
        y_label = "K-mers/s"

    fig_tp = px.bar(
        plot_df,
        x="config_label",
        y="throughput_value",
        color="engine_label",
        labels={
            "config_label": "Configuration",
            "throughput_value": y_label,
            "engine_label": "Engine",
        },
    )
    fig_tp.update_layout(xaxis_tickangle=-25)
    st.plotly_chart(fig_tp)

    if plot_df["dataset_id"].nunique() >= 2:
        st.subheader("Dataset Scaling (Time vs Uncompressed Size)")
        scale_df = plot_df.copy()
        scale_df["size_mb"] = scale_df["dataset_size_uncompressed_bytes"] / 1e6
        scale_df = scale_df.sort_values("size_mb")
        fig_ds = px.line(
            scale_df,
            x="size_mb",
            y="median_time_sec",
            color="engine_label",
            markers=True,
            hover_data=["dataset_id", "workers", "k"],
            labels={
                "size_mb": "Uncompressed Dataset Size (MB)",
                "median_time_sec": "Median Execution Time (s)",
                "engine_label": "Engine",
            },
        )
        st.plotly_chart(fig_ds)


def _render_scaling_tab(filtered_df: pd.DataFrame) -> None:
    ok_df = filtered_df[filtered_df["status"] == "OK"].copy()
    if ok_df.empty:
        st.info("No completed experiments available for scaling analysis.")
        return

    pairs = sorted(
        {(str(r["dataset_id"]), int(r["k"])) for r in ok_df.to_dict(orient="records")}
    )
    selected_pair = st.selectbox(
        "Dataset and k for Strong Scaling",
        pairs,
        format_func=lambda p: f"{p[0]} (k={p[1]})",
    )
    sel_dataset, sel_k = selected_pair
    dist_df, duck_df = compute_strong_scaling(filtered_df, dataset_id=sel_dataset, k=sel_k)

    st.subheader("Strong Scaling — Distributed Spark Engines")
    if dist_df.empty or dist_df["workers"].nunique() < 2:
        st.info(
            "Strong scaling curves require at least two different worker counts "
            f"for dataset `{sel_dataset}` (k={sel_k})."
        )
        if not dist_df.empty:
            st.dataframe(dist_df, hide_index=True)
    else:
        col1, col2, col3 = st.columns(3)
        with col1:
            fig_tp = px.line(
                dist_df,
                x="workers",
                y="median_time_sec",
                color="engine_label",
                markers=True,
                title="Execution Time T(p)",
                labels={"workers": "Workers (p)", "median_time_sec": "Time (s)"},
            )
            st.plotly_chart(fig_tp)

        with col2:
            sp_df = dist_df.dropna(subset=["speedup"])
            fig_sp = go.Figure()
            if not sp_df.empty:
                for label, grp in sp_df.groupby("engine_label"):
                    fig_sp.add_trace(
                        go.Scatter(
                            x=grp["workers"],
                            y=grp["speedup"],
                            mode="lines+markers",
                            name=str(label),
                        )
                    )
                worker_vals = sorted(sp_df["workers"].unique().tolist())
                fig_sp.add_trace(
                    go.Scatter(
                        x=worker_vals,
                        y=worker_vals,
                        mode="lines",
                        name="Ideal (y = p)",
                        line={"dash": "dash", "color": "gray"},
                    )
                )
            fig_sp.update_layout(
                title="Speedup T(1) / T(p)",
                xaxis_title="Workers (p)",
                yaxis_title="Speedup",
            )
            st.plotly_chart(fig_sp)

        with col3:
            ef_df = dist_df.dropna(subset=["efficiency"])
            fig_ef = go.Figure()
            if not ef_df.empty:
                for label, grp in ef_df.groupby("engine_label"):
                    fig_ef.add_trace(
                        go.Scatter(
                            x=grp["workers"],
                            y=grp["efficiency"],
                            mode="lines+markers",
                            name=str(label),
                        )
                    )
                worker_vals = sorted(ef_df["workers"].unique().tolist())
                fig_ef.add_trace(
                    go.Scatter(
                        x=worker_vals,
                        y=[1.0] * len(worker_vals),
                        mode="lines",
                        name="Ideal (1.0)",
                        line={"dash": "dash", "color": "gray"},
                    )
                )
            fig_ef.update_layout(
                title="Parallel Efficiency",
                xaxis_title="Workers (p)",
                yaxis_title="Speedup / p",
            )
            st.plotly_chart(fig_ef)

    st.subheader("DuckDB Scale-Up Reference (Reported Separately)")
    if duck_df.empty:
        st.info(f"No DuckDB baseline runs found for `{sel_dataset}` (k={sel_k}).")
    else:
        duck_view = duck_df.copy()
        duck_view["throughput_mb_s"] = duck_view["median_throughput_bytes_sec"] / 1e6
        st.dataframe(duck_view, hide_index=True)

    st.subheader("Weak Scaling")
    weak_df = compute_weak_scaling(filtered_df, k=sel_k)
    if weak_df.empty:
        st.info(
            "No weak scaling series detected (requires growing dataset sizes across "
            "multiple worker counts)."
        )
    else:
        weak_view = weak_df.copy()
        weak_view["size_mb"] = weak_view["dataset_size_uncompressed_bytes"] / 1e6
        fig_w = px.line(
            weak_view,
            x="workers",
            y="median_time_sec",
            color="engine_label",
            markers=True,
            hover_data=["dataset_id", "size_mb", "weak_efficiency"],
            labels={
                "workers": "Workers (p)",
                "median_time_sec": "Median Time (s)",
                "engine_label": "Engine",
            },
        )
        st.plotly_chart(fig_w)
        st.dataframe(weak_view, hide_index=True)


def _render_shuffle_tab(
    filtered_df: pd.DataFrame, agg_df: pd.DataFrame, stages_df: pd.DataFrame
) -> None:
    if agg_df.empty:
        st.info("No completed experiments match the current filters.")
        return

    spark_agg = agg_df[agg_df["engine"] != "duckdb"].copy()
    if spark_agg.empty:
        st.info("Shuffle, spill, and task metrics apply only to distributed Spark engines.")
        return

    spark_agg["label"] = (
        spark_agg["engine_label"]
        + " | "
        + spark_agg["dataset_id"].astype(str)
        + " | w="
        + spark_agg["workers"].astype(str)
        + " | p="
        + spark_agg["partitions"].astype(str)
    )

    col_left, col_right = st.columns(2)
    with col_left:
        st.subheader("Shuffle Volumes (MB)")
        shuf_long = spark_agg.melt(
            id_vars=["label"],
            value_vars=[
                "median_shuffle_read_bytes",
                "median_shuffle_write_bytes",
                "median_shuffle_remote_read_bytes",
            ],
            var_name="metric",
            value_name="bytes",
        )
        shuf_long["mb"] = shuf_long["bytes"] / 1e6
        shuf_long["metric"] = shuf_long["metric"].map(
            {
                "median_shuffle_read_bytes": "Shuffle Read",
                "median_shuffle_write_bytes": "Shuffle Write",
                "median_shuffle_remote_read_bytes": "Shuffle Remote Read",
            }
        )
        fig_shuf = px.bar(
            shuf_long,
            x="label",
            y="mb",
            color="metric",
            barmode="group",
            labels={"label": "Configuration", "mb": "MB", "metric": "Metric"},
        )
        fig_shuf.update_layout(xaxis_tickangle=-25)
        st.plotly_chart(fig_shuf)

    with col_right:
        st.subheader("Memory & Disk Spill (MB)")
        spill_long = spark_agg.melt(
            id_vars=["label"],
            value_vars=["median_disk_spill_bytes", "median_memory_spill_bytes"],
            var_name="metric",
            value_name="bytes",
        )
        spill_long["mb"] = spill_long["bytes"] / 1e6
        spill_long["metric"] = spill_long["metric"].map(
            {
                "median_disk_spill_bytes": "Disk Spill",
                "median_memory_spill_bytes": "Memory Spill",
            }
        )
        fig_spill = px.bar(
            spill_long,
            x="label",
            y="mb",
            color="metric",
            barmode="group",
            labels={"label": "Configuration", "mb": "MB", "metric": "Metric"},
        )
        fig_spill.update_layout(xaxis_tickangle=-25)
        st.plotly_chart(fig_spill)

    fk_variants = spark_agg[spark_agg["engine"] == "fastkmer"]
    if len(fk_variants) >= 2:
        st.subheader("FastKmer Partitioning Comparison (LPT vs Hash / Numba)")
        fk_view = fk_variants[
            [
                "engine_label",
                "dataset_id",
                "k",
                "m",
                "partitioning_mode",
                "use_numba",
                "partitions",
                "median_time_sec",
                "median_sampling_time_sec",
                "median_shuffle_write_bytes",
                "median_task_median_ms",
                "median_task_max_ms",
            ]
        ].copy()
        fk_view["shuffle_write_mb"] = fk_view["median_shuffle_write_bytes"] / 1e6
        st.dataframe(fk_view.drop(columns=["median_shuffle_write_bytes"]), hide_index=True)

    st.subheader("Task Duration & Load Balance")
    lb_df = compute_load_balance_metrics(filtered_df)
    if lb_df.empty:
        st.info("No Spark task duration records available for the selected filters.")
    else:
        col_a, col_b = st.columns(2)
        with col_a:
            task_long = lb_df.melt(
                id_vars=["experiment_id", "engine_label"],
                value_vars=[
                    "task_duration_min_ms",
                    "task_duration_median_ms",
                    "task_duration_p95_ms",
                    "task_duration_max_ms",
                ],
                var_name="quantile",
                value_name="ms",
            )
            task_long["quantile"] = task_long["quantile"].map(
                {
                    "task_duration_min_ms": "Min",
                    "task_duration_median_ms": "Median",
                    "task_duration_p95_ms": "P95",
                    "task_duration_max_ms": "Max",
                }
            )
            fig_task = px.bar(
                task_long,
                x="engine_label",
                y="ms",
                color="quantile",
                barmode="group",
                hover_data=["experiment_id"],
                labels={"engine_label": "Engine", "ms": "Task Duration (ms)"},
            )
            st.plotly_chart(fig_task)

        with col_b:
            fig_rss = px.bar(
                lb_df,
                x="experiment_id",
                y="peak_driver_rss_mb",
                color="engine_label",
                hover_data=["skew_ratio", "task_count"],
                labels={
                    "experiment_id": "Experiment",
                    "peak_driver_rss_mb": "Peak Driver RSS (MB)",
                    "engine_label": "Engine",
                },
            )
            fig_rss.update_layout(xaxis_tickangle=-25)
            st.plotly_chart(fig_rss)

        st.dataframe(
            lb_df[
                [
                    "experiment_id",
                    "engine_label",
                    "stage_count",
                    "task_count",
                    "failed_tasks",
                    "task_duration_median_ms",
                    "task_duration_p95_ms",
                    "task_duration_max_ms",
                    "skew_ratio",
                    "peak_driver_rss_mb",
                ]
            ],
            hide_index=True,
        )

    st.subheader("Spark Stage Breakdown")
    valid_exp_ids = set(filtered_df["experiment_id"].astype(str))
    rel_stages = stages_df[stages_df["experiment_id"].astype(str).isin(valid_exp_ids)]
    if rel_stages.empty:
        st.info("No stage-level records found in stages.parquet for the current filters.")
    else:
        exp_options = sorted(rel_stages["experiment_id"].astype(str).unique().tolist())
        selected_exp = st.selectbox("Experiment ID", exp_options)
        exp_stages = rel_stages[rel_stages["experiment_id"] == selected_exp].sort_values("stage_id")
        exp_stages = exp_stages.copy()
        exp_stages["stage_label"] = (
            "Stage " + exp_stages["stage_id"].astype(str) + ": " + exp_stages["stage_name"].astype(str)
        )
        fig_stage = px.bar(
            exp_stages,
            x="duration_ms",
            y="stage_label",
            orientation="h",
            hover_data=["num_tasks", "shuffle_read_bytes", "shuffle_write_bytes", "disk_spill_bytes"],
            labels={"duration_ms": "Stage Duration (ms)", "stage_label": "Stage"},
        )
        st.plotly_chart(fig_stage)
        st.dataframe(
            exp_stages.drop(columns=["stage_label"]),
            hide_index=True,
        )


def _render_failures_tab(filtered_df: pd.DataFrame) -> None:
    st.subheader("Failed Experiments (OOM / Timeout / Error)")
    failed_df = get_failed_experiments(filtered_df)
    if failed_df.empty:
        st.success("No failed experiments in the current filter.")
    else:
        st.dataframe(failed_df, hide_index=True)

    st.subheader("Full Filtered Experiment History")
    st.dataframe(filtered_df, hide_index=True)


def main() -> None:
    st.set_page_config(page_title="Performance Analytics", layout="wide")
    st.title("Performance Analytics")

    storage_root = resolve_storage_root()
    exp_df = _cached_experiments(storage_root)
    stages_df = _cached_stages(storage_root)

    if exp_df.empty:
        st.info(
            "No benchmark results found in `results/benchmarks/experiments.parquet`. "
            "Run `uv run python -m benchmarks.runner --suite dev_smoke` first."
        )
        return

    with st.sidebar:
        st.header("Filters")
        engine_opts = sorted(exp_df["engine"].dropna().astype(str).unique().tolist())
        sel_engines = st.multiselect("Engine", engine_opts, default=engine_opts)

        dataset_opts = sorted(exp_df["dataset_id"].dropna().astype(str).unique().tolist())
        sel_datasets = st.multiselect("Dataset", dataset_opts, default=dataset_opts)

        worker_opts = sorted(int(v) for v in exp_df["workers"].dropna().unique().tolist())
        sel_workers = st.multiselect("Workers", worker_opts, default=worker_opts)

        k_opts = sorted(int(v) for v in exp_df["k"].dropna().unique().tolist())
        sel_ks = st.multiselect("k", k_opts, default=k_opts)

        part_opts = sorted(int(v) for v in exp_df["partitions"].dropna().unique().tolist())
        sel_parts = st.multiselect("Partitions", part_opts, default=part_opts)

        cluster_opts = sorted(exp_df["cluster_config"].dropna().astype(str).unique().tolist())
        sel_clusters = st.multiselect("Cluster Config", cluster_opts, default=cluster_opts)

    filtered_df = filter_experiments(
        exp_df,
        engines=sel_engines,
        datasets=sel_datasets,
        workers=sel_workers,
        ks=sel_ks,
        partitions=sel_parts,
        cluster_configs=sel_clusters,
    )
    if filtered_df.empty:
        st.warning("No experiments match the selected filters.")
        return

    agg_df = aggregate_experiment_metrics(filtered_df)
    ok_count = int((filtered_df["status"] == "OK").sum())
    fail_count = int((filtered_df["status"] != "OK").sum())
    fastest = f"{agg_df['median_time_sec'].min():.3f} s" if not agg_df.empty else "n/a"
    peak_tp = (
        f"{agg_df['median_throughput_bytes_sec'].max() / 1e6:.2f} MB/s"
        if not agg_df.empty and not np.isnan(agg_df["median_throughput_bytes_sec"].max())
        else "n/a"
    )

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Completed Runs (OK)", ok_count)
    k2.metric("Failed Runs", fail_count)
    k3.metric("Fastest Median Time", fastest)
    k4.metric("Peak Throughput", peak_tp)

    tab1, tab2, tab3, tab4 = st.tabs(
        ["Overview & Throughput", "Scaling", "Shuffle & Load Balance", "Failures & History"]
    )
    with tab1:
        _render_overview_tab(agg_df)
    with tab2:
        _render_scaling_tab(filtered_df)
    with tab3:
        _render_shuffle_tab(filtered_df, agg_df, stages_df)
    with tab4:
        _render_failures_tab(filtered_df)


if __name__ == "__main__":
    main()
