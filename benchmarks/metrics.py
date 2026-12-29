"""Spark 3.5 event log JSONL parser, process RSS sampling, and throughput helpers."""

import json
from pathlib import Path

import numpy as np
import psutil

from src.common.paths import is_remote_uri

EMPTY_SPARK_METRICS: dict[str, int | float] = {
    "shuffle_read_bytes": 0,
    "shuffle_write_bytes": 0,
    "shuffle_remote_read_bytes": 0,
    "disk_spill_bytes": 0,
    "memory_spill_bytes": 0,
    "stage_count": 0,
    "task_count": 0,
    "failed_tasks": 0,
    "task_duration_min_ms": 0,
    "task_duration_median_ms": 0.0,
    "task_duration_p95_ms": 0.0,
    "task_duration_max_ms": 0,
}


def find_event_log_path(
    event_log_dir: str | Path, spark_app_id: str | None
) -> Path | None:
    """Locate a Spark event log file by application ID on a local directory."""
    if not spark_app_id or is_remote_uri(event_log_dir):
        return None

    log_dir = Path(event_log_dir)
    if not log_dir.is_dir():
        return None

    exact = log_dir / spark_app_id
    if exact.is_file():
        return exact

    in_progress = log_dir / f"{spark_app_id}.inprogress"
    if in_progress.is_file():
        return in_progress

    # Prefer completed logs over .inprogress when Spark uses rolling/suffixed names.
    matches = sorted(
        (
            path
            for path in log_dir.iterdir()
            if path.is_file() and path.name.startswith(spark_app_id)
        ),
        key=lambda path: (path.name.endswith(".inprogress"), path.name),
    )
    return matches[0] if matches else None


def _extract_app_id_from_log(log_path: Path) -> str | None:
    """Read App ID from SparkListenerApplicationStart if present."""
    try:
        with log_path.open("r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if event.get("Event") == "SparkListenerApplicationStart":
                    app_id = event.get("App ID")
                    if isinstance(app_id, str) and app_id:
                        return app_id
    except OSError:
        return None
    return None


def discover_new_event_log(
    event_log_dir: str | Path, before_names: set[str]
) -> tuple[str | None, Path | None]:
    """Recover (spark_app_id, log_path) for logs created during a crashed run."""
    if is_remote_uri(event_log_dir):
        return None, None

    log_dir = Path(event_log_dir)
    if not log_dir.is_dir():
        return None, None

    candidates = [
        path
        for path in log_dir.iterdir()
        if path.is_file() and path.name not in before_names
    ]
    if not candidates:
        return None, None

    # Prefer completed logs, then most recently modified.
    candidates.sort(
        key=lambda path: (path.name.endswith(".inprogress"), -path.stat().st_mtime)
    )
    chosen = candidates[0]
    app_id = _extract_app_id_from_log(chosen) or chosen.name.removesuffix(".inprogress")
    return app_id, chosen


def _new_stage_state(stage_id: int) -> dict:
    return {
        "stage_id": stage_id,
        "stage_name": "",
        "num_tasks": None,
        "submission_time": None,
        "completion_time": None,
        "min_launch": None,
        "max_finish": None,
        "task_events": 0,
        "shuffle_read_bytes": 0,
        "shuffle_write_bytes": 0,
        "disk_spill_bytes": 0,
        "durations": [],
    }


def parse_spark_event_log(
    log_path: str | Path,
    experiment_id: str,
    spark_app_id: str | None = None,
) -> tuple[dict[str, int | float], list[dict]]:
    """Parse a Spark 3.5 JSONL event log into summary metrics and stage rows.

    Malformed or truncated trailing lines (common on .inprogress logs after OOM
    or TIMEOUT) are skipped so partial metrics are still preserved.
    """
    stages: dict[int, dict] = {}
    all_durations: list[int] = []
    resolved_app_id = spark_app_id

    summary = dict(EMPTY_SPARK_METRICS)
    path = Path(log_path)

    with path.open("r", encoding="utf-8", errors="replace") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue

            event_type = event.get("Event")
            if event_type == "SparkListenerApplicationStart":
                if not resolved_app_id:
                    app_id = event.get("App ID")
                    if isinstance(app_id, str) and app_id:
                        resolved_app_id = app_id

            elif event_type in (
                "SparkListenerStageSubmitted",
                "SparkListenerStageCompleted",
            ):
                info = event.get("Stage Info") or {}
                raw_stage_id = info.get("Stage ID")
                if raw_stage_id is None:
                    continue
                stage_id = int(raw_stage_id)
                state = stages.setdefault(stage_id, _new_stage_state(stage_id))
                if info.get("Stage Name"):
                    state["stage_name"] = str(info["Stage Name"])
                if info.get("Number of Tasks") is not None:
                    state["num_tasks"] = int(info["Number of Tasks"])
                if info.get("Submission Time") is not None:
                    state["submission_time"] = int(info["Submission Time"])
                if info.get("Completion Time") is not None:
                    state["completion_time"] = int(info["Completion Time"])

            elif event_type == "SparkListenerTaskEnd":
                raw_stage_id = event.get("Stage ID")
                stage_state = None
                if raw_stage_id is not None:
                    stage_id = int(raw_stage_id)
                    stage_state = stages.setdefault(stage_id, _new_stage_state(stage_id))
                    stage_state["task_events"] += 1

                summary["task_count"] += 1
                task_info = event.get("Task Info") or {}
                reason = (event.get("Task End Reason") or {}).get("Reason")
                if bool(task_info.get("Failed")) or (
                    reason is not None and reason != "Success"
                ):
                    summary["failed_tasks"] += 1

                launch = task_info.get("Launch Time")
                finish = task_info.get("Finish Time")
                if (
                    isinstance(launch, (int, float))
                    and isinstance(finish, (int, float))
                    and launch > 0
                    and finish >= launch
                ):
                    launch_ms = int(launch)
                    finish_ms = int(finish)
                    duration_ms = finish_ms - launch_ms
                    all_durations.append(duration_ms)
                    if stage_state is not None:
                        stage_state["durations"].append(duration_ms)
                        if (
                            stage_state["min_launch"] is None
                            or launch_ms < stage_state["min_launch"]
                        ):
                            stage_state["min_launch"] = launch_ms
                        if (
                            stage_state["max_finish"] is None
                            or finish_ms > stage_state["max_finish"]
                        ):
                            stage_state["max_finish"] = finish_ms

                metrics = event.get("Task Metrics") or {}
                s_read = metrics.get("Shuffle Read Metrics") or {}
                remote_read = int(s_read.get("Remote Bytes Read") or 0)
                local_read = int(s_read.get("Local Bytes Read") or 0)
                read_total = remote_read + local_read

                s_write = metrics.get("Shuffle Write Metrics") or {}
                write_total = int(s_write.get("Shuffle Bytes Written") or 0)

                disk_spill = int(metrics.get("Disk Bytes Spilled") or 0)
                mem_spill = int(metrics.get("Memory Bytes Spilled") or 0)

                summary["shuffle_remote_read_bytes"] += remote_read
                summary["shuffle_read_bytes"] += read_total
                summary["shuffle_write_bytes"] += write_total
                summary["disk_spill_bytes"] += disk_spill
                summary["memory_spill_bytes"] += mem_spill

                if stage_state is not None:
                    stage_state["shuffle_read_bytes"] += read_total
                    stage_state["shuffle_write_bytes"] += write_total
                    stage_state["disk_spill_bytes"] += disk_spill

    summary["stage_count"] = len(stages)
    if all_durations:
        arr = np.asarray(all_durations, dtype=np.float64)
        summary["task_duration_min_ms"] = int(arr.min())
        summary["task_duration_median_ms"] = float(np.percentile(arr, 50))
        summary["task_duration_p95_ms"] = float(np.percentile(arr, 95))
        summary["task_duration_max_ms"] = int(arr.max())

    app_id_str = resolved_app_id or ""
    stage_rows: list[dict] = []
    for stage_id in sorted(stages):
        state = stages[stage_id]
        sub_t = state["submission_time"]
        comp_t = state["completion_time"]
        if sub_t is not None and comp_t is not None and comp_t >= sub_t:
            stage_duration_ms = int(comp_t - sub_t)
        elif (
            state["min_launch"] is not None
            and state["max_finish"] is not None
            and state["max_finish"] >= state["min_launch"]
        ):
            stage_duration_ms = int(state["max_finish"] - state["min_launch"])
        else:
            stage_duration_ms = 0

        if state["durations"]:
            s_arr = np.asarray(state["durations"], dtype=np.float64)
            median_ms = float(np.percentile(s_arr, 50))
            max_ms = int(s_arr.max())
        else:
            median_ms = 0.0
            max_ms = 0

        num_tasks = (
            state["num_tasks"]
            if state["num_tasks"] is not None
            else state["task_events"]
        )
        stage_rows.append(
            {
                "experiment_id": experiment_id,
                "spark_app_id": app_id_str,
                "stage_id": int(stage_id),
                "stage_name": state["stage_name"],
                "duration_ms": stage_duration_ms,
                "num_tasks": int(num_tasks),
                "shuffle_read_bytes": int(state["shuffle_read_bytes"]),
                "shuffle_write_bytes": int(state["shuffle_write_bytes"]),
                "disk_spill_bytes": int(state["disk_spill_bytes"]),
                "task_duration_median_ms": median_ms,
                "task_duration_max_ms": max_ms,
            }
        )

    return summary, stage_rows


def sample_process_tree_rss_mb(pid: int) -> float:
    """Return total RSS in MiB across pid and all recursive child processes."""
    total_bytes = 0
    try:
        root = psutil.Process(pid)
        processes = [root, *root.children(recursive=True)]
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return 0.0

    for proc in processes:
        try:
            total_bytes += proc.memory_info().rss
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return float(total_bytes) / (1024.0 * 1024.0)


def compute_throughputs(
    manifest: dict, total_kmers: int, execution_time_sec: float | None
) -> tuple[float, float, float]:
    """Return (bytes/sec, bases/sec, kmers/sec) over uncompressed input size."""
    if execution_time_sec is None or execution_time_sec <= 0:
        return 0.0, 0.0, 0.0

    return (
        float(manifest["total_uncompressed_bytes"]) / execution_time_sec,
        float(manifest["total_bases"]) / execution_time_sec,
        float(total_kmers) / execution_time_sec,
    )
