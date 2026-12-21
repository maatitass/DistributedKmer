"""Storage path builders compatible with local folders and remote URIs."""

from pathlib import Path


def is_remote_uri(path: str | Path) -> bool:
    """Return True when path uses a URI scheme such as abfss:// or file://."""
    return "://" in str(path)


def join_storage_path(storage_root: str | Path, *parts: str) -> str:
    """Join path segments with '/' without breaking URI prefixes."""
    root_text = str(storage_root)
    if root_text == "/":
        base = "/"
    else:
        base = root_text.rstrip("/")

    cleaned_parts = [part.strip("/") for part in parts if part and part.strip("/")]
    if not cleaned_parts:
        return base
    if base == "/":
        return "/" + "/".join(cleaned_parts)
    return base + "/" + "/".join(cleaned_parts)


def ensure_local_dir(path: str | Path) -> Path | None:
    """Create a local directory if needed; skip remote URIs."""
    if is_remote_uri(path):
        return None
    directory = Path(path)
    directory.mkdir(parents=True, exist_ok=True)
    return directory


# --- Raw layer ---

def raw_sequences_dir(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "raw", "sequences")


def raw_metadata_dir(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "raw", "metadata")


def ena_runs_path(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "raw", "metadata", "ena_runs.tsv")


def ena_samples_path(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "raw", "metadata", "ena_samples.json")


def ingestion_manifest_path(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "raw", "manifests", "ingestion_manifest.json")


# --- Processed layer ---

def processed_samples_dir(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "processed", "samples")


def processed_runs_dir(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "processed", "runs")


def processed_sequences_dir(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "processed", "sequences")


def run_sequences_dir(storage_root: str | Path, run_id: str) -> str:
    return join_storage_path(storage_root, "processed", "sequences", f"run_id={run_id}")


def quality_reports_dir(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "processed", "quality_reports")


def dataset_manifest_path(storage_root: str | Path, dataset_id: str) -> str:
    return join_storage_path(storage_root, "processed", "datasets", f"{dataset_id}.json")


# --- Results layer ---

def kmer_counts_dir(
    storage_root: str | Path, dataset_id: str, k: int, engine: str
) -> str:
    return join_storage_path(
        storage_root,
        "results",
        "kmer_counts",
        f"dataset_id={dataset_id}",
        f"k={k}",
        f"engine={engine}",
    )


def sample_counts_dir(
    storage_root: str | Path, dataset_id: str, k: int, sample_id: str
) -> str:
    return join_storage_path(
        storage_root,
        "results",
        "sample_counts",
        f"dataset_id={dataset_id}",
        f"k={k}",
        f"sample_id={sample_id}",
    )


def genomic_statistics_dir(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "results", "genomic_statistics")


def sample_summary_path(storage_root: str | Path) -> str:
    return join_storage_path(
        storage_root, "results", "genomic_statistics", "sample_summary.parquet"
    )


def kmer_spectrum_path(storage_root: str | Path) -> str:
    return join_storage_path(
        storage_root, "results", "genomic_statistics", "kmer_spectrum.parquet"
    )


def benchmarks_dir(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "results", "benchmarks")


def experiments_path(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "results", "benchmarks", "experiments.parquet")


def stages_path(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "results", "benchmarks", "stages.parquet")


def spark_event_logs_dir(storage_root: str | Path) -> str:
    return join_storage_path(storage_root, "results", "spark_event_logs")
