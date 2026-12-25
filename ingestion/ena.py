"""ENA Portal API client and incremental Tara Oceans FASTQ ingestion pipeline.

CLI example (micro-dev slice):
    uv run python -m ingestion.ena --projects PRJEB1787 --max-runs 2 --max-reads 2000
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
import csv
import io
from pathlib import Path
from typing import Any

import requests

from ingestion.metadata import fetch_sample_metadata, save_sample_metadata
from ingestion.storage import (
    is_already_ingested,
    load_ingestion_manifest,
    save_ingestion_manifest,
    transfer_file,
    upsert_manifest_entry,
    utc_now_iso,
)
from src.common.config import load_config
from src.common.paths import (
    ena_runs_path,
    ensure_local_dir,
    join_storage_path,
)

ENA_FILEREPORT_URL = "https://www.ebi.ac.uk/ena/portal/api/filereport"
DEFAULT_PROJECTS = ("PRJEB402", "PRJEB1787")
DEFAULT_RUN_FIELDS = (
    "run_accession",
    "sample_accession",
    "study_accession",
    "fastq_ftp",
    "fastq_bytes",
    "fastq_md5",
    "read_count",
    "base_count",
    "library_strategy",
    "library_layout",
    "scientific_name",
)


def fetch_project_runs(
    project_accession: str,
    *,
    fields: tuple[str, ...] = DEFAULT_RUN_FIELDS,
    limit: int | None = None,
    timeout: int = 60,
    session: requests.Session | None = None,
) -> list[dict[str, str]]:
    """Fetch read_run records with non-empty fastq_ftp from ENA Portal filereport API."""
    params: dict[str, Any] = {
        "accession": project_accession,
        "result": "read_run",
        "fields": ",".join(fields),
        "format": "tsv",
    }
    if limit is not None:
        if limit <= 0:
            raise ValueError(f"limit must be positive, got {limit!r}")
        params["limit"] = limit

    own_session = session is None
    http = session or requests.Session()
    try:
        response = http.get(ENA_FILEREPORT_URL, params=params, timeout=timeout)
        response.raise_for_status()
    finally:
        if own_session:
            http.close()

    text = response.text.strip()
    if not text:
        return []

    reader = csv.DictReader(io.StringIO(text), delimiter="\t")
    runs: list[dict[str, str]] = []
    for row in reader:
        if not row.get("run_accession") or not (row.get("fastq_ftp") or "").strip():
            continue
        runs.append({k: (v or "").strip() for k, v in row.items() if k is not None})
    return runs


def save_runs_tsv(runs: list[dict[str, str]], storage_root: str | Path) -> str:
    """Merge (by run_accession) and save ENA run records to raw/metadata/ena_runs.tsv."""
    target = Path(ena_runs_path(storage_root))
    ensure_local_dir(target.parent)

    merged: dict[str, dict[str, str]] = {}
    fieldnames: list[str] = list(DEFAULT_RUN_FIELDS)

    if target.is_file():
        with target.open("r", encoding="utf-8", newline="") as handle:
            existing_reader = csv.DictReader(handle, delimiter="\t")
            for name in existing_reader.fieldnames or []:
                if name not in fieldnames:
                    fieldnames.append(name)
            for row in existing_reader:
                acc = (row.get("run_accession") or "").strip()
                if acc:
                    merged[acc] = row

    for run in runs:
        acc = (run.get("run_accession") or "").strip()
        if not acc:
            continue
        for key in run:
            if key not in fieldnames:
                fieldnames.append(key)
        merged[acc] = run

    with target.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, delimiter="\t", extrasaction="ignore")
        writer.writeheader()
        for acc in sorted(merged):
            writer.writerow(merged[acc])

    return str(target)


def _split_ena_list(raw_value: str | None) -> list[str]:
    if not raw_value:
        return []
    return [part.strip() for part in raw_value.split(";") if part.strip()]


def expand_run_files(run: dict[str, str]) -> list[dict[str, Any]]:
    """Expand a single-end or paired-end ENA run row into per-file download specs."""
    run_id = (run.get("run_accession") or "").strip()
    sample_id = (run.get("sample_accession") or "").strip()
    if not run_id:
        raise ValueError(f"Run record missing run_accession: {run!r}")

    ftp_urls = _split_ena_list(run.get("fastq_ftp"))
    if not ftp_urls:
        return []

    md5s = _split_ena_list(run.get("fastq_md5"))
    sizes = _split_ena_list(run.get("fastq_bytes"))

    if md5s and len(md5s) != len(ftp_urls):
        raise ValueError(
            f"Run {run_id}: fastq_md5 count ({len(md5s)}) != fastq_ftp count ({len(ftp_urls)})"
        )
    if sizes and len(sizes) != len(ftp_urls):
        raise ValueError(
            f"Run {run_id}: fastq_bytes count ({len(sizes)}) != fastq_ftp count ({len(ftp_urls)})"
        )

    specs: list[dict[str, Any]] = []
    for idx, raw_url in enumerate(ftp_urls):
        source_url = raw_url if "://" in raw_url else f"ftp://{raw_url.lstrip('/')}"
        filename = raw_url.rstrip("/").rsplit("/", 1)[-1]
        if not filename.endswith(".fastq.gz") and not filename.endswith(".fq.gz"):
            suffix = f"_{idx + 1}" if len(ftp_urls) > 1 else ""
            filename = f"{run_id}{suffix}.fastq.gz"

        expected_bytes = int(sizes[idx]) if sizes else None
        expected_md5 = md5s[idx].lower() if md5s else None

        specs.append(
            {
                "run_id": run_id,
                "sample_id": sample_id,
                "source_url": source_url,
                "filename": filename,
                "local_rel_path": f"raw/sequences/{filename}",
                "expected_bytes": expected_bytes,
                "expected_md5": expected_md5,
            }
        )
    return specs


def _run_total_bytes(run: dict[str, str]) -> int:
    sizes = _split_ena_list(run.get("fastq_bytes"))
    if not sizes:
        return 0
    return sum(int(s) for s in sizes)


def select_runs(
    runs: list[dict[str, str]],
    *,
    run_ids: list[str] | None = None,
    max_runs: int = 2,
    max_file_bytes: int | None = None,
) -> list[dict[str, str]]:
    """Select explicit run_ids or the smallest available runs up to max_runs."""
    if run_ids:
        wanted = {rid.strip() for rid in run_ids if rid.strip()}
        selected = [r for r in runs if r.get("run_accession") in wanted]
        if not selected:
            raise ValueError(f"None of requested run_ids found in ENA results: {sorted(wanted)}")
        return selected

    candidates = [r for r in runs if _split_ena_list(r.get("fastq_ftp"))]
    if max_file_bytes is not None:
        candidates = [
            r for r in candidates
            if 0 < _run_total_bytes(r) <= max_file_bytes
        ]

    # Prefer runs with known positive size sorted smallest-first for fast local dev setup.
    candidates.sort(key=lambda r: (_run_total_bytes(r) == 0, _run_total_bytes(r), r["run_accession"]))
    return candidates[:max_runs]


def ingest_from_ena(
    storage_root: str | Path | None = None,
    *,
    config_path: str | Path | None = None,
    projects: tuple[str, ...] | list[str] = DEFAULT_PROJECTS,
    run_ids: list[str] | None = None,
    max_runs: int = 2,
    max_reads: int | None = None,
    max_file_bytes: int | None = None,
    query_limit: int | None = 200,
    timeout: int = 60,
    max_retries: int = 3,
    transfer_fn: Callable[..., dict] = transfer_file,
    session: requests.Session | None = None,
) -> dict[str, Any]:
    """Run incremental ENA discovery, metadata download, and FASTQ.gz transfer."""
    root = str(storage_root) if storage_root is not None else load_config(config_path)["storage_root"]

    own_session = session is None
    http = session or requests.Session()
    try:
        all_runs_by_id: dict[str, dict[str, str]] = {}
        wanted_ids = {rid.strip() for rid in (run_ids or []) if rid.strip()}
        for project in projects:
            fetched = fetch_project_runs(
                project,
                limit=query_limit,
                timeout=timeout,
                session=http,
            )
            for run in fetched:
                all_runs_by_id[run["run_accession"]] = run
            if wanted_ids and wanted_ids.issubset(all_runs_by_id):
                break

        all_runs = list(all_runs_by_id.values())
        selected = select_runs(
            all_runs,
            run_ids=run_ids,
            max_runs=max_runs,
            max_file_bytes=max_file_bytes,
        )
        runs_tsv_file = save_runs_tsv(selected, root)

        sample_ids = [r["sample_accession"] for r in selected if r.get("sample_accession")]
        samples = fetch_sample_metadata(sample_ids, timeout=timeout, session=http)
        samples_json_file = save_sample_metadata(samples, root)

        manifest = load_ingestion_manifest(root)
        files_downloaded = 0
        files_skipped = 0

        for run in selected:
            for spec in expand_run_files(run):
                existing = is_already_ingested(
                    manifest,
                    root,
                    spec["local_rel_path"],
                    expected_md5=spec["expected_md5"],
                    max_reads=max_reads,
                )
                if existing is not None:
                    files_skipped += 1
                    continue

                dest_path = join_storage_path(root, spec["local_rel_path"])
                result = transfer_fn(
                    spec["source_url"],
                    dest_path,
                    expected_md5=spec["expected_md5"],
                    max_reads=max_reads,
                    timeout=timeout,
                    max_retries=max_retries,
                    session=http,
                )

                entry = {
                    "run_id": spec["run_id"],
                    "sample_id": spec["sample_id"],
                    "source_url": spec["source_url"],
                    "local_rel_path": spec["local_rel_path"],
                    "file_size_bytes": result["file_size_bytes"],
                    "md5_expected": spec["expected_md5"],
                    "md5_verified": result["md5_verified"],
                    "truncated_reads": result["truncated_reads"],
                    "downloaded_at": utc_now_iso(),
                }
                upsert_manifest_entry(manifest, entry)
                # Persist manifest after each file so interrupted runs resume cleanly.
                save_ingestion_manifest(manifest, root)
                files_downloaded += 1

        manifest_file = save_ingestion_manifest(manifest, root)
    finally:
        if own_session:
            http.close()

    return {
        "storage_root": root,
        "runs_selected": [r["run_accession"] for r in selected],
        "files_downloaded": files_downloaded,
        "files_skipped": files_skipped,
        "runs_tsv_path": runs_tsv_file,
        "samples_json_path": samples_json_file,
        "manifest_path": manifest_file,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest Tara Oceans FASTQ.gz and metadata from ENA.")
    parser.add_argument("--config", default=None, help="Path to YAML config file.")
    parser.add_argument("--storage-root", default=None, help="Override storage_root directory.")
    parser.add_argument(
        "--projects",
        nargs="+",
        default=list(DEFAULT_PROJECTS),
        help="ENA study accessions (default: PRJEB402 PRJEB1787).",
    )
    parser.add_argument("--run-ids", nargs="+", default=None, help="Specific ENA run accessions.")
    parser.add_argument("--max-runs", type=int, default=2, help="Number of smallest runs to ingest.")
    parser.add_argument(
        "--max-reads",
        type=int,
        default=None,
        help="Optional read cap per FASTQ.gz for fast local dev slices.",
    )
    parser.add_argument(
        "--max-file-bytes",
        type=int,
        default=None,
        help="Optional upper bound on total compressed bytes per run.",
    )
    parser.add_argument(
        "--query-limit",
        type=int,
        default=200,
        help="Max run rows requested per ENA project query.",
    )
    args = parser.parse_args(argv)

    summary = ingest_from_ena(
        storage_root=args.storage_root,
        config_path=args.config,
        projects=args.projects,
        run_ids=args.run_ids,
        max_runs=args.max_runs,
        max_reads=args.max_reads,
        max_file_bytes=args.max_file_bytes,
        query_limit=args.query_limit,
    )
    print(
        f"Ingestion complete: runs={summary['runs_selected']} "
        f"downloaded={summary['files_downloaded']} skipped={summary['files_skipped']} "
        f"manifest={summary['manifest_path']}"
    )


if __name__ == "__main__":
    main()
