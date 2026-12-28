"""File transfer, MD5 verification, and incremental manifest helpers for ingestion.

Stage Cloud (Azure) extends or replaces `transfer_file` without modifying ENA logic.
"""

from __future__ import annotations

from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import time
import zlib

import requests

from src.common.paths import (
    ensure_local_dir,
    ingestion_manifest_path,
    join_storage_path,
)

MANIFEST_VERSION = 1


def normalize_download_url(source_url: str) -> str:
    """Convert ENA FTP or schemeless URLs to HTTPS for reliable HTTP streaming."""
    url = source_url.strip()
    if url.startswith("ftp://"):
        return "https://" + url.removeprefix("ftp://")
    if "://" not in url:
        return "https://" + url.lstrip("/")
    return url


def compute_md5(path: str | Path, chunk_size: int = 65536) -> str:
    """Compute hexadecimal MD5 checksum of a local file."""
    digest = hashlib.md5()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _download_full(
    url: str,
    part_path: Path,
    *,
    timeout: int,
    chunk_size: int,
    session: requests.Session,
) -> tuple[int, str]:
    """Stream full remote file to part_path and return (byte_size, md5_hex)."""
    digest = hashlib.md5()
    total_bytes = 0
    with session.get(url, stream=True, timeout=timeout) as response:
        response.raise_for_status()
        with part_path.open("wb") as out_handle:
            for chunk in response.iter_content(chunk_size=chunk_size):
                if not chunk:
                    continue
                out_handle.write(chunk)
                digest.update(chunk)
                total_bytes += len(chunk)
    return total_bytes, digest.hexdigest()


def _download_truncated_fastq_gz(
    url: str,
    part_path: Path,
    max_reads: int,
    *,
    timeout: int,
    chunk_size: int,
    session: requests.Session,
) -> tuple[int, str, int]:
    """Stream only the first max_reads FASTQ records from a remote .fastq.gz archive."""
    if max_reads <= 0:
        raise ValueError(f"max_reads must be a positive integer, got {max_reads!r}")

    target_lines = max_reads * 4
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    line_buffer = b""
    lines_written = 0

    with session.get(url, stream=True, timeout=timeout) as response:
        response.raise_for_status()
        with gzip.open(part_path, "wb") as gz_out:
            for chunk in response.iter_content(chunk_size=chunk_size):
                if not chunk:
                    continue
                pending = chunk
                while pending and lines_written < target_lines:
                    data = decompressor.decompress(pending)
                    if decompressor.eof:
                        # Reset decompressor so multi-member / BGZF gzip streams continue cleanly.
                        pending = decompressor.unused_data
                        decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
                    else:
                        pending = b""

                    if not data:
                        continue
                    line_buffer += data
                    while lines_written < target_lines:
                        nl_idx = line_buffer.find(b"\n")
                        if nl_idx == -1:
                            break
                        gz_out.write(line_buffer[: nl_idx + 1])
                        line_buffer = line_buffer[nl_idx + 1 :]
                        lines_written += 1

                if lines_written >= target_lines:
                    break

            # Flush trailing line if the remote file ended before max_reads without a final newline.
            if lines_written < target_lines:
                tail = line_buffer + decompressor.flush()
                if tail:
                    for raw_line in tail.splitlines(keepends=True):
                        if lines_written >= target_lines:
                            break
                        if not raw_line.endswith(b"\n"):
                            raw_line += b"\n"
                        gz_out.write(raw_line)
                        lines_written += 1

    actual_reads = lines_written // 4
    file_size = part_path.stat().st_size
    md5_actual = compute_md5(part_path, chunk_size=chunk_size)
    return file_size, md5_actual, actual_reads


def _download_once(
    download_url: str,
    source_url: str,
    part_path: Path,
    expected_md5: str | None,
    max_reads: int | None,
    *,
    timeout: int,
    chunk_size: int,
    session: requests.Session,
) -> dict:
    """Execute one full or truncated transfer attempt into part_path."""
    if max_reads is None:
        file_size, md5_actual = _download_full(
            download_url,
            part_path,
            timeout=timeout,
            chunk_size=chunk_size,
            session=session,
        )
        if expected_md5 and md5_actual != expected_md5:
            raise ValueError(
                f"MD5 mismatch for {source_url}: "
                f"expected {expected_md5}, got {md5_actual}"
            )
        return {
            "file_size_bytes": file_size,
            "md5_actual": md5_actual,
            "md5_verified": bool(expected_md5),
            "truncated_reads": None,
        }

    file_size, md5_actual, truncated_reads = _download_truncated_fastq_gz(
        download_url,
        part_path,
        max_reads,
        timeout=timeout,
        chunk_size=chunk_size,
        session=session,
    )
    return {
        "file_size_bytes": file_size,
        "md5_actual": md5_actual,
        "md5_verified": False,
        "truncated_reads": truncated_reads,
    }


def transfer_file(
    source_url: str,
    dest_path: str | Path,
    expected_md5: str | None = None,
    max_reads: int | None = None,
    *,
    timeout: int = 60,
    max_retries: int = 3,
    chunk_size: int = 65536,
    session: requests.Session | None = None,
) -> dict:
    """Download a remote FASTQ.gz file locally with atomic write, retry, and MD5 check.

    When `max_reads` is set, streams only the first `max_reads` FASTQ records into a
    valid local `.fastq.gz` (for lightweight local dev slices). In truncated mode,
    full-archive MD5 cannot match so `md5_verified` is False and `truncated_reads`
    records the number of reads saved.
    """
    if max_retries < 1:
        raise ValueError(f"max_retries must be >= 1, got {max_retries!r}")

    target = Path(dest_path)
    ensure_local_dir(target.parent)
    part_path = target.with_name(target.name + ".part")
    download_url = normalize_download_url(source_url)
    # EBI/ENA mirrors sometimes close port 443 while serving port 80; allow HTTP fallback
    # only for FTP/schemeless source URLs (never downgrade an explicit https:// URL).
    fallback_url = (
        "http://" + download_url.removeprefix("https://")
        if download_url.startswith("https://") and not source_url.strip().startswith("https://")
        else None
    )
    expected_clean = expected_md5.strip().lower() if expected_md5 else None

    own_session = session is None
    http = session or requests.Session()
    last_error: Exception | None = None

    try:
        for attempt in range(1, max_retries + 1):
            try:
                try:
                    result = _download_once(
                        download_url,
                        source_url,
                        part_path,
                        expected_clean,
                        max_reads,
                        timeout=timeout,
                        chunk_size=chunk_size,
                        session=http,
                    )
                except requests.ConnectionError:
                    if not fallback_url or download_url == fallback_url:
                        raise
                    if part_path.exists():
                        part_path.unlink()
                    download_url = fallback_url
                    result = _download_once(
                        download_url,
                        source_url,
                        part_path,
                        expected_clean,
                        max_reads,
                        timeout=timeout,
                        chunk_size=chunk_size,
                        session=http,
                    )

                part_path.replace(target)
                return result
            except (requests.RequestException, ValueError, zlib.error, OSError) as exc:
                last_error = exc
                if part_path.exists():
                    part_path.unlink()
                if attempt < max_retries:
                    # Short linear backoff to recover from transient ENA/network glitches.
                    time.sleep(min(attempt, 3))
    finally:
        if own_session:
            http.close()

    raise RuntimeError(
        f"Failed to transfer {source_url} after {max_retries} attempt(s): {last_error}"
    ) from last_error


def utc_now_iso() -> str:
    """Return current UTC timestamp formatted as ISO-8601 with trailing Z."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_ingestion_manifest(storage_root: str | Path) -> dict:
    """Load raw/manifests/ingestion_manifest.json or return an empty v1 manifest."""
    path = Path(ingestion_manifest_path(storage_root))
    if not path.is_file():
        return {"version": MANIFEST_VERSION, "runs": []}

    with path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)

    if not isinstance(data, dict) or not isinstance(data.get("runs"), list):
        raise ValueError(f"Invalid ingestion manifest structure: {path}")
    return data


def save_ingestion_manifest(manifest: dict, storage_root: str | Path) -> str:
    """Atomically save ingestion_manifest.json under raw/manifests/."""
    path = Path(ingestion_manifest_path(storage_root))
    ensure_local_dir(path.parent)
    tmp_path = path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    tmp_path.replace(path)
    return str(path)


def is_already_ingested(
    manifest: dict,
    storage_root: str | Path,
    local_rel_path: str,
    *,
    expected_md5: str | None = None,
    max_reads: int | None = None,
) -> dict | None:
    """Return existing manifest entry when file is already present and valid on disk."""
    expected_clean = expected_md5.strip().lower() if expected_md5 else None
    local_file = Path(join_storage_path(storage_root, local_rel_path))
    if not local_file.is_file() or local_file.stat().st_size == 0:
        return None

    for entry in manifest.get("runs", []):
        if entry.get("local_rel_path") != local_rel_path:
            continue
        if local_file.stat().st_size != entry.get("file_size_bytes"):
            return None

        entry_truncated = entry.get("truncated_reads")
        # Full verified file satisfies both full and truncated requests.
        if entry_truncated is None and entry.get("md5_verified") is True:
            entry_md5 = (entry.get("md5_expected") or "").strip().lower()
            if expected_clean and entry_md5 and entry_md5 != expected_clean:
                return None
            return entry

        # Truncated request reuses an existing slice of the exact same read count.
        if max_reads is not None and entry_truncated == max_reads:
            return entry

    return None


def upsert_manifest_entry(manifest: dict, entry: dict) -> dict:
    """Insert or replace a manifest run entry keyed by local_rel_path."""
    runs = manifest.setdefault("runs", [])
    rel_path = entry["local_rel_path"]
    for idx, existing in enumerate(runs):
        if existing.get("local_rel_path") == rel_path:
            runs[idx] = entry
            return manifest
    runs.append(entry)
    return manifest
