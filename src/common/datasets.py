"""Dataset manifest validation, serialization, and path resolution."""

import json
import os
from pathlib import Path

from src.common.paths import is_remote_uri, join_storage_path

_STR_FIELDS = ("dataset_id", "description")
_LIST_STR_FIELDS = ("run_ids", "sequence_paths")
_INT_FIELDS = (
    "total_compressed_bytes",
    "total_uncompressed_bytes",
    "total_reads",
    "total_bases",
)


def _is_non_negative_int(value: object) -> bool:
    # In Python bool is a subclass of int, so exclude it explicitly.
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def validate_dataset_manifest(manifest: dict) -> dict:
    """Validate required fields and basic types of a dataset manifest."""
    if not isinstance(manifest, dict):
        raise ValueError("Dataset manifest must be a dictionary.")

    required_keys = (*_STR_FIELDS, *_LIST_STR_FIELDS, *_INT_FIELDS)
    missing = [key for key in required_keys if key not in manifest]
    if missing:
        raise ValueError(f"Dataset manifest missing required keys: {missing}")

    for field in _STR_FIELDS:
        value = manifest[field]
        if not isinstance(value, str):
            raise ValueError(f"Manifest field '{field}' must be a string.")
    if not manifest["dataset_id"].strip():
        raise ValueError("Manifest field 'dataset_id' cannot be empty.")

    for field in _LIST_STR_FIELDS:
        value = manifest[field]
        if not isinstance(value, list) or not all(
            isinstance(item, str) and item.strip() for item in value
        ):
            raise ValueError(
                f"Manifest field '{field}' must be a list of non-empty strings."
            )

    for field in _INT_FIELDS:
        if not _is_non_negative_int(manifest[field]):
            raise ValueError(
                f"Manifest field '{field}' must be a non-negative integer."
            )

    return manifest


def load_dataset_manifest(path: str | Path) -> dict:
    """Load and validate a dataset manifest JSON file."""
    manifest_path = Path(path)
    with manifest_path.open("r", encoding="utf-8") as handle:
        manifest = json.load(handle)
    return validate_dataset_manifest(manifest)


def save_dataset_manifest(manifest: dict, path: str | Path) -> Path:
    """Validate and save a dataset manifest as formatted JSON."""
    validate_dataset_manifest(manifest)
    manifest_path = Path(path)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    with manifest_path.open("w", encoding="utf-8") as handle:
        json.dump(manifest, handle, indent=2)
        handle.write("\n")
    return manifest_path


def resolve_sequence_paths(manifest: dict, storage_root: str | Path) -> list[str]:
    """Resolve relative sequence_paths in a manifest against storage_root."""
    validate_dataset_manifest(manifest)
    resolved: list[str] = []
    for rel_or_abs in manifest["sequence_paths"]:
        if is_remote_uri(rel_or_abs) or os.path.isabs(rel_or_abs):
            resolved.append(rel_or_abs)
        else:
            resolved.append(join_storage_path(storage_root, rel_or_abs))
    return resolved
