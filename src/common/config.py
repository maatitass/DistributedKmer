"""Configuration loader with environment variable overrides."""

from pathlib import Path
import os

import yaml

DEFAULT_CONFIG_PATH = "configs/local.yaml"
REPO_ROOT = Path(__file__).resolve().parents[2]


def _resolve_config_path(config_path: str | Path | None) -> Path:
    """Resolve config path from explicit argument, KMER_CONFIG, or default."""
    raw_path = config_path or os.environ.get("KMER_CONFIG") or DEFAULT_CONFIG_PATH
    path = Path(raw_path)

    # Allow running scripts from a subdirectory when using the default relative path.
    if not path.is_absolute() and not path.exists():
        repo_candidate = REPO_ROOT / path
        if repo_candidate.exists():
            return repo_candidate
    return path


def load_config(config_path: str | Path | None = None) -> dict:
    """Load YAML configuration and apply KMER_STORAGE_ROOT override if set."""
    resolved_path = _resolve_config_path(config_path)
    if not resolved_path.is_file():
        raise FileNotFoundError(f"Configuration file not found: {resolved_path}")

    with resolved_path.open("r", encoding="utf-8") as handle:
        config = yaml.safe_load(handle)

    if not isinstance(config, dict):
        raise ValueError(
            f"Configuration file must contain a YAML mapping: {resolved_path}"
        )

    storage_root_override = os.environ.get("KMER_STORAGE_ROOT", "").strip()
    if storage_root_override:
        config["storage_root"] = storage_root_override

    storage_root = config.get("storage_root")
    if not isinstance(storage_root, str) or not storage_root.strip():
        raise ValueError(
            f"Configuration must define a non-empty 'storage_root': {resolved_path}"
        )

    return config
