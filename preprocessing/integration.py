"""Environmental sample metadata normalization and Parquet export."""

from collections.abc import Iterable
import json
import math
from pathlib import Path
import re

import pyarrow as pa
import pyarrow.parquet as pq

from src.common import paths
from src.common.schemas import get_schema

# Common ENA / Tara Oceans placeholders that represent missing environmental values.
_MISSING_VALUES: frozenset[str] = frozenset(
    {
        "",
        "na",
        "n/a",
        "null",
        "none",
        "nan",
        "not collected",
        "not applicable",
        "not provided",
        "missing",
        "unknown",
        "restricted access",
    }
)
_SEARCH_RADIUS_RE = re.compile(r"^\(search radius=[^)]*\)\s*", re.IGNORECASE)
_MRGID_RE = re.compile(r"\s*\(MRGID:[^)]*\)", re.IGNORECASE)


def _first_present(raw: dict, keys: tuple[str, ...]) -> object:
    """Return the first non-None value matching one of the candidate keys."""
    for key in keys:
        if key in raw and raw[key] is not None:
            return raw[key]
    return None


def _clean_str(value: object) -> str | None:
    """Strip string values and turn missing-value sentinels into None."""
    if value is None:
        return None
    text = str(value).strip()
    if text.lower() in _MISSING_VALUES:
        return None
    return text


def _clean_float(value: object) -> float | None:
    """Convert numeric values or numeric strings to finite float, else None."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        return number if math.isfinite(number) else None

    text = _clean_str(value)
    if text is None:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    return number if math.isfinite(number) else None


def _clean_ocean(value: object) -> str | None:
    """Normalize ENA marine region labels into a concise ocean/sea name.

    For verbose Tara Oceans values like
    '(search radius=5 degree) Marine Ecoregion:Adriatic Sea (MRGID:3314), ...',
    keeps the first named region without MRGID annotations.
    """
    text = _clean_str(value)
    if text is None:
        return None
    text = text.strip('"').strip()
    text = _clean_str(text)
    if text is None:
        return None

    if "(mrgid:" in text.lower() or text.lower().startswith("(search radius=") or ":" in text:
        cleaned = _SEARCH_RADIUS_RE.sub("", text)
        first_region = cleaned.split(",", 1)[0].strip()
        if ":" in first_region:
            first_region = first_region.split(":", 1)[1].strip()
        first_region = _MRGID_RE.sub("", first_region).strip()
        return _clean_str(first_region)
    return text


def normalize_sample_record(raw: dict) -> dict:
    """Normalize one flat ENA/fixture sample dict to the shared 'samples' schema."""
    if not isinstance(raw, dict):
        raise ValueError("Each sample metadata entry must be a dictionary.")

    sample_id = _clean_str(_first_present(raw, ("sample_id", "sample_accession")))
    if not sample_id:
        raise ValueError("Sample metadata entry is missing a non-empty 'sample_id'.")

    return {
        "sample_id": sample_id,
        "ocean": _clean_ocean(
            _first_present(raw, ("ocean", "marine_region", "geographic_location"))
        ),
        "latitude": _clean_float(_first_present(raw, ("latitude", "lat"))),
        "longitude": _clean_float(_first_present(raw, ("longitude", "lon"))),
        "depth": _clean_float(_first_present(raw, ("depth",))),
        "temperature": _clean_float(_first_present(raw, ("temperature",))),
        "collection_date": _clean_str(_first_present(raw, ("collection_date",))),
    }


def _empty_sample_row(sample_id: str) -> dict:
    """Build a placeholder row with null environmental fields for an unmatched sample."""
    return {
        "sample_id": sample_id,
        "ocean": None,
        "latitude": None,
        "longitude": None,
        "depth": None,
        "temperature": None,
        "collection_date": None,
    }


def load_and_reconcile_samples(
    samples_json_path: str | Path,
    required_sample_ids: Iterable[str] | None = None,
) -> list[dict]:
    """Load ena_samples.json, normalize records, and ensure required sample_ids exist.

    Any sample_id referenced by processed runs but absent from ena_samples.json gets
    a row with null environmental fields so downstream joins never drop samples silently.
    """
    path = Path(samples_json_path)
    by_sample_id: dict[str, dict] = {}

    if path.is_file():
        with path.open("r", encoding="utf-8") as handle:
            raw_records = json.load(handle)
        if not isinstance(raw_records, list):
            raise ValueError(f"Expected a JSON list of sample dicts in '{path}'.")

        for raw in raw_records:
            normalized = normalize_sample_record(raw)
            by_sample_id[normalized["sample_id"]] = normalized
    elif required_sample_ids is None:
        raise FileNotFoundError(f"Samples metadata file not found: {path}")

    for sample_id in required_sample_ids or ():
        if sample_id not in by_sample_id:
            by_sample_id[sample_id] = _empty_sample_row(sample_id)

    return list(by_sample_id.values())


def write_samples_table(sample_rows: list[dict], output_dir: str | Path) -> Path:
    """Write normalized sample rows to <output_dir>/samples.parquet."""
    paths.ensure_local_dir(output_dir)
    schema = get_schema("samples")
    columns = {
        field.name: [row[field.name] for row in sample_rows] for field in schema
    }
    table = pa.table(columns, schema=schema)
    out_path = Path(paths.join_storage_path(output_dir, "samples.parquet"))
    pq.write_table(table, out_path)
    return out_path
