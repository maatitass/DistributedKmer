"""ENA sample environmental metadata fetcher and normalizer."""

from __future__ import annotations

import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET

import requests

from src.common.paths import ena_samples_path, ensure_local_dir

ENA_PORTAL_SEARCH_URL = "https://www.ebi.ac.uk/ena/portal/api/search"
ENA_BROWSER_XML_URL = "https://www.ebi.ac.uk/ena/browser/api/xml"

# Standard ENA Portal API fields covering Tara Oceans environmental attributes.
DEFAULT_SAMPLE_FIELDS = (
    "sample_accession",
    "secondary_sample_accession",
    "collection_date",
    "lat",
    "lon",
    "depth",
    "temperature",
    "marine_region",
    "location",
    "country",
    "environment_biome",
    "environment_feature",
    "environment_material",
    "scientific_name",
    "description",
)

_MISSING_TOKENS = {
    "",
    "na",
    "n/a",
    "none",
    "null",
    "missing",
    "not collected",
    "not applicable",
    "not provided",
    "unknown",
    "restricted access",
}
_FLOAT_RE = re.compile(r"[-+]?\d+(?:\.\d+)?")


def _clean_text(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if text.lower() in _MISSING_TOKENS:
        return None
    return text


def _parse_float(value: object) -> float | None:
    text = _clean_text(value)
    if text is None:
        return None
    match = _FLOAT_RE.search(text)
    if not match:
        return None
    return float(match.group(0))


def normalize_sample_record(raw: dict, fallback_sample_id: str | None = None) -> dict:
    """Normalize an ENA sample API record into the shared raw sample schema."""
    sample_id = (
        _clean_text(raw.get("sample_accession"))
        or _clean_text(raw.get("secondary_sample_accession"))
        or _clean_text(fallback_sample_id)
    )
    if not sample_id:
        raise ValueError(f"Sample record missing sample_accession: {raw!r}")

    # Only use named geographic/marine regions; ENA 'location' holds lat/lon
    # coordinates and 'environment_feature' holds water-layer descriptors.
    ocean = _clean_text(raw.get("marine_region")) or _clean_text(raw.get("country"))

    return {
        "sample_id": sample_id,
        "ocean": ocean.strip('"') if ocean else None,
        "latitude": _parse_float(raw.get("lat")),
        "longitude": _parse_float(raw.get("lon")),
        "depth": _parse_float(raw.get("depth")),
        "temperature": _parse_float(raw.get("temperature")),
        "collection_date": _clean_text(raw.get("collection_date")),
        "scientific_name": _clean_text(raw.get("scientific_name")),
        "environment_biome": _clean_text(raw.get("environment_biome")),
        "environment_material": _clean_text(raw.get("environment_material")),
    }


def _enrich_from_ena_xml(
    records: list[dict],
    *,
    batch_size: int,
    timeout: int,
    session: requests.Session,
) -> None:
    """Fill missing Tara Oceans temperature/collection_date/ocean from ENA Browser XML."""
    missing = [
        rec for rec in records
        if rec["temperature"] is None or rec["collection_date"] is None or rec["ocean"] is None
    ]
    if not missing:
        return

    by_id = {rec["sample_id"]: rec for rec in missing}
    ids = list(by_id)
    for start in range(0, len(ids), batch_size):
        batch = ids[start : start + batch_size]
        url = f"{ENA_BROWSER_XML_URL}/{','.join(batch)}"
        try:
            response = session.get(url, timeout=timeout)
            response.raise_for_status()
            if not response.text.strip().startswith("<"):
                continue
            root = ET.fromstring(response.text)
        except (requests.RequestException, ET.ParseError):
            continue

        for sample_el in root.findall(".//SAMPLE"):
            candidate_ids = [
                _clean_text(sample_el.attrib.get("accession")),
                _clean_text(sample_el.findtext("./IDENTIFIERS/PRIMARY_ID")),
                _clean_text(sample_el.findtext("./IDENTIFIERS/SECONDARY_ID")),
                *[
                    _clean_text(ext.text)
                    for ext in sample_el.findall("./IDENTIFIERS/EXTERNAL_ID")
                ],
            ]
            matched_id = next((cid for cid in candidate_ids if cid and cid in by_id), None)
            if matched_id is None:
                continue
            rec = by_id[matched_id]
            attrs = {
                (a.findtext("TAG") or "").strip().lower(): _clean_text(a.findtext("VALUE"))
                for a in sample_el.findall(".//SAMPLE_ATTRIBUTE")
            }
            if rec["temperature"] is None:
                rec["temperature"] = _parse_float(attrs.get("temperature"))
            if rec["collection_date"] is None:
                raw_date = attrs.get("event date/time start") or attrs.get("collection date")
                rec["collection_date"] = raw_date[:10] if raw_date else None
            if rec["ocean"] is None:
                raw_region = attrs.get("marine region") or attrs.get("geographic location (region and locality)")
                rec["ocean"] = raw_region.strip('"') if raw_region else None
            if rec["depth"] is None:
                rec["depth"] = _parse_float(attrs.get("depth"))
            if rec["latitude"] is None:
                rec["latitude"] = _parse_float(attrs.get("latitude start"))
            if rec["longitude"] is None:
                rec["longitude"] = _parse_float(attrs.get("longitude start"))


def fetch_sample_metadata(
    sample_ids: list[str],
    *,
    fields: tuple[str, ...] = DEFAULT_SAMPLE_FIELDS,
    batch_size: int = 50,
    timeout: int = 60,
    session: requests.Session | None = None,
) -> list[dict]:
    """Fetch environmental metadata from ENA Portal API for a list of sample accessions.

    Missing samples or missing attributes are preserved with None values rather than failing.
    """
    unique_ids = list(dict.fromkeys(sid.strip() for sid in sample_ids if sid and sid.strip()))
    if not unique_ids:
        return []

    own_session = session is None
    http = session or requests.Session()
    by_id: dict[str, dict] = {}

    try:
        for start in range(0, len(unique_ids), batch_size):
            batch = unique_ids[start : start + batch_size]
            query = " OR ".join(
                f'(sample_accession="{sid}" OR secondary_sample_accession="{sid}")'
                for sid in batch
            )
            params = {
                "result": "sample",
                "query": query,
                "fields": ",".join(fields),
                "format": "json",
            }
            response = http.get(ENA_PORTAL_SEARCH_URL, params=params, timeout=timeout)
            response.raise_for_status()

            payload = response.json() if response.text.strip() else []
            if not isinstance(payload, list):
                raise ValueError(f"Unexpected ENA sample API response type: {type(payload).__name__}")

            for raw in payload:
                if not isinstance(raw, dict):
                    continue
                record = normalize_sample_record(raw)
                # Index under both primary and secondary accession so lookup matches either.
                primary = _clean_text(raw.get("sample_accession"))
                secondary = _clean_text(raw.get("secondary_sample_accession"))
                if primary:
                    by_id[primary] = record
                if secondary:
                    by_id[secondary] = {**record, "sample_id": secondary}

        results = [
            by_id[sid] if sid in by_id else normalize_sample_record({}, fallback_sample_id=sid)
            for sid in unique_ids
        ]
        _enrich_from_ena_xml(results, batch_size=batch_size, timeout=timeout, session=http)
    finally:
        if own_session:
            http.close()

    return results


def save_sample_metadata(samples: list[dict], storage_root: str | Path) -> str:
    """Merge (by sample_id) and save sample metadata to raw/metadata/ena_samples.json."""
    target = Path(ena_samples_path(storage_root))
    ensure_local_dir(target.parent)

    merged: dict[str, dict] = {}
    if target.is_file():
        existing = json.loads(target.read_text(encoding="utf-8"))
        if isinstance(existing, list):
            for row in existing:
                if isinstance(row, dict) and row.get("sample_id"):
                    merged[row["sample_id"]] = row

    for sample in samples:
        sid = sample.get("sample_id")
        if sid:
            merged[sid] = sample

    ordered = [merged[sid] for sid in sorted(merged)]
    target.write_text(json.dumps(ordered, indent=2) + "\n", encoding="utf-8")
    return str(target)
