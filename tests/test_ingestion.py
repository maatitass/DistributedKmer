"""Unit tests (offline mocked HTTP) and optional live ENA test for Phase 1 ingestion."""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
from pathlib import Path
from typing import Any

import pytest
import requests

from ingestion.ena import (
    ENA_FILEREPORT_URL,
    expand_run_files,
    ingest_from_ena,
    select_runs,
)
from ingestion.metadata import (
    ENA_BROWSER_XML_URL,
    ENA_PORTAL_SEARCH_URL,
    fetch_sample_metadata,
    normalize_sample_record,
)
from ingestion.storage import (
    compute_md5,
    load_ingestion_manifest,
    normalize_download_url,
    transfer_file,
)
from src.common.paths import ena_runs_path, ena_samples_path, ingestion_manifest_path

MANIFEST_ENTRY_KEYS = {
    "run_id",
    "sample_id",
    "source_url",
    "local_rel_path",
    "file_size_bytes",
    "md5_expected",
    "md5_verified",
    "truncated_reads",
    "downloaded_at",
}


def _make_fastq_gz_bytes(prefix: str, num_reads: int) -> tuple[bytes, str]:
    lines = [
        f"@{prefix}_{i}\nACGTACGTAC\n+\nIIIIIIIIII\n"
        for i in range(1, num_reads + 1)
    ]
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0) as gz:
        gz.write("".join(lines).encode("utf-8"))
    raw = buf.getvalue()
    return raw, hashlib.md5(raw).hexdigest()


class _FakeResponse:
    """Minimal requests.Response stub for deterministic offline HTTP tests."""

    def __init__(
        self,
        *,
        content: bytes = b"",
        text: str | None = None,
        json_data: Any = None,
        status_code: int = 200,
    ) -> None:
        self.status_code = status_code
        if json_data is not None:
            self._text = json.dumps(json_data)
            self._content = self._text.encode("utf-8")
        elif text is not None:
            self._text = text
            self._content = text.encode("utf-8")
        else:
            self._content = content
            self._text = ""

    @property
    def text(self) -> str:
        return self._text

    def json(self) -> Any:
        return json.loads(self._text)

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")

    def iter_content(self, chunk_size: int = 65536):
        for start in range(0, len(self._content), chunk_size):
            yield self._content[start : start + chunk_size]

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *args: object) -> None:
        return None


class _FakeSession:
    """Fake requests.Session dispatching canned responses by URL."""

    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: list[tuple[str, dict | None]] = []

    def get(self, url: str, *, params: dict | None = None, **kwargs: Any) -> _FakeResponse:
        self.calls.append((url, params))
        return self._handler(url, params)

    def close(self) -> None:
        return None


# --- URL, Paired-End Expansion & Selection ---

def test_normalize_url_and_paired_end_expansion() -> None:
    assert normalize_download_url("ftp.sra.ebi.ac.uk/vol1/a.fastq.gz") == (
        "https://ftp.sra.ebi.ac.uk/vol1/a.fastq.gz"
    )
    assert normalize_download_url("ftp://ftp.sra.ebi.ac.uk/vol1/a.fastq.gz") == (
        "https://ftp.sra.ebi.ac.uk/vol1/a.fastq.gz"
    )

    paired_run = {
        "run_accession": "ERR598947",
        "sample_accession": "ERS488919",
        "fastq_ftp": (
            "ftp.sra.ebi.ac.uk/vol1/fastq/ERR598/ERR598947/ERR598947_1.fastq.gz;"
            "ftp.sra.ebi.ac.uk/vol1/fastq/ERR598/ERR598947/ERR598947_2.fastq.gz"
        ),
        "fastq_bytes": "1200;1300",
        "fastq_md5": "aaa111;bbb222",
    }
    specs = expand_run_files(paired_run)
    assert len(specs) == 2
    assert [s["local_rel_path"] for s in specs] == [
        "raw/sequences/ERR598947_1.fastq.gz",
        "raw/sequences/ERR598947_2.fastq.gz",
    ]
    assert [s["expected_md5"] for s in specs] == ["aaa111", "bbb222"]
    assert [s["expected_bytes"] for s in specs] == [1200, 1300]

    bad_paired = {**paired_run, "fastq_md5": "only_one_md5"}
    with pytest.raises(ValueError, match="fastq_md5 count"):
        expand_run_files(bad_paired)


def test_select_runs_picks_smallest_and_respects_filters() -> None:
    runs = [
        {"run_accession": "ERR_BIG", "fastq_ftp": "ftp.example/big.fastq.gz", "fastq_bytes": "5000"},
        {"run_accession": "ERR_SM1", "fastq_ftp": "ftp.example/s1.fastq.gz", "fastq_bytes": "100;200"},
        {"run_accession": "ERR_SM2", "fastq_ftp": "ftp.example/s2.fastq.gz", "fastq_bytes": "400"},
    ]
    picked = select_runs(runs, max_runs=2)
    assert [r["run_accession"] for r in picked] == ["ERR_SM1", "ERR_SM2"]

    capped = select_runs(runs, max_runs=5, max_file_bytes=350)
    assert [r["run_accession"] for r in capped] == ["ERR_SM1"]

    explicit = select_runs(runs, run_ids=["ERR_BIG"])
    assert [r["run_accession"] for r in explicit] == ["ERR_BIG"]

    with pytest.raises(ValueError, match="None of requested run_ids"):
        select_runs(runs, run_ids=["ERR_MISSING"])


# --- Metadata Normalization (Missing Fields Edge Case) ---

def test_sample_metadata_handles_missing_fields_and_missing_samples() -> None:
    rec = normalize_sample_record(
        {
            "sample_accession": "ERS488919",
            "marine_region": "Mediterranean Sea",
            "lat": "43.29",
            "lon": "5.37",
            "depth": "5 m",
            "temperature": "not collected",
            "collection_date": "",
        }
    )
    assert rec["sample_id"] == "ERS488919"
    assert rec["ocean"] == "Mediterranean Sea"
    assert rec["latitude"] == 43.29
    assert rec["longitude"] == 5.37
    assert rec["depth"] == 5.0
    assert rec["temperature"] is None
    assert rec["collection_date"] is None

    # ENA returns only ERS1 (missing temperature/date -> enriched via XML); ERS2 stays None.
    xml_payload = (
        "<SAMPLE_SET><SAMPLE accession='ERS1'><SAMPLE_ATTRIBUTES>"
        "<SAMPLE_ATTRIBUTE><TAG>Temperature</TAG><VALUE>15.2</VALUE></SAMPLE_ATTRIBUTE>"
        "<SAMPLE_ATTRIBUTE><TAG>Event Date/Time Start</TAG><VALUE>2009-11-18T13:50Z</VALUE></SAMPLE_ATTRIBUTE>"
        "</SAMPLE_ATTRIBUTES></SAMPLE></SAMPLE_SET>"
    )

    def meta_router(url: str, params: dict | None) -> _FakeResponse:
        if url.startswith(ENA_BROWSER_XML_URL):
            return _FakeResponse(text=xml_payload)
        return _FakeResponse(
            json_data=[
                {
                    "sample_accession": "ERS1",
                    "marine_region": "North Atlantic",
                    "lat": "48.1",
                    "lon": "-16.2",
                    "depth": "",
                    "temperature": "",
                    "collection_date": "",
                }
            ]
        )

    session = _FakeSession(meta_router)
    samples = fetch_sample_metadata(["ERS1", "ERS2"], session=session)  # type: ignore[arg-type]
    assert [s["sample_id"] for s in samples] == ["ERS1", "ERS2"]
    assert samples[0]["temperature"] == 15.2
    assert samples[0]["collection_date"] == "2009-11-18"
    assert samples[0]["depth"] is None
    assert samples[1]["ocean"] is None
    assert samples[1]["latitude"] is None

    # Coordinate 'location' and 'environment_feature' must not pollute 'ocean',
    # and XML enrichment must match by EXTERNAL_ID / SECONDARY_ID as well.
    coord_rec = normalize_sample_record(
        {
            "sample_accession": "SAMEA999",
            "marine_region": "",
            "location": "13.0023 S 95.9759 W",
            "environment_feature": "surface water layer (ENVO:00002042)",
        }
    )
    assert coord_rec["ocean"] is None

    ext_xml = (
        "<SAMPLE_SET><SAMPLE accession='ERS999'>"
        "<IDENTIFIERS><PRIMARY_ID>ERS999</PRIMARY_ID>"
        "<EXTERNAL_ID namespace='BioSample'>SAMEA999</EXTERNAL_ID></IDENTIFIERS>"
        "<SAMPLE_ATTRIBUTES>"
        "<SAMPLE_ATTRIBUTE><TAG>Marine Region</TAG><VALUE>Adriatic Sea</VALUE></SAMPLE_ATTRIBUTE>"
        "<SAMPLE_ATTRIBUTE><TAG>Temperature</TAG><VALUE>18.5</VALUE></SAMPLE_ATTRIBUTE>"
        "</SAMPLE_ATTRIBUTES></SAMPLE></SAMPLE_SET>"
    )

    def ext_router(url: str, params: dict | None) -> _FakeResponse:
        if url.startswith(ENA_BROWSER_XML_URL):
            return _FakeResponse(text=ext_xml)
        return _FakeResponse(
            json_data=[
                {
                    "sample_accession": "SAMEA999",
                    "location": "13.0023 S 95.9759 W",
                    "marine_region": "",
                }
            ]
        )

    ext_samples = fetch_sample_metadata(["SAMEA999"], session=_FakeSession(ext_router))  # type: ignore[arg-type]
    assert ext_samples[0]["ocean"] == "Adriatic Sea"
    assert ext_samples[0]["temperature"] == 18.5


# --- MD5 Verification, Retry & Truncation ---

def test_transfer_file_md5_mismatch_cleans_up_and_retries(tmp_path: Path) -> None:
    payload, real_md5 = _make_fastq_gz_bytes("r", 4)
    corrupt = b"corrupted-bytes"

    # Persistent MD5 mismatch fails cleanly without leaving target or .part files.
    always_bad = _FakeSession(lambda url, params: _FakeResponse(content=corrupt))
    dest = tmp_path / "bad.fastq.gz"
    with pytest.raises(RuntimeError, match="MD5 mismatch"):
        transfer_file(
            "ftp.example/bad.fastq.gz",
            dest,
            expected_md5=real_md5,
            max_retries=2,
            session=always_bad,  # type: ignore[arg-type]
        )
    assert len(always_bad.calls) == 2
    assert not dest.exists()
    assert not dest.with_name(dest.name + ".part").exists()

    # Transient mismatch recovers on attempt 2.
    attempts = {"n": 0}

    def flaky_handler(url: str, params: dict | None) -> _FakeResponse:
        attempts["n"] += 1
        return _FakeResponse(content=corrupt if attempts["n"] == 1 else payload)

    flaky_session = _FakeSession(flaky_handler)
    ok_dest = tmp_path / "ok.fastq.gz"
    res = transfer_file(
        "ftp.example/ok.fastq.gz",
        ok_dest,
        expected_md5=real_md5,
        max_retries=2,
        session=flaky_session,  # type: ignore[arg-type]
    )
    assert attempts["n"] == 2
    assert res["md5_verified"] is True
    assert res["truncated_reads"] is None
    assert compute_md5(ok_dest) == real_md5

    # HTTPS ConnectionError on an FTP source falls back automatically to HTTP.
    def https_refused_handler(url: str, params: dict | None) -> _FakeResponse:
        if url.startswith("https://"):
            raise requests.ConnectionError("Connection refused on port 443")
        return _FakeResponse(content=payload)

    fallback_session = _FakeSession(https_refused_handler)
    fb_dest = tmp_path / "fallback.fastq.gz"
    fb_res = transfer_file(
        "ftp://ftp.example/fallback.fastq.gz",
        fb_dest,
        expected_md5=real_md5,
        max_retries=1,
        session=fallback_session,  # type: ignore[arg-type]
    )
    assert [url for url, _ in fallback_session.calls] == [
        "https://ftp.example/fallback.fastq.gz",
        "http://ftp.example/fallback.fastq.gz",
    ]
    assert fb_res["md5_verified"] is True
    assert compute_md5(fb_dest) == real_md5

    # Explicit https:// URLs are never downgraded to HTTP.
    explicit_https = _FakeSession(https_refused_handler)
    with pytest.raises(RuntimeError, match="Connection refused"):
        transfer_file(
            "https://ftp.example/strict.fastq.gz",
            tmp_path / "strict.fastq.gz",
            expected_md5=real_md5,
            max_retries=1,
            session=explicit_https,  # type: ignore[arg-type]
        )
    assert [url for url, _ in explicit_https.calls] == ["https://ftp.example/strict.fastq.gz"]


def test_transfer_file_truncated_max_reads_produces_valid_fastq_gz(tmp_path: Path) -> None:
    payload, real_md5 = _make_fastq_gz_bytes("slice", 10)
    session = _FakeSession(lambda url, params: _FakeResponse(content=payload))
    dest = tmp_path / "slice.fastq.gz"

    res = transfer_file(
        "ftp.example/slice.fastq.gz",
        dest,
        expected_md5=real_md5,
        max_reads=3,
        chunk_size=32,  # tiny chunk forces multi-chunk streaming decompression
        session=session,  # type: ignore[arg-type]
    )
    assert res["md5_verified"] is False
    assert res["truncated_reads"] == 3

    with gzip.open(dest, "rt", encoding="utf-8") as handle:
        lines = handle.read().splitlines()
    assert len(lines) == 12
    assert lines[0] == "@slice_1"
    assert lines[8] == "@slice_3"

    # Multi-member (concatenated / BGZF-like) gzip streams must continue past member 1.
    member1, _ = _make_fastq_gz_bytes("m1", 3)
    member2, _ = _make_fastq_gz_bytes("m2", 3)
    multi_payload = member1 + member2
    multi_session = _FakeSession(lambda url, params: _FakeResponse(content=multi_payload))
    multi_dest = tmp_path / "multi_slice.fastq.gz"

    multi_res = transfer_file(
        "ftp.example/multi.fastq.gz",
        multi_dest,
        expected_md5=hashlib.md5(multi_payload).hexdigest(),
        max_reads=5,
        chunk_size=32,
        session=multi_session,  # type: ignore[arg-type]
    )
    assert multi_res["md5_verified"] is False
    assert multi_res["truncated_reads"] == 5
    with gzip.open(multi_dest, "rt", encoding="utf-8") as handle:
        multi_lines = handle.read().splitlines()
    assert len(multi_lines) == 20
    assert multi_lines[0] == "@m1_1"
    assert multi_lines[12] == "@m2_1"
    assert multi_lines[16] == "@m2_2"


# --- Full Incremental Ingestion & Paired-End Flow ---

def test_ingest_from_ena_paired_end_and_incremental_idempotency(tmp_path: Path) -> None:
    gz1, md5_1 = _make_fastq_gz_bytes("p1", 5)
    gz2, md5_2 = _make_fastq_gz_bytes("p2", 5)

    tsv_body = "\n".join(
        [
            "run_accession\tsample_accession\tstudy_accession\tfastq_ftp\tfastq_bytes\tfastq_md5",
            (
                f"ERR100\tERS100\tPRJEB1787\t"
                f"ftp.sra.ebi.ac.uk/vol1/ERR100_1.fastq.gz;ftp.sra.ebi.ac.uk/vol1/ERR100_2.fastq.gz\t"
                f"{len(gz1)};{len(gz2)}\t{md5_1};{md5_2}"
            ),
        ]
    )

    download_hits = {"count": 0}

    def router(url: str, params: dict | None) -> _FakeResponse:
        if url == ENA_FILEREPORT_URL:
            return _FakeResponse(text=tsv_body)
        if url == ENA_PORTAL_SEARCH_URL:
            return _FakeResponse(
                json_data=[
                    {
                        "sample_accession": "ERS100",
                        "marine_region": "Indian Ocean",
                        "lat": "-10.5",
                        "lon": "65.2",
                        "depth": "15",
                        "temperature": "26.1",
                        "collection_date": "2010-03-11",
                    }
                ]
            )
        if url.endswith("ERR100_1.fastq.gz"):
            download_hits["count"] += 1
            return _FakeResponse(content=gz1)
        if url.endswith("ERR100_2.fastq.gz"):
            download_hits["count"] += 1
            return _FakeResponse(content=gz2)
        raise AssertionError(f"Unexpected URL: {url}")

    session = _FakeSession(router)
    first = ingest_from_ena(
        storage_root=tmp_path,
        projects=("PRJEB1787",),
        max_runs=1,
        session=session,  # type: ignore[arg-type]
    )
    assert first["runs_selected"] == ["ERR100"]
    assert first["files_downloaded"] == 2
    assert first["files_skipped"] == 0
    assert download_hits["count"] == 2

    # Check raw/metadata/ena_runs.tsv and ena_samples.json
    with Path(ena_runs_path(tmp_path)).open("r", encoding="utf-8") as handle:
        tsv_rows = list(csv.DictReader(handle, delimiter="\t"))
    assert len(tsv_rows) == 1
    assert tsv_rows[0]["run_accession"] == "ERR100"

    samples = json.loads(Path(ena_samples_path(tmp_path)).read_text(encoding="utf-8"))
    assert len(samples) == 1
    assert samples[0]["sample_id"] == "ERS100"
    assert samples[0]["ocean"] == "Indian Ocean"

    # Check ingestion_manifest.json strictly matches MASTER_PLAN §4.2.A
    manifest = load_ingestion_manifest(tmp_path)
    assert manifest["version"] == 1
    assert len(manifest["runs"]) == 2
    for entry in manifest["runs"]:
        assert set(entry.keys()) == MANIFEST_ENTRY_KEYS
        assert entry["md5_verified"] is True
        assert entry["truncated_reads"] is None
        assert (tmp_path / entry["local_rel_path"]).is_file()

    # Re-run must be idempotent: 0 downloads, 2 skips.
    second = ingest_from_ena(
        storage_root=tmp_path,
        projects=("PRJEB1787",),
        max_runs=1,
        session=session,  # type: ignore[arg-type]
    )
    assert second["files_downloaded"] == 0
    assert second["files_skipped"] == 2
    assert download_hits["count"] == 2


def test_ingest_from_ena_supports_custom_transfer_hook(tmp_path: Path) -> None:
    """Verify the Stage Cloud Azure transfer_fn hook works without touching ENA logic."""
    tsv_body = "\n".join(
        [
            "run_accession\tsample_accession\tfastq_ftp\tfastq_bytes\tfastq_md5",
            "ERR200\tERS200\tftp.sra.ebi.ac.uk/vol1/ERR200.fastq.gz\t50\tabcdef",
        ]
    )
    session = _FakeSession(
        lambda url, params: (
            _FakeResponse(text=tsv_body)
            if url == ENA_FILEREPORT_URL
            else _FakeResponse(json_data=[])
        )
    )
    hook_calls: list[tuple[str, str]] = []

    def fake_azure_transfer(source_url: str, dest_path: str, **kwargs: Any) -> dict:
        hook_calls.append((source_url, dest_path))
        return {
            "file_size_bytes": 50,
            "md5_actual": "abcdef",
            "md5_verified": True,
            "truncated_reads": None,
        }

    summary = ingest_from_ena(
        storage_root=tmp_path,
        projects=("PRJEB1787",),
        max_runs=1,
        transfer_fn=fake_azure_transfer,
        session=session,  # type: ignore[arg-type]
    )
    assert summary["files_downloaded"] == 1
    assert len(hook_calls) == 1
    assert hook_calls[0][0] == "ftp://ftp.sra.ebi.ac.uk/vol1/ERR200.fastq.gz"
    assert Path(ingestion_manifest_path(tmp_path)).is_file()


# --- Optional Live ENA Verification ---

@pytest.mark.network
def test_live_ena_micro_sample_ingestion(tmp_path: Path) -> None:
    """Live check against ENA Portal API (PRJEB1787) downloading a tiny 20-read dev slice."""
    summary = ingest_from_ena(
        storage_root=tmp_path,
        projects=("PRJEB1787",),
        max_runs=1,
        max_reads=20,
        query_limit=25,
    )
    assert len(summary["runs_selected"]) == 1
    assert summary["files_downloaded"] >= 1

    manifest = load_ingestion_manifest(tmp_path)
    assert manifest["version"] == 1
    assert len(manifest["runs"]) >= 1

    first_entry = manifest["runs"][0]
    assert set(first_entry.keys()) == MANIFEST_ENTRY_KEYS
    assert first_entry["truncated_reads"] == 20

    gz_file = tmp_path / first_entry["local_rel_path"]
    assert gz_file.is_file() and gz_file.stat().st_size > 0
    with gzip.open(gz_file, "rt", encoding="utf-8") as handle:
        lines = handle.read().splitlines()
    assert len(lines) == 80
    assert lines[0].startswith("@")
    assert lines[2].startswith("+")
