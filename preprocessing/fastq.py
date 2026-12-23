"""Streaming FASTQ / FASTQ.gz reader and 4-line record validator."""

from collections.abc import Iterator
import gzip
from pathlib import Path
import zlib

# Standard DNA bases plus IUPAC ambiguity codes; ambiguous bases are preserved, never stripped.
IUPAC_BASES: frozenset[str] = frozenset("ACGTNRYSWKMBDHV")


def validate_fastq_record(
    header: str,
    sequence: str,
    separator: str,
    quality: str,
) -> tuple[str, str, str] | None:
    """Validate one 4-line FASTQ record and normalize sequence to uppercase.

    Returns (read_id, sequence_upper, quality) when valid, or None when malformed.
    """
    if not header.startswith("@"):
        return None
    header_tokens = header[1:].strip().split()
    if not header_tokens:
        return None
    read_id = header_tokens[0]

    if not separator.startswith("+"):
        return None

    if not sequence or len(sequence) != len(quality):
        return None

    # Phred+33 uses printable ASCII characters from '!' (33) to '~' (126).
    if min(quality) < "!" or max(quality) > "~":
        return None

    sequence_upper = sequence.upper()
    if not set(sequence_upper).issubset(IUPAC_BASES):
        return None

    return read_id, sequence_upper, quality


def iter_fastq_records(
    file_path: str | Path,
) -> Iterator[tuple[tuple[str, str, str] | None, int]]:
    """Stream a FASTQ or FASTQ.gz file 4 lines at a time with constant memory.

    Yields (record_or_none, raw_uncompressed_bytes) per record:
    - record_or_none is (read_id, sequence_upper, quality) for valid records, or None for invalid/truncated ones.
    - raw_uncompressed_bytes is the exact decompressed byte count read for that record.

    Raises FileNotFoundError if the file does not exist, or ValueError on corrupt gzip streams.
    """
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"FASTQ file not found: {path}")

    open_fn = gzip.open if path.name.endswith(".gz") else open
    try:
        # Read binary lines so raw byte length matches exact uncompressed payload size.
        with open_fn(path, "rb") as handle:
            while True:
                header_raw = handle.readline()
                if not header_raw:
                    break

                seq_raw = handle.readline()
                sep_raw = handle.readline()
                qual_raw = handle.readline()
                raw_bytes = (
                    len(header_raw) + len(seq_raw) + len(sep_raw) + len(qual_raw)
                )

                # A truncated trailing record (< 4 lines at EOF) counts as one invalid read.
                if not seq_raw or not sep_raw or not qual_raw:
                    yield None, raw_bytes
                    break

                try:
                    header = header_raw.rstrip(b"\r\n").decode("ascii")
                    sequence = seq_raw.rstrip(b"\r\n").decode("ascii")
                    separator = sep_raw.rstrip(b"\r\n").decode("ascii")
                    quality = qual_raw.rstrip(b"\r\n").decode("ascii")
                except UnicodeDecodeError:
                    yield None, raw_bytes
                    continue

                yield validate_fastq_record(header, sequence, separator, quality), raw_bytes
    except (gzip.BadGzipFile, EOFError, zlib.error) as exc:
        raise ValueError(f"Corrupt FASTQ gzip file '{path}': {exc}") from exc
