"""Streaming reader for Railroad Commission delimited dumps.

The PDQ dump is far too large to unzip on a build machine (over 25 GB), so
rows are read from a stream one at a time, filtered, and passed on. Nothing is
loaded into memory or written to disk unfiltered.

PDQ files are '}'-delimited with a header row and no quoting.
"""

from typing import Callable, Dict, Iterable, Iterator, List, Optional


class SchemaError(ValueError):
    pass


def iter_rows(
    lines: Iterable[str],
    delimiter: str = "}",
    required: Optional[List[str]] = None,
) -> Iterator[Dict[str, str]]:
    """Yield each data row as a dict keyed by header name.

    Raises SchemaError if a required column is missing or a row has the wrong
    number of fields, so a changed or damaged file can never load silently.
    """
    iterator = iter(lines)
    try:
        header_line = next(iterator)
    except StopIteration:
        raise SchemaError("file is empty")
    header = [h.strip() for h in header_line.rstrip("\r\n").split(delimiter)]
    missing = [c for c in (required or []) if c not in header]
    if missing:
        raise SchemaError(f"missing columns: {missing}; found: {header}")
    width = len(header)
    for number, line in enumerate(iterator, start=2):
        line = line.rstrip("\r\n")
        if not line:
            continue
        fields = line.split(delimiter)
        if len(fields) != width:
            raise SchemaError(
                f"line {number}: expected {width} fields, got {len(fields)}"
            )
        yield dict(zip(header, fields))


def filter_rows(
    rows: Iterable[Dict[str, str]],
    keep: Callable[[Dict[str, str]], bool],
    counts: Optional[Dict[str, int]] = None,
) -> Iterator[Dict[str, str]]:
    """Yield rows where keep(row) is true, recording read and kept counts."""
    read = kept = 0
    for row in rows:
        read += 1
        if keep(row):
            kept += 1
            yield row
    if counts is not None:
        counts["read"] = read
        counts["kept"] = kept
