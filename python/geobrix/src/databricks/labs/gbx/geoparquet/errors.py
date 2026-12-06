"""Errors and warnings of the GeoParquet functions. Every refusal ends with a ``Fix:``."""

from typing import Iterable

from databricks.labs.gbx.geoparquet._findings import Finding


class GeoParquetError(ValueError):
    """A file, folder or argument that gbx_geoparquet_read / _write cannot use. The message ends with a Fix."""


class GeoParquetWarning(RuntimeWarning):
    """A column that loads with information lost (SRID 0, spherical edges). The message ends with a Fix."""


def as_text(f: Finding) -> str:
    return f"{f.message}. Fix: {f.fix}" if f.fix else f.message


def raise_for(findings: Iterable[Finding]) -> None:
    for f in findings:
        if f.severity == "error":
            raise GeoParquetError(as_text(f))
