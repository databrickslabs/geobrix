"""The GeoParquet Python API (Python level; no JAR, no SQL binding, as the Zarr functions).

- gbx_geoparquet_read: GeoParquet 1.0 / 1.1 / 2.0 and Parquet GEOMETRY / GEOGRAPHY files -> GEOMETRY(n) columns.
- reader(spark).option(...).load(path): the same read with camelCase string options, as Spark readers take them.
- gbx_geoparquet_evaluate: footer-only findings and a NATIVE / GEOBRIX / FAIL verdict.
- gbx_geoparquet_write: GeoParquet 2.0.0 (or 1.1.0) part files with a geo key and a bbox covering.

Every argument is checked before any Spark work; a wrong one raises GeoParquetError with a Fix.
"""

from typing import Mapping, Optional

from databricks.labs.gbx.geoparquet.errors import GeoParquetError

_SESSION_FIX = "Fix: pass the active SparkSession as the first argument"


# ---- argument checks -----------------------------------------------------------------------------------------------
def _flag(name: str, value) -> bool:
    if not isinstance(value, bool):
        raise GeoParquetError(
            f"{name}={value!r} is no boolean. Fix: pass True or False"
        )
    return value


def _text(name: str, value, *, optional: bool = False) -> Optional[str]:
    if value is None and optional:
        return None
    if not isinstance(value, str) or not value:
        raise GeoParquetError(
            f"{name}={value!r} is no text. Fix: pass a non-empty string"
        )
    return value


def _names(name: str, value) -> Optional[tuple]:
    """A column name or a list of them as a tuple of names; None stays None."""
    if value is None:
        return None
    if isinstance(value, str):
        value = (value,)
    if not isinstance(value, (list, tuple)) or not all(
        isinstance(c, str) and c for c in value
    ):
        raise GeoParquetError(
            f"{name}={value!r} is no list of names. Fix: pass a column name or a list of names"
        )
    if not value:
        raise GeoParquetError(
            f"{name} is empty. Fix: omit it, or name the geometry columns"
        )
    return tuple(value)


def _session(spark) -> None:
    if spark is None:
        raise GeoParquetError(f"no SparkSession (spark=None). {_SESSION_FIX}")


# ---- read ----------------------------------------------------------------------------------------------------------
def _read(spark, path, kwargs: dict, stacklevel: int):
    """Check the arguments of a read, then run it. ``stacklevel`` is what ``read_batch`` / ``read_stream`` get, so
    their warnings point at the caller of the public function that called this one."""
    from databricks.labs.gbx.geoparquet import _read as reader_module
    from databricks.labs.gbx.geoparquet._plan import ReadOptions

    _text("path", path)
    for key in ("drop_crs_col", "drop_bbox", "as_geography", "stream"):
        if key in kwargs:
            _flag(key, kwargs[key])
    if "geometry_cols" in kwargs:
        kwargs = {
            **kwargs,
            "geometry_cols": _names("geometry_cols", kwargs["geometry_cols"]),
        }
    if "schema_location" in kwargs:
        _text("schema_location", kwargs["schema_location"], optional=True)
    options = ReadOptions(**kwargs).validate()
    _session(spark)
    if options.stream:
        return reader_module.read_stream(spark, path, options, stacklevel=stacklevel)
    return reader_module.read_batch(spark, path, options, stacklevel=stacklevel)


def gbx_geoparquet_read(
    spark, path: str, *, drop_crs_col: bool = False, to_crs=None, drop_bbox: bool = False, source_crs=None,
    as_geography: bool = False, geometry_cols=None, filter_regex: str = ".*", sample_files: int = 64,
    stream: bool = False, schema_location: Optional[str] = None,
):  # fmt: skip
    """Read a GeoParquet file or folder into GEOMETRY(n) columns (GEOGRAPHY(n) with ``as_geography``).

    ``path`` is a file or a folder of part files (Volume or cloud path). ``to_crs`` transforms on load (an int SRID,
    'EPSG:<n>', 'ESRI:<n>', 'OGC:CRS84|CRS83|CRS27'). ``source_crs`` declares the CRS when the file's is empty,
    missing or wrong (one value, or a dict of column -> value). ``geometry_cols`` limits the geometry columns that
    are decoded. ``sample_files`` is how many footers are read (-1 for all). ``stream=True`` returns an Auto Loader
    streaming DataFrame, with ``schema_location`` for its schema tracking.
    """
    kwargs = dict(
        drop_crs_col=drop_crs_col, to_crs=to_crs, drop_bbox=drop_bbox, source_crs=source_crs,
        as_geography=as_geography, geometry_cols=geometry_cols, filter_regex=filter_regex,
        sample_files=sample_files, stream=stream, schema_location=schema_location,
    )  # fmt: skip
    # frames above read_batch: _read (2), this function (3), the user's call (4)
    return _read(spark, path, kwargs, 4)


# ---- the .option() builder -----------------------------------------------------------------------------------------
def _bool(key, value) -> bool:
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("true", "false"):
        return text == "true"
    raise GeoParquetError(f".option({key!r}, {value!r}). Fix: pass 'true' or 'false'")


def _int(key, value) -> int:
    if isinstance(value, bool):
        raise GeoParquetError(f".option({key!r}, {value!r}). Fix: pass a whole number")
    try:
        return int(str(value).strip())
    except ValueError:
        raise GeoParquetError(
            f".option({key!r}, {value!r}). Fix: pass a whole number"
        ) from None


def _crs(key, value):
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    text = str(value).strip()
    return int(text) if text.isdigit() else text


def _cols(key, value) -> list:
    if isinstance(value, str):
        return [c.strip() for c in value.split(",") if c.strip()]
    return list(value)


def _as_text(key, value) -> str:
    return str(value)


# .option() key -> (keyword, converter). Keys are camelCase, like the *_gbx readers (Decision 10).
_OPTIONS = {
    "dropCrsCol": ("drop_crs_col", _bool),
    "toCrs": ("to_crs", _crs),
    "dropBbox": ("drop_bbox", _bool),
    "sourceCrs": ("source_crs", _crs),
    "asGeography": ("as_geography", _bool),
    "geometryCols": ("geometry_cols", _cols),
    "filterRegex": ("filter_regex", _as_text),
    "sampleFiles": ("sample_files", _int),
    "stream": ("stream", _bool),
    "schemaLocation": ("schema_location", _as_text),
}
OPTION_KEYS = {k: v[0] for k, v in _OPTIONS.items()}
_BY_LOWER = {k.lower(): k for k in _OPTIONS}


class GeoParquetReader:
    """``reader(spark).option("dropCrsCol", "true").load(path)``: gbx_geoparquet_read with string options. Keys are
    matched without regard to case, as Spark's are. Values are strings ('true', '4326', 'EPSG:4326', 'g, h').
    """

    def __init__(self, spark):
        self._spark = spark
        self._options = {}

    def option(self, key: str, value) -> "GeoParquetReader":
        canonical = _BY_LOWER.get(str(key).lower())
        if canonical is None:
            raise GeoParquetError(
                f"unknown option {key!r}. Fix: pass one of {', '.join(_OPTIONS)}"
            )
        self._options[canonical] = value
        return self

    def options(self, **kv) -> "GeoParquetReader":
        for k, v in kv.items():
            self.option(k, v)
        return self

    def load(self, path: str):
        kwargs = {}
        for key, value in self._options.items():
            name, convert = _OPTIONS[key]
            kwargs[name] = convert(key, value)
        # frames above read_batch: _read (2), this method (3), the user's call (4)
        return _read(self._spark, path, kwargs, 4)


def reader(spark) -> GeoParquetReader:
    """A reader builder: ``reader(spark).option("toCrs", "4326").load(path)``."""
    return GeoParquetReader(spark)


# ---- evaluate ------------------------------------------------------------------------------------------------------
def gbx_geoparquet_evaluate(
    spark, path: str, *, target: Optional[str] = None, validate: bool = False, validate_rows: int = 10000,
    sample_files: int = 64, filter_regex: str = ".*",
):  # fmt: skip
    """One row per finding (``severity``, ``check``, ``message``, ``fix``), then the verdict row: NATIVE (Spark reads
    it alone), GEOBRIX (only gbx_geoparquet_read does) or FAIL. Reads footers only; ``validate=True`` also samples
    ``st_isvalid`` on authority-coded columns. ``target="arcgis"`` adds the ArcGIS checks.
    """
    from databricks.labs.gbx.geoparquet._evaluate import TARGETS, evaluate, to_dataframe
    from databricks.labs.gbx.geoparquet._plan import ReadOptions

    _text("path", path)
    _flag("validate", validate)
    if target not in TARGETS:
        raise GeoParquetError(
            f"target={target!r}. Fix: pass one of {', '.join(repr(t) for t in TARGETS)}"
        )
    if (
        isinstance(validate_rows, bool)
        or not isinstance(validate_rows, int)
        or validate_rows < 1
    ):
        raise GeoParquetError(
            f"validate_rows={validate_rows!r}. Fix: pass a count of 1 or more"
        )
    ReadOptions(sample_files=sample_files, filter_regex=filter_regex).validate()
    _session(spark)
    findings = evaluate(spark, path, target=target, validate=validate, validate_rows=validate_rows,
                        sample_files=sample_files, filter_regex=filter_regex)  # fmt: skip
    return to_dataframe(spark, findings)


# ---- write ---------------------------------------------------------------------------------------------------------
def _check_source(source) -> None:
    if isinstance(source, str) and source:
        return
    if hasattr(source, "schema") and hasattr(source, "agg"):
        return
    raise GeoParquetError(
        f"source={source!r} is no DataFrame, table name or Delta path. "
        "Fix: pass a DataFrame, a table name ('catalog.schema.table') or a Delta path"
    )


def _check_crs_cols(value) -> Optional[dict]:
    if value is None:
        return None
    ok = isinstance(value, Mapping) and all(
        isinstance(k, str) and isinstance(v, str) for k, v in value.items()
    )
    if not ok:
        raise GeoParquetError(
            f"crs_cols={value!r} is no dict of text. "
            "Fix: pass {'<geometry column>': '<CRS-text column>'}, or omit it for <g>_srid_proj"
        )
    return dict(value)


def gbx_geoparquet_write(
    spark, source, path: str, *, version: Optional[str] = None, profile: Optional[str] = None,
    mode: str = "errorifexists", bbox: bool = True, bbox_type: str = "double", compression: str = "snappy",
    geometry_cols=None, crs_cols=None, sort_col: Optional[str] = None, max_records_per_file: Optional[int] = None,
    row_group_bytes: Optional[int] = None, version_as_of=None, timestamp_as_of=None,
) -> dict:  # fmt: skip
    """Write ``source`` (a DataFrame, a table name or a Delta path) to the folder ``path`` as GeoParquet part files.

    ``version`` is '2.0' (the default) or '1.1' ('1.1' is the default of ``profile='arcgis'``). ``mode`` is
    'errorifexists' or 'overwrite'. ``bbox`` adds a covering bbox column; ``bbox_type`` is 'double' or 'float'
    ('float' rounds each bound outward, so the covering always contains its geometry); ``profile='arcgis'`` writes
    no covering and ignores both, with a note. ``geometry_cols`` defaults to every GEOMETRY / GEOGRAPHY column;
    ``crs_cols`` maps a geometry column to its CRS-text column (default ``<g>_srid_proj``). ``sort_col`` is a
    grid-cell column to range-partition and sort by. ``version_as_of`` / ``timestamp_as_of`` time-travel a table.
    Returns ``{"path", "version", "files", "rows", "bytes", "notes"}``.
    """
    from databricks.labs.gbx.geoparquet._write import (
        WriteOptions,
        resolve_version,
        validate_options,
        write,
    )

    _check_source(source)
    _text("path", path)
    for key, value in (
        ("version", version),
        ("profile", profile),
        ("sort_col", sort_col),
    ):
        _text(key, value, optional=True)
    _text("mode", mode)
    _text("compression", compression)
    _text("bbox_type", bbox_type)
    options = WriteOptions(
        version=version, profile=profile, mode=mode, bbox=_flag("bbox", bbox), compression=compression,
        geometry_cols=_names("geometry_cols", geometry_cols), crs_cols=_check_crs_cols(crs_cols), sort_col=sort_col,
        max_records_per_file=max_records_per_file, row_group_bytes=row_group_bytes, bbox_type=bbox_type,
    )  # fmt: skip
    validate_options(options)
    resolve_version(version, profile)
    _session(spark)
    return write(
        spark,
        source,
        path,
        options,
        version_as_of=version_as_of,
        timestamp_as_of=timestamp_as_of,
    )
