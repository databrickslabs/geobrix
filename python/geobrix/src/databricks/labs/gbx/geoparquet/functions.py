"""The GeoParquet Python API (Python level; no JAR, no SQL binding, as the Zarr functions).

- gbx_geoparquet_read: GeoParquet 1.0 / 1.1 / 2.0 and Parquet GEOMETRY / GEOGRAPHY files -> GEOMETRY(n) columns.
- reader(spark).option(...).load(path): the same read with camelCase string options, as Spark readers take them.
- gbx_geoparquet_evaluate: footer-only findings and a NATIVE / GEOBRIX / FAIL verdict.
- gbx_geoparquet_write: GeoParquet 2.0.0 (or 1.1.0) part files with a geo key and a bbox covering.

Every argument is checked before any Spark work; a wrong one raises GeoParquetError with a Fix. The wrappers here
convert types (numpy numbers and booleans, os.PathLike, any iterable of column names) and check what the internals
do not; the value rules live once, in ReadOptions.validate(), evaluate() and validate_options().
"""

import json
import numbers
import os
import re
from typing import Mapping, Optional

from databricks.labs.gbx.geoparquet.errors import GeoParquetError


# ---- argument conversion and the checks the internals do not make -------------------------------------------------
def _flag(name: str, value) -> bool:
    """A real boolean (Python or numpy): a string such as "false" is truthy, so it is refused."""
    if isinstance(value, bool):
        return value
    if type(value).__module__ == "numpy" and type(value).__name__ in ("bool_", "bool"):
        return bool(value)
    raise GeoParquetError(f"{name}={value!r} is no boolean. Fix: pass True or False")


def _count(name: str, value):
    """A whole number of any integer type (numpy included) as an int; any other value is left to the value check."""
    if isinstance(value, numbers.Integral) and not isinstance(value, bool):
        return int(value)
    return value


def _path(name: str, value, *, optional: bool = False) -> Optional[str]:
    """A path as text: a str or an os.PathLike (pathlib.Path)."""
    if value is None and optional:
        return None
    if isinstance(value, os.PathLike):
        value = os.fspath(value)
    if not isinstance(value, str) or not value:
        raise GeoParquetError(
            f"{name}={value!r} is no path. Fix: pass a non-empty string or a pathlib.Path"
        )
    return value


def _text(name: str, value) -> str:
    if not isinstance(value, str) or not value:
        raise GeoParquetError(
            f"{name}={value!r} is no text. Fix: pass a non-empty string, or omit it"
        )
    return value


def _session(spark) -> None:
    if spark is None:
        raise GeoParquetError(
            "no SparkSession (spark=None). Fix: pass the active SparkSession as the first argument"
        )


# ---- read ----------------------------------------------------------------------------------------------------------
# each keyword of a read -> the conversion of its type; the value rules are ReadOptions.validate()'s
_READ_CONVERT = {
    "drop_crs_col": _flag,
    "drop_bbox": _flag,
    "as_geography": _flag,
    "stream": _flag,
    "sample_files": _count,
    "to_crs": _count,
    "schema_location": lambda name, value: _path(name, value, optional=True),
}


def _read(spark, path, kwargs: dict, stacklevel: int):
    """Check the arguments of a read, then run it. ``stacklevel`` is what ``read_batch`` / ``read_stream`` get, so
    their warnings point at the caller of the public function that called this one."""
    from databricks.labs.gbx.geoparquet import _read as reader_module
    from databricks.labs.gbx.geoparquet._plan import ReadOptions

    _session(spark)
    path = _path("path", path)
    kwargs = {
        k: _READ_CONVERT[k](k, v) if k in _READ_CONVERT else v
        for k, v in kwargs.items()
    }
    options = ReadOptions(**kwargs).validate()
    if options.stream:
        return reader_module.read_stream(spark, path, options, stacklevel=stacklevel)
    return reader_module.read_batch(spark, path, options, stacklevel=stacklevel)


def gbx_geoparquet_read(
    spark, path: str, *, drop_crs_col: bool = False, to_crs=None, drop_bbox: bool = False, source_crs=None,
    as_geography: bool = False, geometry_cols=None, filter_regex: str = ".*", sample_files: int = 64,
    stream: bool = False, schema_location: Optional[str] = None,
):  # fmt: skip
    """Read a GeoParquet file or folder into GEOMETRY(n) columns (GEOGRAPHY(n) with ``as_geography``).

    Reads GeoParquet 1.0, 1.1 and 2.0, and Parquet files with a GEOMETRY or GEOGRAPHY type. Each geometry column
    keeps its name and gets one literal SRID, so the result never holds ``GEOMETRY(ANY)``.

    Arguments:
        path: a file, or a folder of part files on a Volume or a local disk. Hidden files are skipped.
        drop_crs_col: drop the ``<g>_srid_proj`` column that holds the full CRS text. The field metadata keeps it.
        to_crs: transform every geometry column on load, and recompute its covering bbox. One of: an int SRID,
            'EPSG:<n>', 'ESRI:<n>', 'OGC:CRS84', 'OGC:CRS83', 'OGC:CRS27'.
        drop_bbox: drop the covering bbox column the file's ``geo`` metadata names.
        source_crs: the CRS to use when the file's is empty, missing or wrong. One value for every column (the
            ``to_crs`` forms, or full PROJJSON / WKT2 text), or a dict of column name -> value.
        as_geography: load GEOGRAPHY(n) instead of GEOMETRY(n) for GEOGRAPHY-typed and non-planar columns.
        geometry_cols: the columns to convert (a name, or a list, tuple or set of names). Default: every geometry
            column the files declare. The others keep the type Spark reads, or BINARY (WKB) when Spark refuses it.
        filter_regex: read only the files whose path matches this regex. Default: every file.
        sample_files: how many footers are read to plan the read (-1 for all of them). A folder with fewer files is
            read whole; a larger one is sampled evenly, first and last file included.
        stream: True returns an Auto Loader streaming DataFrame planned from the files present at start.
        schema_location: with ``stream=True``, passed to Auto Loader as ``cloudFiles.schemaLocation``.

    Warns:
        GeoParquetWarning when a column loads as GEOMETRY(0) (its CRS is unknown to a SRID, so st_* functions see
        SRID 0; pass ``source_crs``), and when a GEOGRAPHY column with non-spherical edges loads as spherical. The
        warning points at the line that called this function.

    Raises:
        GeoParquetError, always with a Fix, for: a wrong argument type or value; a ``to_crs`` that is WKT or
        PROJJSON (the output type carries an int SRID); ``to_crs`` with ``as_geography``; a column with no CRS
        and no ``source_crs`` under ``to_crs``; ``stream=True`` with a ``filter_regex`` other than ``.*`` (Auto
        Loader reads the whole folder); ``schema_location`` without ``stream=True``; a folder whose sampled
        footers disagree on a column's type, edges or CRS; a file with a broken footer or ``geo`` key; a path with
        no Parquet file; a footer over the memory cap.
    """
    kwargs = dict(
        drop_crs_col=drop_crs_col, to_crs=to_crs, drop_bbox=drop_bbox, source_crs=source_crs,
        as_geography=as_geography, geometry_cols=geometry_cols, filter_regex=filter_regex,
        sample_files=sample_files, stream=stream, schema_location=schema_location,
    )  # fmt: skip
    # frames above read_batch: _read (2), this function (3), the user's call (4)
    return _read(spark, path, kwargs, 4)


# ---- the .option() builder -----------------------------------------------------------------------------------------
def _bad(key, value, fix: str) -> GeoParquetError:
    return GeoParquetError(f".option({key!r}, {value!r}). Fix: {fix}")


def _bool(key, value) -> bool:
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("true", "false"):
        return text == "true"
    raise _bad(key, value, "pass 'true' or 'false'")


def _int(key, value) -> int:
    if isinstance(value, numbers.Integral) and not isinstance(value, bool):
        return int(value)
    if isinstance(value, str) and re.fullmatch(r"[+-]?[0-9]+", value.strip()):
        return int(value.strip())
    raise _bad(key, value, "pass a whole number, such as '8'")


def _crs_value(key, value):
    """One CRS value: an int, or text ('4326' is an int SRID). Anything else is no CRS."""
    if isinstance(value, numbers.Integral) and not isinstance(value, bool):
        return int(value)
    if isinstance(value, str) and value.strip():
        text = value.strip()
        return int(text) if re.fullmatch(r"[0-9]+", text) else text
    raise _bad(
        key, value, "pass a CRS as text, such as '4326', 'EPSG:4326' or 'OGC:CRS84'"
    )


def _source_crs(key, value):
    """One CRS for every column, or a JSON object of column -> CRS ('{"g": "EPSG:27700"}'). A PROJJSON text has a
    "type" member and stays one CRS."""
    crs = _crs_value(key, value)
    if isinstance(crs, str) and crs.startswith("{"):
        try:
            parsed = json.loads(crs)
        except ValueError:
            return crs
        if isinstance(parsed, dict) and "type" not in parsed:
            return parsed
    return crs


def _cols(key, value) -> list:
    if isinstance(value, str):
        return [c.strip() for c in value.split(",") if c.strip()]
    if (
        isinstance(value, (list, tuple))
        and value
        and all(isinstance(c, str) for c in value)
    ):
        return [c.strip() for c in value]
    raise _bad(key, value, "pass column names as text, such as 'g' or 'g, h'")


def _as_text(key, value) -> str:
    if isinstance(value, os.PathLike):
        value = os.fspath(value)
    if isinstance(value, str) and value:
        return value
    raise _bad(key, value, "pass text")


# .option() key -> (keyword, converter). Keys are camelCase, like the *_gbx readers (Decision 10).
_OPTIONS = {
    "dropCrsCol": ("drop_crs_col", _bool),
    "toCrs": ("to_crs", _crs_value),
    "dropBbox": ("drop_bbox", _bool),
    "sourceCrs": ("source_crs", _source_crs),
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
    """``reader(spark).option("dropCrsCol", "true").load(path)``: gbx_geoparquet_read with string options.

    Keys are the camelCase names of the keywords (``dropCrsCol``, ``toCrs``, ``dropBbox``, ``sourceCrs``,
    ``asGeography``, ``geometryCols``, ``filterRegex``, ``sampleFiles``, ``stream``, ``schemaLocation``), matched
    without regard to case as Spark's are. Values are strings, as Spark readers take them: ``'true'``, ``'4326'``,
    ``'EPSG:4326'``, ``'g, h'``. ``sourceCrs`` is one CRS for every column, or a JSON object that maps columns
    (``'{"g": "EPSG:27700"}'``); a PROJJSON text stays one CRS. A value that cannot be converted raises
    GeoParquetError with a Fix when set at ``load``, and so does every refusal of gbx_geoparquet_read.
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
    """A reader builder: ``reader(spark).option("toCrs", "4326").load(path)``. See GeoParquetReader."""
    return GeoParquetReader(spark)


# ---- evaluate ------------------------------------------------------------------------------------------------------
def gbx_geoparquet_evaluate(
    spark, path: str, *, target: Optional[str] = None, validate: bool = False, validate_rows: int = 10000,
    sample_files: int = 64, filter_regex: str = ".*",
):  # fmt: skip
    """Say how a GeoParquet file or folder loads, from its footers alone. One row per finding, the verdict last.

    The result has the columns ``severity`` (error, warn or info), ``check``, ``message`` and ``fix``. The last row
    has ``check = 'verdict'``: NATIVE (Spark reads it right alone), GEOBRIX (only gbx_geoparquet_read does) or FAIL
    (neither).

    Arguments:
        path: a file or a folder of part files on a Volume or a local disk.
        target: None checks against this runtime; 'arcgis' adds the checks for opening the file in ArcGIS.
        validate: True also samples ``st_isvalid`` on the columns whose CRS is an authority code.
        validate_rows: how many rows ``validate`` samples per column; 1 or more. Default 10000.
        sample_files: how many footers are read (-1 for all). A folder with fewer files is read whole.
        filter_regex: look only at the files whose path matches this regex. Default: every file.

    Raises:
        GeoParquetError, with a Fix, for a wrong argument type or value (``target`` other than None or 'arcgis',
        ``validate_rows`` or ``sample_files`` below 1, a ``filter_regex`` that is no regex). A problem in the data
        is a finding, not an error.
    """
    from databricks.labs.gbx.geoparquet._evaluate import evaluate, to_dataframe
    from databricks.labs.gbx.geoparquet._plan import ReadOptions

    _session(spark)
    path = _path("path", path)
    validate = _flag("validate", validate)
    validate_rows = _count("validate_rows", validate_rows)
    sample_files = _count("sample_files", sample_files)
    # evaluate() checks target and validate_rows first, but reads the runtime's memory cap before these two
    ReadOptions(sample_files=sample_files, filter_regex=filter_regex).validate()
    findings = evaluate(spark, path, target=target, validate=validate, validate_rows=validate_rows,
                        sample_files=sample_files, filter_regex=filter_regex)  # fmt: skip
    return to_dataframe(spark, findings)


# ---- write ---------------------------------------------------------------------------------------------------------
def _source(source):
    if isinstance(source, os.PathLike):
        source = os.fspath(source)
    if isinstance(source, str) and source:
        return source
    if hasattr(source, "schema") and hasattr(source, "agg"):
        return source
    raise GeoParquetError(
        f"source={source!r} is no DataFrame, table name or Delta path. "
        "Fix: pass a DataFrame, a table name ('catalog.schema.table') or a Delta path"
    )


def _crs_cols(value) -> Optional[dict]:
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
    """Write ``source`` to the folder ``path`` as GeoParquet part files, and return what was written.

    The destination is a Volume path or a local path. A cloud URI (``s3://``, ``abfss://``, ``gs://``) is refused:
    the writer runs on Python workers that hold no storage credentials, and Volumes are the governed path. Write to
    a Volume, then copy the folder.

    Arguments:
        source: a DataFrame, a table name ('catalog.schema.table') or a Delta path.
        path: the output folder (Volume or local). It holds only part files the writer made.
        version: '2.0' (the default) or '1.1'. ``profile='arcgis'`` defaults to '1.1'.
        profile: None, or 'arcgis' to write what ArcGIS opens (no covering column).
        mode: 'errorifexists' (default) refuses a folder that holds files; 'overwrite' replaces its Parquet files.
        bbox: True (default) adds a covering bbox column and names it in the ``geo`` key.
        bbox_type: 'double' (default, exact) or 'float'. 'float' rounds each bound outward, so the covering
            always contains its geometry. ``profile='arcgis'`` writes no covering and ignores ``bbox`` and
            ``bbox_type``, with a note in the result.
        compression: 'snappy' (default), 'zstd', 'gzip' or 'none'.
        geometry_cols: the columns to write as geometry (a name, or a list, tuple or set). Default: every
            GEOMETRY and GEOGRAPHY column.
        crs_cols: a dict of geometry column -> the column that holds its CRS text. Default: ``<g>_srid_proj``.
        sort_col: a grid-cell column to range-partition and sort the rows by, so a part file covers one area.
        max_records_per_file: split a part file after this many rows (1 or more). Default: one part per Spark task.
        row_group_bytes: the Parquet row-group size in bytes (1 or more). Default: Spark's (128 MiB).
        version_as_of, timestamp_as_of: read an earlier version of a table or Delta path ``source``.

    Returns:
        ``{"path", "version", "files", "rows", "bytes", "notes"}``; ``notes`` lists what the writer changed or
        ignored.

    Raises:
        GeoParquetError, with a Fix, for: a wrong argument type or value; a cloud URI ``path``; a ``path`` that is a
        file, or holds files under ``mode='errorifexists'``; ``mode='overwrite'`` on a Delta table (a folder with
        ``_delta_log``) or on a folder with Parquet files in sub-folders; a geometry column of type
        ``GEOMETRY(ANY)`` (cast it to ``GEOMETRY(<srid>)`` first); a column the profile cannot write; a part file
        that fails its check after patching (nothing is published then).
    """
    from databricks.labs.gbx.geoparquet._plan import geometry_cols_tuple
    from databricks.labs.gbx.geoparquet._write import WriteOptions, write

    _session(spark)
    source = _source(source)
    path = _path("path", path)
    options = WriteOptions(
        version=version, profile=profile, mode=mode, bbox=_flag("bbox", bbox), compression=compression,
        geometry_cols=geometry_cols_tuple(geometry_cols), crs_cols=_crs_cols(crs_cols),
        sort_col=_path("sort_col", sort_col, optional=True), max_records_per_file=_count("max_records_per_file", max_records_per_file),
        row_group_bytes=_count("row_group_bytes", row_group_bytes), bbox_type=bbox_type,
    )  # fmt: skip
    return write(
        spark,
        source,
        path,
        options,
        version_as_of=version_as_of,
        timestamp_as_of=timestamp_as_of,
    )
