"""The public GeoParquet API: signatures, the .option() builder, argument checks and lazy imports."""

import inspect
import json
import pathlib
import shutil
import subprocess
import sys
import warnings
from unittest import mock

import numpy as np
import pytest

import databricks.labs.gbx.geoparquet as gpq
from databricks.labs.gbx.geoparquet import functions
from databricks.labs.gbx.geoparquet.errors import GeoParquetError, GeoParquetWarning

pytestmark = pytest.mark.usefixtures("no_backoff_sleep")


class _Frame:
    """What a write source needs to look like before any Spark work: a DataFrame-shaped object."""

    schema = None

    def agg(self, *a):
        raise AssertionError("no Spark work expected")


def _params(fn):
    return [p for p in inspect.signature(fn).parameters]


def test_signatures_follow_the_design():
    assert _params(gpq.gbx_geoparquet_read) == [
        "spark", "path", "drop_crs_col", "to_crs", "drop_bbox", "source_crs", "as_geography", "geometry_cols",
        "filter_regex", "sample_files", "stream", "schema_location"]  # fmt: skip
    assert _params(gpq.gbx_geoparquet_evaluate) == [
        "spark", "path", "target", "validate", "validate_rows", "sample_files", "filter_regex"]  # fmt: skip
    assert _params(gpq.gbx_geoparquet_write) == [
        "spark", "source", "path", "version", "profile", "mode", "bbox", "bbox_type", "compression", "geometry_cols",
        "crs_cols", "sort_col", "max_records_per_file", "row_group_bytes", "version_as_of", "timestamp_as_of"]  # fmt: skip
    assert set(gpq.__all__) == {"gbx_geoparquet_read", "reader", "GeoParquetReader", "gbx_geoparquet_evaluate",
                                "gbx_geoparquet_write", "GeoParquetError", "GeoParquetWarning"}  # fmt: skip
    assert gpq.GeoParquetError is GeoParquetError
    assert gpq.GeoParquetWarning is GeoParquetWarning
    assert (
        inspect.signature(gpq.gbx_geoparquet_write).parameters["bbox_type"].default
        == "double"
    )
    assert (
        inspect.signature(gpq.gbx_geoparquet_write).parameters["version"].default
        is None
    )


def test_reader_option_mapping(monkeypatch):
    seen = {}
    monkeypatch.setattr(
        functions,
        "_read",
        lambda spark, path, kw, stacklevel: seen.update(path=path, **kw),
    )
    (gpq.reader("SPARK").option("dropCrsCol", "true").option("toCrs", "4326").option("geometryCols", "g, h")
     .option("sampleFiles", "8").option("sourceCrs", "EPSG:27700").option("DROPBBOX", "False")
     .options(asGeography=True, filterRegex=r".*\.parquet$").load("/Volumes/a/b/c/roads"))  # fmt: skip
    assert seen == {"path": "/Volumes/a/b/c/roads", "drop_crs_col": True, "to_crs": 4326, "geometry_cols": ["g", "h"],
                    "sample_files": 8, "source_crs": "EPSG:27700", "drop_bbox": False, "as_geography": True,
                    "filter_regex": r".*\.parquet$"}  # fmt: skip
    assert set(functions.OPTION_KEYS) == {"dropCrsCol", "toCrs", "dropBbox", "sourceCrs", "asGeography",
                                          "geometryCols", "filterRegex", "sampleFiles", "stream", "schemaLocation"}  # fmt: skip
    assert set(functions.OPTION_KEYS.values()) <= set(_params(gpq.gbx_geoparquet_read))


@pytest.mark.parametrize(
    "key, value, match",
    [
        ("dropCrs", "true", "unknown option 'dropCrs'"),
        ("dropCrsCol", "yes", "pass 'true' or 'false'"),
        ("sampleFiles", "many", "pass a whole number"),
    ],
)
def test_reader_option_errors(key, value, match):
    with pytest.raises(GeoParquetError, match=match):
        gpq.reader(None).option(key, value).load("/p")


@pytest.mark.parametrize(
    "key, value, match",
    [
        ("geometryCols", 5, "pass column names as text"),
        ("geometryCols", ["g", 5], "pass column names as text"),
        ("toCrs", "\u00b2", "Fix"),
        ("toCrs", "garbage", "to_crs takes.*Fix"),
        ("toCrs", None, "pass a CRS"),
        (
            "toCrs",
            '{"type": "GeographicCRS", "name": "x"}',
            "to_crs needs an int SRID.*Fix",
        ),
        ("toCrs", 'PROJCS["x"]', "to_crs.*Fix"),
        ("sourceCrs", None, "pass a CRS"),
        ("sourceCrs", '{"g": null}', "source_crs\\['g'\\] is None.*Fix"),
        ("sampleFiles", "1_0", "pass a whole number"),
        ("sampleFiles", "8.0", "pass a whole number"),
        ("sampleFiles", None, "pass a whole number"),
        ("sampleFiles", True, "pass a whole number"),
        ("filterRegex", None, "pass text"),
        ("filterRegex", 5, "pass text"),
        ("schemaLocation", None, "pass text"),
        ("dropBbox", None, "pass 'true' or 'false'"),
        ("stream", 1, "pass 'true' or 'false'"),
    ],
)
def test_reader_option_values_are_refused_with_a_fix(key, value, match):
    with pytest.raises(GeoParquetError, match=match):
        gpq.reader("S").option(key, value).load("/p")


@pytest.mark.parametrize(
    "key, value, expected",
    [
        ("dropCrsCol", "True", True),
        ("dropCrsCol", "TRUE", True),
        ("dropCrsCol", " false ", False),
        ("dropCrsCol", np.True_, True),
        ("asGeography", False, False),
        ("sampleFiles", "-1", -1),
        ("sampleFiles", np.int64(8), 8),
        ("toCrs", np.int64(4326), 4326),
        ("toCrs", "OGC:CRS84", "OGC:CRS84"),
        ("sourceCrs", 27700, 27700),
        ("sourceCrs", "27700", 27700),
        ("sourceCrs", '{"g": "EPSG:27700", "h": 4326}', {"g": "EPSG:27700", "h": 4326}),
        (
            "sourceCrs",
            '{"type": "GeographicCRS", "name": "x"}',
            '{"type": "GeographicCRS", "name": "x"}',
        ),
        ("geometryCols", "g", ["g"]),
        ("geometryCols", " g ,, h ", ["g", "h"]),
        ("geometryCols", ("g", "h"), ["g", "h"]),
        ("filterRegex", r".*\.parquet$", r".*\.parquet$"),
        ("schemaLocation", pathlib.Path("/chk"), "/chk"),
    ],
)
def test_reader_option_converters(key, value, expected):
    name, convert = functions._OPTIONS[key]
    assert convert(key, value) == expected


def test_reader_option_source_crs_map_reaches_the_read(monkeypatch):
    seen = {}
    monkeypatch.setattr(
        functions, "_read", lambda spark, path, kw, stacklevel: seen.update(kw)
    )
    gpq.reader("S").option("sourceCrs", '{"g": "EPSG:27700"}').load("/p")
    assert seen == {"source_crs": {"g": "EPSG:27700"}}


@pytest.mark.parametrize(
    "kwargs, match",
    [
        ({"sample_files": 0}, "sample_files"),
        ({"source_crs": {"g": None}}, "source_crs\\['g'\\] is None.*Fix"),
        ({"schema_location": "/chk"}, "schema_location is for stream=True only"),
        ({"geometry_cols": []}, "geometry_cols=\\[\\] is no list of names.*Fix"),
        ({"geometry_cols": 3}, "geometry_cols=3 is no list.*Fix"),
        ({"geometry_cols": [1]}, "is no list of names.*Fix"),
        ({"drop_crs_col": "false"}, "drop_crs_col='false'.*Fix"),
        ({"stream": 1}, "stream=1.*Fix"),
        ({"to_crs": 4326.5}, "Fix"),
        ({"filter_regex": 5}, "filter_regex"),
        ({"schema_location": 5, "stream": True}, "schema_location=5.*Fix"),
    ],
)
def test_read_arguments_are_checked_before_spark(kwargs, match):
    with pytest.raises(GeoParquetError, match=match):
        gpq.gbx_geoparquet_read("S", "/p", **kwargs)


@pytest.mark.parametrize("path", [None, 5, ""])
def test_read_refuses_a_path_that_is_no_text(path):
    with pytest.raises(GeoParquetError, match=r"path=.*Fix"):
        gpq.gbx_geoparquet_read("S", path)


def test_read_accepts_what_the_internals_accept(monkeypatch):
    from databricks.labs.gbx.geoparquet import _read

    seen = {}
    monkeypatch.setattr(_read, "read_batch", lambda spark, path, options, *, stacklevel=2: seen.update(
        path=path, options=options))  # fmt: skip
    gpq.gbx_geoparquet_read("S", pathlib.Path("/Volumes/a/b/c"), sample_files=np.int64(8), to_crs=np.int64(4326),
                            drop_bbox=np.True_, drop_crs_col=np.False_, geometry_cols={"g"}, source_crs=np.int64(27700))  # fmt: skip
    o = seen["options"]
    assert seen["path"] == "/Volumes/a/b/c" and type(seen["path"]) is str
    assert (o.sample_files, o.to_crs, o.drop_bbox, o.drop_crs_col) == (
        8,
        4326,
        True,
        False,
    )
    assert (
        type(o.sample_files) is int
        and type(o.to_crs) is int
        and o.geometry_cols == ("g",)
    )


def test_read_without_a_session_says_so():
    with pytest.raises(GeoParquetError, match="no SparkSession.*Fix"):
        gpq.gbx_geoparquet_read(None, "/p")


@pytest.mark.parametrize(
    "kwargs, match",
    [
        ({"validate": "true"}, "validate='true'.*Fix"),
        ({"validate_rows": 0}, "validate_rows"),
        ({"validate_rows": "5"}, "validate_rows"),
        ({"target": "esri"}, "target='esri'.*Fix"),
        ({"sample_files": 0}, "sample_files"),
        ({"filter_regex": 3}, "filter_regex"),
    ],
)
def test_evaluate_arguments_are_checked_before_spark(kwargs, match):
    with pytest.raises(GeoParquetError, match=match):
        gpq.gbx_geoparquet_evaluate("S", "/p", **kwargs)


def test_evaluate_accepts_what_the_internals_accept(monkeypatch):
    from databricks.labs.gbx.geoparquet import _evaluate

    seen = {}

    def fake(spark, path, **kw):
        seen.update(path=path, **kw)
        return []

    monkeypatch.setattr(_evaluate, "evaluate", fake)
    monkeypatch.setattr(_evaluate, "to_dataframe", lambda spark, findings: "DF")
    out = gpq.gbx_geoparquet_evaluate("S", pathlib.Path("/p"), validate_rows=np.int64(5), sample_files=np.int64(3),
                                      validate=np.True_)  # fmt: skip
    assert out == "DF"
    assert seen == {"path": "/p", "target": None, "validate": True, "validate_rows": 5, "sample_files": 3,
                    "filter_regex": ".*"}  # fmt: skip
    assert type(seen["validate_rows"]) is int


def test_write_refuses_a_cloud_uri_before_spark():
    with pytest.raises(GeoParquetError, match="writes to a Volume path"):
        gpq.gbx_geoparquet_write("S", _Frame(), "s3://bucket/out")


@pytest.mark.parametrize(
    "kwargs, match",
    [
        ({"bbox": "true"}, "bbox='true'.*Fix"),
        ({"bbox_type": "half"}, "bbox_type='half'.*Fix"),
        ({"mode": "append"}, "mode='append'.*Fix"),
        ({"compression": 3}, "compression=3.*Fix"),
        ({"profile": "esri"}, "profile='esri'.*Fix"),
        ({"bbox": None}, "bbox=None.*Fix"),
        ({"mode": None}, "mode=None.*pass 'errorifexists' or 'overwrite'"),
        ({"version": True}, "version=True.*'2.0'.*'1.1'"),
        ({"version": "3.0"}, "version='3.0'.*'2.0'.*'1.1'"),
        ({"version": 3}, "version=3.*'2.0'.*'1.1'"),
        ({"geometry_cols": []}, "geometry_cols=\\[\\] is no list of names.*Fix"),
        ({"geometry_cols": 7}, "geometry_cols=7.*Fix"),
        ({"crs_cols": "g_srid"}, "crs_cols='g_srid'.*Fix"),
        ({"crs_cols": {"g": 1}}, "crs_cols=.*Fix"),
        ({"sort_col": 4}, "sort_col=4.*Fix"),
        ({"max_records_per_file": 0}, "max_records_per_file"),
        ({"row_group_bytes": "big"}, "row_group_bytes"),
    ],
)
def test_write_arguments_are_checked_before_spark(kwargs, match):
    with pytest.raises(GeoParquetError, match=match):
        gpq.gbx_geoparquet_write("S", _Frame(), "/Volumes/c/s/v/out", **kwargs)


def test_write_without_a_session_says_so():
    with pytest.raises(GeoParquetError, match="no SparkSession.*Fix"):
        gpq.gbx_geoparquet_write(None, _Frame(), "/Volumes/c/s/v/out")


@pytest.mark.parametrize("source", [None, 5, ["a"]])
def test_write_refuses_a_source_that_is_no_frame_or_table(source):
    with pytest.raises(GeoParquetError, match=r"source=.*Fix"):
        gpq.gbx_geoparquet_write("S", source, "/Volumes/c/s/v/out")


def test_write_refuses_a_path_that_is_no_text():
    with pytest.raises(GeoParquetError, match=r"path=None.*Fix"):
        gpq.gbx_geoparquet_write("S", _Frame(), None)


def test_write_returns_what_the_writer_returns(monkeypatch):
    from databricks.labs.gbx.geoparquet import _write

    seen = {}

    def fake(spark, source, path, options, **kw):
        seen.update(options=options, kw=kw, path=path)
        return {"path": path}

    monkeypatch.setattr(_write, "write", fake)
    out = gpq.gbx_geoparquet_write("S", "cat.sch.t", "/Volumes/c/s/v/out", bbox_type="float", geometry_cols="g",
                                   version_as_of=3)  # fmt: skip
    assert out == {"path": "/Volumes/c/s/v/out"}
    assert seen["options"].bbox_type == "float" and seen["options"].geometry_cols == (
        "g",
    )
    assert seen["kw"] == {"version_as_of": 3, "timestamp_as_of": None}


@pytest.fixture()
def real_chain(monkeypatch, fixtures_dir, tmp_path):
    """The real read_batch / read_stream -> _plan_for -> warn_for chain; only the Spark and runtime probes are stubbed."""
    from databricks.labs.gbx.ds import file_gbx
    from databricks.labs.gbx.geoparquet import _caps, _plan, _read
    from databricks.labs.gbx.geoparquet._caps import StaticCaps

    folder = tmp_path / "landing"
    folder.mkdir()
    shutil.copyfile(
        fixtures_dir / "extra" / "gpq11_srid0_rowmeta.parquet", folder / "a.parquet"
    )
    monkeypatch.setattr(_caps, "caps_for", lambda spark: StaticCaps())
    monkeypatch.setattr(file_gbx, "report_detected_cap", lambda spark: 64 * 1024 * 1024)
    monkeypatch.setattr(
        _read, "build_plan", lambda spark, *a, **kw: _plan.build_plan(None, *a, **kw)
    )
    monkeypatch.setattr(_read, "read_planned", lambda spark, plan, options: "DF")
    monkeypatch.setattr(_read, "apply_ops", lambda spark, df, outputs, needs: "STREAM")
    return str(folder)


def _caller_of(call):
    # the warning must name this file: the frame of the code that called the public function
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        call()
    return [w.filename for w in record if issubclass(w.category, GeoParquetWarning)]


def test_read_warnings_point_at_the_users_call_through_every_route(real_chain):
    spark = mock.MagicMock()
    routes = [
        lambda: gpq.gbx_geoparquet_read(spark, real_chain),
        lambda: gpq.reader(spark).load(real_chain),
        lambda: gpq.gbx_geoparquet_read(spark, real_chain, stream=True),
        lambda: gpq.reader(spark).option("stream", "true").load(real_chain),
    ]
    for route in routes:
        assert _caller_of(route) == [__file__]


def test_a_dir_listing_names_each_export_once():
    # load two names first: __getattr__ caches each one in the module globals
    gpq.gbx_geoparquet_read, gpq.reader  # noqa: B018
    listed = dir(gpq)
    assert len(listed) == len(set(listed))
    assert set(gpq.__all__) <= set(listed)


def test_stream_read_goes_to_read_stream(monkeypatch):
    from databricks.labs.gbx.geoparquet import _read

    monkeypatch.setattr(
        _read,
        "read_stream",
        lambda spark, path, options, *, stacklevel=2: ("stream", options),
    )
    kind, options = gpq.gbx_geoparquet_read(
        "S", "/p", stream=True, schema_location="/chk"
    )
    assert kind == "stream" and options.schema_location == "/chk"


def test_evaluate_returns_the_four_columns(spark, fixtures_dir):
    df = gpq.gbx_geoparquet_evaluate(
        spark, str(fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet")
    )
    assert df.columns == ["severity", "check", "message", "fix"]
    assert df.collect()[-1]["check"] == "verdict"


def test_importing_the_package_is_lazy():
    code = (
        "import json, sys; import databricks.labs.gbx.geoparquet as m; "
        "print(json.dumps(sorted(k for k in sys.modules if k.split('.')[0] in ('pyspark', 'pyarrow', 'shapely') "
        "or k.startswith('databricks.labs.gbx.geoparquet.'))))"
    )
    out = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=300
    )
    assert out.returncode == 0, out.stderr
    assert json.loads(out.stdout.strip().splitlines()[-1]) == []
