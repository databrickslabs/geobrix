"""The public GeoParquet API: signatures, the .option() builder, argument checks and lazy imports."""

import inspect
import json
import subprocess
import sys
import warnings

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
    "kwargs, match",
    [
        ({"sample_files": 0}, "sample_files"),
        ({"schema_location": "/chk"}, "schema_location is for stream=True only"),
        ({"geometry_cols": []}, "geometry_cols is empty"),
        ({"geometry_cols": 3}, "geometry_cols=3"),
        ({"drop_crs_col": "false"}, "drop_crs_col='false'.*Fix"),
        ({"stream": 1}, "stream=1.*Fix"),
        ({"to_crs": 4326.5}, "Fix"),
        ({"filter_regex": 5}, "filter_regex"),
        ({"schema_location": 5, "stream": True}, "schema_location=5.*Fix"),
    ],
)
def test_read_arguments_are_checked_before_spark(kwargs, match):
    with pytest.raises(GeoParquetError, match=match):
        gpq.gbx_geoparquet_read(None, "/p", **kwargs)


@pytest.mark.parametrize("path", [None, 5, ""])
def test_read_refuses_a_path_that_is_no_text(path):
    with pytest.raises(GeoParquetError, match=r"path=.*Fix"):
        gpq.gbx_geoparquet_read(None, path)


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
        gpq.gbx_geoparquet_evaluate(None, "/p", **kwargs)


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
        ({"version": 2.0}, "version=2.0.*Fix"),
        ({"version": "3.0"}, "version='3.0'.*Fix"),
        ({"geometry_cols": []}, "geometry_cols is empty"),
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
        gpq.gbx_geoparquet_write(None, _Frame(), "/Volumes/c/s/v/out", **kwargs)


def test_write_without_a_session_says_so():
    with pytest.raises(GeoParquetError, match="no SparkSession.*Fix"):
        gpq.gbx_geoparquet_write(None, _Frame(), "/Volumes/c/s/v/out")


@pytest.mark.parametrize("source", [None, 5, ["a"]])
def test_write_refuses_a_source_that_is_no_frame_or_table(source):
    with pytest.raises(GeoParquetError, match=r"source=.*Fix"):
        gpq.gbx_geoparquet_write(None, source, "/Volumes/c/s/v/out")


def test_write_refuses_a_path_that_is_no_text():
    with pytest.raises(GeoParquetError, match=r"path=None.*Fix"):
        gpq.gbx_geoparquet_write(None, _Frame(), None)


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


def test_read_warnings_point_at_the_users_call(monkeypatch):
    # a plan whose read warns: the wrapper adds no frame between the warning and the caller
    from databricks.labs.gbx.geoparquet import _read

    def planned(spark, path, options, *, stacklevel=2, **kw):
        warnings.warn(
            "column g: loads as GEOMETRY(0). Fix: pass source_crs",
            GeoParquetWarning,
            stacklevel=stacklevel,
        )
        return "DF"

    monkeypatch.setattr(_read, "read_batch", planned)
    with pytest.warns(GeoParquetWarning) as record:
        assert gpq.gbx_geoparquet_read("S", "/p") == "DF"
        assert gpq.reader("S").load("/p") == "DF"
    assert [w.filename for w in record] == [__file__, __file__]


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
