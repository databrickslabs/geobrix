"""stream=True: an Auto Loader reader with the GeoBrix schema, then the batch column operations.

Local Spark has no cloudFiles source, so a recorder stands in for ``spark.readStream``. It checks the options and
schema GeoBrix passes, and it reads the same files as a batch, so the column operations run for real.
"""

import shutil

import pytest

from databricks.labs.gbx.geoparquet._caps import StaticCaps
from databricks.labs.gbx.geoparquet._plan import ReadOptions
from databricks.labs.gbx.geoparquet._read import read_stream
from databricks.labs.gbx.geoparquet.errors import GeoParquetError

pytestmark = pytest.mark.usefixtures("no_backoff_sleep")
CAP = 64 * 1024 * 1024


class _StreamRecorder:
    def __init__(self, spark):
        self.spark, self.calls, self._schema = spark, [], None

    def format(self, f):
        self.calls.append(("format", f))
        return self

    def option(self, k, v):
        self.calls.append(("option", k, v))
        return self

    def schema(self, s):
        self.calls.append(("schema", s))
        self._schema = s
        return self

    def load(self, path):
        self.calls.append(("load", path))
        return self.spark.read.schema(self._schema).parquet(path)


class _Session:
    def __init__(self, spark):
        self._spark, self.readStream = spark, _StreamRecorder(spark)

    def __getattr__(self, name):
        return getattr(self._spark, name)


@pytest.fixture
def landing(tmp_path, fixtures_dir):
    d = tmp_path / "landing"
    d.mkdir()
    for i in range(2):
        shutil.copy(
            fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet",
            d / f"part-{i}.parquet",
        )
    return d


def test_stream_passes_the_plan_schema_to_auto_loader(spark, landing):
    from databricks.labs.gbx.bench import product_stand_ins as psi

    names = psi.register(spark, ["st_geomfromwkb(g, 1)"])
    session = _Session(spark)
    try:
        opts = ReadOptions(stream=True, schema_location="/chk/roads").validate()
        sdf = read_stream(session, str(landing), opts, caps=StaticCaps(), cap_bytes=CAP)
        rows = sdf.collect()
    finally:
        psi.drop(spark, names)
    calls = session.readStream.calls
    assert calls[:3] == [
        ("format", "cloudFiles"),
        ("option", "cloudFiles.format", "parquet"),
        ("option", "cloudFiles.schemaLocation", "/chk/roads"),
    ]
    assert calls[3] == (
        "schema",
        "`id` INT, `kind` STRING, `g` BINARY, `bbox` STRUCT<`xmin`: DOUBLE, "
        "`ymin`: DOUBLE, `xmax`: DOUBLE, `ymax`: DOUBLE>",
    )
    assert calls[4] == ("load", str(landing))
    assert sdf.columns == ["id", "kind", "g", "g_srid_proj", "bbox"] and len(rows) == 8
    assert sdf.schema["g"].metadata["geoparquet"]["version"] == "1.1.0"


def test_stream_refuses_an_empty_folder_and_a_filter(spark, tmp_path, landing):
    empty = tmp_path / "empty"
    empty.mkdir()
    with pytest.raises(
        GeoParquetError, match="start the stream after the first file lands"
    ):
        read_stream(
            _Session(spark),
            str(empty),
            ReadOptions(stream=True),
            caps=StaticCaps(),
            cap_bytes=CAP,
        )
    with pytest.raises(GeoParquetError, match="Auto Loader reads the whole folder"):
        read_stream(
            _Session(spark),
            str(landing),
            ReadOptions(stream=True, filter_regex=r".*0\.parquet$"),
            caps=StaticCaps(),
            cap_bytes=CAP,
        )


def test_stream_reports_an_unlistable_path_through_the_plan(spark):
    with pytest.raises(GeoParquetError, match="Fix:"):
        read_stream(
            _Session(spark),
            "ftp://host/landing",
            ReadOptions(stream=True),
            caps=StaticCaps(),
            cap_bytes=CAP,
        )
