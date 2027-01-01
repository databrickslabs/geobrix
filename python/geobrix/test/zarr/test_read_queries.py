"""How many driver queries the planning of one managed-store read issues.

On Serverless a manifest query costs about a second of round trips whatever it reads (the
statement, the schema, the action), so a read of a few MB that planned through 14 of them took
12-14 s. These tests pin the count: the table properties, the history, the metadata rows (a
tag read checks its tag there), the rows of every coordinate array in one query, and the rows
of the variables in one; and one SELECT statement of the version for all three.
"""

import uuid

import numpy as np
import pytest

pytest.importorskip("zarr")
xr = pytest.importorskip("xarray")
pd = pytest.importorskip("pandas")

from databricks.labs.gbx.zarr import (  # noqa: E402
    gbx_zarr_read,
    gbx_zarr_tag,
    gbx_zarr_write,
)
from databricks.labs.gbx.zarr.errors import ZarrVersionUnavailable  # noqa: E402

VARIABLES = ("prmsl", "u10", "v10")
LEADS = np.arange(0, 25, 6)
RUNS = pd.to_datetime(["2024-09-24T00", "2024-09-25T00"])
LAT = np.array([30.0, 29.5, 29.0])
LON = np.array([-90.0, -89.5, -89.0, -88.5])
DIMS = ("init_time", "lead_time", "member", "latitude", "longitude")
SHAPE = (len(RUNS), len(LEADS), 2, len(LAT), len(LON))


def _values(k):
    return (
        np.arange(np.prod(SHAPE), dtype="float32").reshape(SHAPE) + 1000 * k
    ).astype("float32")


@pytest.fixture(scope="module")
def forecast_table(spark_delta, tmp_path_factory):
    """A managed GEFS-shaped store (runs x leads x members x lat x lon, three variables; a chunk a
    run and member), tagged ``first``."""
    table = f"default.zq_{uuid.uuid4().hex[:8]}"
    ds = xr.Dataset(
        {v: (DIMS, _values(k)) for k, v in enumerate(VARIABLES)},
        coords={
            "init_time": RUNS.values,
            "lead_time": pd.to_timedelta(LEADS, unit="h").values,
            "member": np.arange(SHAPE[2]),
            "latitude": LAT,
            "longitude": LON,
        },
    )
    attrs = {
        "init_time": {"standard_name": "forecast_reference_time"},
        "lead_time": {"standard_name": "forecast_period"},
    }
    chunks = {
        "init_time": 1,
        "lead_time": len(LEADS),
        "member": 1,
        "latitude": 3,
        "longitude": 4,
    }
    root = tmp_path_factory.mktemp("zq") / "cube"
    gbx_zarr_write(
        ds,
        table,
        mode="create",
        root=str(root),
        attrs=attrs,
        chunks=chunks,
        spark=spark_delta,
    )
    gbx_zarr_tag(spark_delta, table, "first")
    yield table
    spark_delta.sql(f"DROP TABLE IF EXISTS {table}")


def _count_actions(monkeypatch):
    """Every Spark action the driver runs (``collect``, which ``first`` ends in, ``toArrow``, ``toPandas``)."""
    from pyspark.sql.classic.dataframe import DataFrame as ClassicDataFrame

    actions = []
    for name in ("collect", "toArrow", "toPandas"):
        real = getattr(ClassicDataFrame, name)

        def counting(self, *a, _real=real, _name=name, **k):
            actions.append(_name)
            return _real(self, *a, **k)

        monkeypatch.setattr(ClassicDataFrame, name, counting)
    return actions


VALID = (
    "2024-09-25T06"  # run 24T00 + 30 h is past the leads; 25T00 + 6 h is the one pair
)
READS = {
    "blocks of a tag": dict(version_as_of="tag:first"),
    "a valid hour of a tag": dict(
        sel={"valid_time": VALID}, output="table", version_as_of="tag:first"
    ),
    "a valid hour of the latest": dict(sel={"valid_time": VALID}, output="table"),
    "a box of the latest": dict(sel={"latitude": slice(30.0, 29.5)}, output="table"),
}


def _count_sql(monkeypatch, spark):
    """Every ``spark.sql`` statement (on Spark Connect each is a round trip before its action)."""
    statements = []
    real = spark.sql

    def counting(query, *a, **k):
        statements.append(" ".join(query.split()))
        return real(query, *a, **k)

    monkeypatch.setattr(spark, "sql", counting)  # on the session, as test_manifest does
    return statements


@pytest.mark.parametrize("name", list(READS))
def test_a_read_plans_with_five_queries(spark_delta, forecast_table, monkeypatch, name):
    """Props, history, metadata (with the tag check), all coordinate rows, all variable rows;
    three statements: SHOW TBLPROPERTIES, DESCRIBE HISTORY and one SELECT of the version.
    """
    from databricks.labs.gbx.zarr._manifest import snapshot

    latest = snapshot(
        spark_delta, forecast_table
    ).read_at  # a tag is read at the latest too
    actions = _count_actions(monkeypatch)
    statements = _count_sql(monkeypatch, spark_delta)
    df = gbx_zarr_read(spark_delta, forecast_table, **READS[name])
    planned = list(actions)
    assert len(planned) <= 5, planned
    q = ".".join(f"`{p}`" for p in forecast_table.split("."))
    assert statements[:2] == [
        f"SHOW TBLPROPERTIES {q}",
        f"DESCRIBE HISTORY {q} LIMIT 64",
    ], statements
    # one SELECT, of one pinned version, for the metadata, coordinate and variable rows
    (select,) = statements[2:]
    assert select.startswith("SELECT ") and select.endswith(
        f" FROM {q} VERSION AS OF {latest}"
    ), select
    rows = df.collect()
    assert rows  # the read still reads


def test_a_valid_hour_read_returns_the_pair_of_every_variable(
    spark_delta, forecast_table
):
    rows = gbx_zarr_read(
        spark_delta,
        forecast_table,
        sel={"valid_time": VALID},
        output="table",
        version_as_of="tag:first",
    ).collect()
    assert len(rows) == SHAPE[2] * len(LAT) * len(LON)
    want = {v: _values(k)[1, 1] for k, v in enumerate(VARIABLES)}  # run 25T00, lead 6 h
    for r in rows:
        i, j = list(LAT).index(r["latitude"]), list(LON).index(r["longitude"])
        for v in VARIABLES:
            assert r[v] == want[v][r["member"], i, j]


def test_blocks_of_every_variable_are_read(spark_delta, forecast_table):
    rows = gbx_zarr_read(
        spark_delta, forecast_table, version_as_of="tag:first"
    ).collect()
    per = {v: sum(1 for r in rows if r["variable"] == v) for v in VARIABLES}
    assert per == {
        v: SHAPE[0] * SHAPE[2] for v in VARIABLES
    }  # a block a run and member


def test_a_tag_that_does_not_exist_still_raises(spark_delta, forecast_table):
    with pytest.raises(ZarrVersionUnavailable) as ei:
        gbx_zarr_read(spark_delta, forecast_table, version_as_of="tag:nope")
    assert "tag 'nope' does not exist" in str(ei.value)


def _count_row_queries(monkeypatch):
    """The arrays of every manifest row query (``_manifest.read_rows``), one entry a query."""
    from databricks.labs.gbx.zarr import _manifest

    real, queries = _manifest.read_rows, []

    def counting(spark, snap, **kw):
        queries.append(sorted(kw.get("arrays") or []))
        return real(spark, snap, **kw)

    monkeypatch.setattr(_manifest, "read_rows", counting)
    return queries


@pytest.mark.parametrize("method", ["nearest", "bilinear"])
def test_a_sample_fetches_its_variables_rows_in_one_query(
    spark_delta, forecast_table, monkeypatch, method
):
    from databricks.labs.gbx.zarr import gbx_zarr_sample

    points = spark_delta.createDataFrame(
        [("a", "POINT(-89.7 29.8)"), ("b", "POINT(-88.9 29.2)")],
        "id STRING, geom STRING",
    )
    queries = _count_row_queries(monkeypatch)
    rows = gbx_zarr_sample(
        spark_delta,
        points,
        forecast_table,
        crs=4326,
        method=method,
        version_as_of="tag:first",
    ).collect()
    variable_queries = [q for q in queries if set(q) & set(VARIABLES)]
    assert variable_queries == [sorted(VARIABLES)], queries
    assert len(rows) == 2 * SHAPE[0] * SHAPE[1] * SHAPE[2]
    if (
        method == "nearest"
    ):  # point a's cell: latitude 30.0 (index 0), longitude -89.5 (index 1)
        for k, v in enumerate(VARIABLES):
            got = sorted(r[v] for r in rows if r["id"] == "a")
            assert got == sorted(_values(k)[:, :, :, 0, 1].ravel().tolist()), v


def test_a_tile_read_fetches_its_variables_rows_in_one_query(
    spark_delta, forecast_table, monkeypatch
):
    queries = _count_row_queries(monkeypatch)
    tiles = gbx_zarr_read(
        spark_delta,
        forecast_table,
        output="tiles",
        virtual_tiles=False,
        version_as_of="tag:first",
    ).collect()
    assert [q for q in queries if set(q) & set(VARIABLES)] == [
        sorted(VARIABLES)
    ], queries
    assert (
        len(tiles) == len(VARIABLES) * SHAPE[0] * SHAPE[1] * SHAPE[2]
    )  # a tile a plane


def test_a_pyramid_build_fetches_its_variables_rows_in_one_query(
    spark_delta, forecast_table, monkeypatch, tmp_path
):
    from databricks.labs.gbx.zarr import gbx_zarr_pyramid

    queries = _count_row_queries(monkeypatch)
    result = gbx_zarr_pyramid(
        spark_delta,
        forecast_table,
        str(tmp_path / "pyr.zarr"),
        tms="WebMercatorQuad",
        variables=list(VARIABLES),
        version_as_of="tag:first",
    )
    assert result["steps_written"]
    assert [q for q in queries if set(q) & set(VARIABLES)] == [
        sorted(VARIABLES)
    ], queries
