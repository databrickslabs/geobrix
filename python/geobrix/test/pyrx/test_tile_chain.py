"""tile_chain: a chain of light raster functions run on each row in one Python call per batch.

The rows hold it to the Column chain it replaces: the same pixels (a two-flight change chain over VRT mosaics: NoData,
a window of the older mosaic warped onto the newer grid, band math, NDVI and block resampling), one crossing to
Python instead of one per call, the SQL defaults for arguments left out, and a refusal that names the fix for a
function with no row function.
"""

import io
import json
import os
from contextlib import redirect_stdout
from test._volume_safe import open_raster

import numpy as np
import pytest
from pyspark.sql import functions as F
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx import register
from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA
from databricks.labs.gbx.rasterx import functions as rx
from databricks.labs.gbx.rasterx.helpers import tile_chain

UTM = "EPSG:26913"
X0, Y0 = 600000.0, 3500000.0
BRIGHT = json.dumps(
    {
        "calc": "(A + B + C) / 3",
        "A_index": 0,
        "A_band": 1,
        "B_index": 0,
        "B_band": 2,
        "C_index": 0,
        "C_band": 3,
    }
)
FUNCS = ["gbx_rst_fromfile", "gbx_rst_align_to", "gbx_rst_initnodata", "gbx_rst_ndvi", "gbx_rst_mapalgebra",
         "gbx_rst_resample_to_res", "gbx_rst_polygonize"]  # fmt: skip


def _flight(path, res, size, seed, nodata=None):
    """A 4-band uint8 GeoTIFF (red, green, blue, NIR) at ``res`` metres from (X0, Y0), with a black (0) corner."""
    rng = np.random.default_rng(seed)
    data = rng.integers(1, 255, size=(4, size, size), dtype="uint8")
    data[:, : size // 8, : size // 8] = 0
    prof = dict(driver="GTiff", width=size, height=size, count=4, dtype="uint8", crs=UTM, nodata=nodata,
                transform=from_origin(X0, Y0, res, res), tiled=True, blockxsize=128, blockysize=128, compress="deflate")  # fmt: skip
    with open_raster(path, "w", **prof) as dst:
        dst.write(data)
    return str(path)


def _vrt(path, member, res, size, nodata=None, extra=12):
    """A mosaic VRT of ``member`` that also names ``extra`` files that are not there (a mosaic names many members;
    GDAL opens only those a window reads)."""
    bands = []
    for b in range(1, 5):
        nd = f"<NoDataValue>{nodata}</NoDataValue>" if nodata is not None else ""
        srcs = [f'<ComplexSource><SourceFilename relativeToVRT="0">{member}</SourceFilename><SourceBand>{b}</SourceBand>'
                f'<SrcRect xOff="0" yOff="0" xSize="{size}" ySize="{size}"/><DstRect xOff="0" yOff="0" xSize="{size}" ySize="{size}"/></ComplexSource>']  # fmt: skip
        srcs += [f'<ComplexSource><SourceFilename relativeToVRT="0">{os.path.dirname(member)}/absent_{i}.tif</SourceFilename><SourceBand>{b}</SourceBand>'
                 f'<SrcRect xOff="0" yOff="0" xSize="64" ySize="64"/><DstRect xOff="{size + 64 * i}" yOff="0" xSize="64" ySize="64"/></ComplexSource>'
                 for i in range(extra)]  # fmt: skip
        bands.append(
            f'<VRTRasterBand dataType="Byte" band="{b}">{nd}{"".join(srcs)}</VRTRasterBand>'
        )
    xml = (f'<VRTDataset rasterXSize="{size + 64 * extra}" rasterYSize="{size}"><SRS>{UTM}</SRS>'
           f"<GeoTransform>{X0}, {res}, 0, {Y0}, 0, -{res}</GeoTransform>{''.join(bands)}</VRTDataset>")  # fmt: skip
    with open(path, "w") as fh:
        fh.write(xml)
    return str(path)


@pytest.fixture(scope="module")
def flights(tmp_path_factory):
    d = tmp_path_factory.mktemp("chain")
    new = _vrt(d / "new.vrt", _flight(d / "new.tif", 0.6, 512, 1), 0.6, 512, nodata=0)
    old = _vrt(d / "old.vrt", _flight(d / "old.tif", 1.0, 320, 2), 1.0, 320)
    return new, old


def _windows(spark, new):
    """One row per 128 px window of the newer mosaic: the virtual tile, and the older window's box (3 m wider)."""
    rows = []
    for r in range(0, 512, 128):
        for c in range(0, 512, 128):
            x0, x1 = X0 + c * 0.6 - 3, X0 + (c + 128) * 0.6 + 3
            y1, y0 = Y0 - r * 0.6 + 3, Y0 - (r + 128) * 0.6 - 3
            wkt = f"POLYGON(({x0} {y0}, {x1} {y0}, {x1} {y1}, {x0} {y1}, {x0} {y0}))"
            tile = {"cellid": -1, "raster": None, "path": new, "path_mode": None,
                    "window": {"col_off": c, "row_off": r, "width": 128, "height": 128},
                    "clip_polygon": None, "clip_crs": None, "crs": None, "metadata": {"driver": "VRT"}}  # fmt: skip
            rows.append((r, c, tile, wkt))
    schema = f"r INT, c INT, new {V2_TILE_SCHEMA.simpleString()}, old_wkt STRING"
    return spark.createDataFrame(rows, schema).repartition(2, "r", "c")


def _column_chain(d, old):
    d = d.withColumn("new", rx.rst_initnodata("new"))
    d = d.withColumn(
        "old",
        rx.rst_align_to(
            rx.rst_initnodata(rx.rst_fromfile(F.lit(old), None, F.col("old_wkt"), UTM)),
            "new",
        ),
    )
    out = []
    for who in ("new", "old"):
        out.append(
            rx.rst_resample_to_res(
                rx.rst_mapalgebra(F.array(who), F.lit(BRIGHT)), 2.4, 2.4, "average"
            ).alias(f"bright_{who}")
        )
        out.append(
            rx.rst_resample_to_res(
                rx.rst_ndvi(F.col(who), 1, 4), 2.4, 2.4, "max"
            ).alias(f"ndvi_{who}_max")
        )
        out.append(
            rx.rst_resample_to_res(
                rx.rst_ndvi(F.col(who), 1, 4), 2.4, 2.4, "average"
            ).alias(f"ndvi_{who}")
        )
    return d.select("r", "c", *out)  # fmt: skip


def _fused(d, old):
    bright = BRIGHT

    def blocks(row, gbx):
        new = gbx.materialize(gbx.rst_initnodata(row["new"]))
        o = gbx.rst_align_to(
            gbx.rst_initnodata(gbx.rst_fromfile(old, None, row["old_wkt"], UTM)), new
        )
        out = {}
        for who, t in (("new", new), ("old", o)):
            out[f"bright_{who}"] = gbx.rst_resample_to_res(
                gbx.rst_mapalgebra([t], bright), 2.4, 2.4, "average"
            )
            ndvi = gbx.rst_ndvi(t, 1, 4)
            out[f"ndvi_{who}_max"] = gbx.rst_resample_to_res(ndvi, 2.4, 2.4, "max")
            out[f"ndvi_{who}"] = gbx.rst_resample_to_res(ndvi, 2.4, 2.4, "average")
        return out

    cols = [
        "bright_new",
        "ndvi_new_max",
        "ndvi_new",
        "bright_old",
        "ndvi_old_max",
        "ndvi_old",
    ]
    return tile_chain(d, blocks, {c: "tile" for c in cols}, keep=["r", "c"])  # fmt: skip


def _pixels(tile):
    with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as ds:
        a = ds.read(masked=True)
        return a.filled(0), np.ma.getmaskarray(a), ds.transform, ds.crs, ds.nodata


def _same(a, b):
    pa, pb = _pixels(a), _pixels(b)
    nd = (pa[4] == pb[4]) or (np.isnan(pa[4]) and np.isnan(pb[4]))
    return (
        np.array_equal(pa[0], pb[0])
        and np.array_equal(pa[1], pb[1])
        and pa[2:4] == pb[2:4]
        and nd
    )


def _python_steps(df) -> str:
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="simple")
    return buf.getvalue()


def test_a_chain_gives_the_pixels_of_the_column_calls(spark, flights):
    """The change chain of two flights (NoData, a window of the older mosaic warped onto the newer grid, brightness,
    NDVI, 4 x 4 blocks), as Column calls and as one tile_chain: every block raster is the same, pixel for pixel.
    """
    register(spark, only=FUNCS)
    new, old = flights
    d = _windows(spark, new)
    a = {(x["r"], x["c"]): x for x in _column_chain(d, old).collect()}
    b = {(x["r"], x["c"]): x for x in _fused(d, old).collect()}
    assert set(a) == set(b) and len(a) == 16
    cols = [
        "bright_new",
        "ndvi_new_max",
        "ndvi_new",
        "bright_old",
        "ndvi_old_max",
        "ndvi_old",
    ]
    for k in a:
        for col in cols:
            assert a[k][col]["raster"] is not None, (k, col, a[k][col]["metadata"])
            assert _same(a[k][col], b[k][col]), (k, col)


def test_a_chain_crosses_to_python_once(spark, flights):
    """The Column chain is Python steps over the plan (calls at one depth share a step: five for this chain), each a
    crossing of its tiles; tile_chain is one Arrow map over the rows, and no Python UDF step.
    """
    register(spark, only=FUNCS)
    new, old = flights
    d = _windows(spark, new)
    column = _python_steps(_column_chain(d, old))
    chained = _python_steps(_fused(d, old))
    assert column.count("EvalPython") >= 4
    assert chained.count("EvalPython") == 0 and chained.count("MapInArrow") == 1


def test_an_argument_left_out_takes_its_sql_default(spark, flights):
    """``gbx.rst_resample_to_res(t, x, y)`` resamples as the SQL call does without an algorithm (bilinear)."""
    register(spark, only=FUNCS)
    new, _ = flights
    d = _windows(spark, new).limit(2)

    def two(row, gbx):
        t = gbx.rst_initnodata(row["new"])
        return {
            "a": gbx.rst_resample_to_res(t, 1.2, 1.2),
            "b": gbx.rst_resample_to_res(t, 1.2, 1.2, "bilinear"),
        }

    for x in tile_chain(d, two, {"a": "tile", "b": "tile"}).collect():
        assert _same(x["a"], x["b"])


def test_the_kept_columns_pass_as_they_are(spark, flights):
    register(spark, only=FUNCS)
    new, _ = flights
    d = _windows(spark, new)
    out = tile_chain(
        d,
        lambda row, gbx: {"w": gbx.rst_width(row["new"])},
        {"w": "int"},
        keep=["r", "c", "old_wkt"],
    )
    assert out.columns == ["r", "c", "old_wkt", "w"]
    got = sorted((x["r"], x["c"], x["old_wkt"], x["w"]) for x in out.collect())
    want = sorted((x["r"], x["c"], x["old_wkt"], 128) for x in d.collect())
    assert got == want


def test_a_function_with_no_row_function_is_refused_with_a_fix(spark, flights):
    """A table function (polygonize) runs on the DataFrame tile_chain returns, not inside it; an unknown name fails."""
    register(spark, only=FUNCS)
    new, _ = flights
    d = _windows(spark, new).limit(1)
    with pytest.raises(
        Exception,
        match="generator function.*Fix: call it on the DataFrame tile_chain returns",
    ):
        tile_chain(
            d,
            lambda row, gbx: {"p": gbx.rst_polygonize(row["new"], 1, 4)},
            {"p": "string"},
        ).collect()
    with pytest.raises(Exception, match="gbx_rst_nosuch is not a GeoBrix function"):
        tile_chain(
            d, lambda row, gbx: {"p": gbx.rst_nosuch(row["new"])}, {"p": "string"}
        ).collect()


def test_a_schema_value_must_name_a_type():
    from databricks.labs.gbx.pyrx.tile_chain import _out_fields

    assert [f.dataType for f in _out_fields({"t": "tile"})] == [V2_TILE_SCHEMA]
    assert _out_fields({"x": "double"})[0].dataType.simpleString() == "double"
    with pytest.raises(TypeError, match="'tile', a DDL type or a DataType"):
        _out_fields({"x": 3})


# --- the batch bound, the rows a chain must keep apart, and what it reads -----------------------------------------


def _bytes_tile(value, size=64, cellid=0):
    """A materialized single-band float32 tile of ``value``."""
    data = np.full((1, size, size), value, dtype="float32")
    prof = dict(driver="GTiff", width=size, height=size, count=1, dtype="float32", crs=UTM,
                transform=from_origin(X0, Y0, 1.0, 1.0))  # fmt: skip
    with MemoryFile() as mf:
        with mf.open(**prof) as ds:
            ds.write(data)
        raw = mf.read()
    return {"cellid": cellid, "raster": raw, "path": None, "path_mode": None, "window": None,
            "clip_polygon": None, "clip_crs": None, "crs": None, "metadata": {}}  # fmt: skip


def _arrow_batch(tiles):
    import pyarrow as pa
    from pyspark.sql.pandas.types import to_arrow_schema
    from pyspark.sql.types import IntegerType, StructField, StructType

    schema = StructType(
        [StructField("i", IntegerType()), StructField("t", V2_TILE_SCHEMA)]
    )
    return pa.RecordBatch.from_pylist(
        [{"i": i, "t": t} for i, t in enumerate(tiles)], schema=to_arrow_schema(schema)
    )


def _run_batches(fn, batch, out, cap):
    from pyspark.sql.pandas.types import to_arrow_schema
    from pyspark.sql.types import IntegerType, StructField, StructType

    from databricks.labs.gbx.pyrx.tile_chain import Calls, _chain_batches, _field_type

    out_types = [(k, _field_type(v)) for k, v in out.items()]
    schema = StructType(
        [StructField("i", IntegerType())] + [StructField(k, t) for k, t in out_types]
    )
    return list(
        _chain_batches(
            [batch],
            fn,
            Calls(),
            ["i", "t"],
            ["i"],
            out_types,
            to_arrow_schema(schema),
            cap_bytes=cap,
        )
    )


def test_a_batch_runs_in_slices_of_its_argument_bytes(monkeypatch):
    """The input batch is turned into Python values a slice of about the transport's argument cap at a time, and an
    output batch goes out whenever the results held reach it: neither side of a batch of large tiles is held whole.
    """
    from databricks.labs.gbx import _transport

    tiles = [_bytes_tile(float(i), size=128, cellid=i) for i in range(8)]
    one = len(tiles[0]["raster"])
    monkeypatch.setattr(
        _transport, "ARROW_SLICE_BYTES", int(one * 2.5)
    )  # about two tiles of arguments a slice
    seen = []

    def fn(row, gbx):
        seen.append(row["i"])
        return {"out": row["t"]}

    batches = _run_batches(fn, _arrow_batch(tiles), {"out": "tile"}, cap=int(one * 1.5))
    assert seen == list(range(8))
    assert max(b.num_rows for b in batches) <= 2  # the output side: flushed at the cap
    assert sum(b.num_rows for b in batches) == 8
    got = [r["i"] for b in batches for r in b.to_pylist()]
    assert got == list(range(8))


def test_the_slices_follow_the_transport_cap():
    """The default cap is the transport's argument cap, which a contract test holds to the Serverless decoded budget."""
    from databricks.labs.gbx import _transport
    from databricks.labs.gbx.pyrx.core import budget

    assert _transport.ARROW_SLICE_BYTES == budget.decoded_budget_bytes("serverless")


def test_a_key_the_schema_does_not_name_raises_with_a_fix():
    batch = _arrow_batch([_bytes_tile(1.0)])
    with pytest.raises(ValueError, match=r"does not name: \['ouy'\].*Fix:"):
        _run_batches(
            lambda row, gbx: {"ouy": row["t"]}, batch, {"out": "tile"}, cap=None
        )
    with pytest.raises(TypeError, match="not a dict.*Fix:"):
        _run_batches(lambda row, gbx: row["t"], batch, {"out": "tile"}, cap=None)


def test_the_held_sources_close_when_the_chain_ends(tmp_path, monkeypatch, flights):
    """A VRT the chain read in its task is closed at the end of the call: an idle worker keeps no mosaic open."""
    from databricks.labs.gbx.pyrx.core import open_tile as ot

    new, _ = flights
    monkeypatch.setattr(ot, "_task_attempt_id", lambda: 7)
    ot._TASK_SOURCES.reset()
    held = {}
    tile = {"cellid": 0, "raster": None, "path": new, "path_mode": None,
            "window": {"col_off": 0, "row_off": 0, "width": 64, "height": 64},
            "clip_polygon": None, "clip_crs": None, "crs": None, "metadata": {}}  # fmt: skip

    def fn(row, gbx):
        out = gbx.rst_ndvi(row["t"], 1, 4)
        held["n"] = len(ot._TASK_SOURCES._lru._store)
        return {"out": out}

    _run_batches(fn, _arrow_batch([tile, tile]), {"out": "tile"}, cap=None)
    assert held["n"] == 1  # held during the call
    assert ot._TASK_SOURCES._lru is None  # closed after it


def test_null_error_mixed_and_raising_rows(spark, flights):
    """In one batch: a NULL tile gives NULL, an error tile passes through with its reason, a virtual and a
    materialized tile of the same window give the same pixels; a row whose function raises fails the task.
    """
    register(spark, only=FUNCS)
    new, _ = flights
    win = {"col_off": 0, "row_off": 0, "width": 64, "height": 64}
    virtual = {"cellid": 3, "raster": None, "path": new, "path_mode": None, "window": win,
               "clip_polygon": None, "clip_crs": None, "crs": None, "metadata": {}}  # fmt: skip
    from databricks.labs.gbx.pyrx.core import open_tile as ot
    from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile

    materialized = ot.materialize_to_bytes(VirtualTile.from_row(virtual)).to_row()
    error = {"cellid": 4, "raster": None, "path": None, "path_mode": None, "window": None,
             "clip_polygon": None, "clip_crs": None, "crs": None, "metadata": {"last_error": "upstream reason"}}  # fmt: skip
    schema = f"k STRING, t {V2_TILE_SCHEMA.simpleString()}"
    d = spark.createDataFrame(
        [
            ("null", None),
            ("error", error),
            ("virtual", virtual),
            ("bytes", materialized),
        ],
        schema,
    ).coalesce(1)

    def ndvi(row, gbx):
        return {
            "n": gbx.rst_resample_to_res(
                gbx.rst_ndvi(row["t"], 1, 4), 2.4, 2.4, "average"
            )
        }

    got = {
        r["k"]: r["n"] for r in tile_chain(d, ndvi, {"n": "tile"}, keep=["k"]).collect()
    }
    assert got["null"] is None
    assert (
        got["error"]["raster"] is None
        and got["error"]["metadata"]["last_error"] == "upstream reason"
    )
    assert got["virtual"]["raster"] is not None and _same(got["virtual"], got["bytes"])

    def boom(row, gbx):
        raise RuntimeError("a step of the chain failed")

    with pytest.raises(Exception, match="a step of the chain failed"):
        tile_chain(d, boom, {"n": "tile"}).collect()


def test_a_kept_binary_tile_column_passes_as_it_is(spark, flights):
    register(spark, only=FUNCS)
    t = _bytes_tile(2.0)
    d = spark.createDataFrame([(1, t)], f"i INT, t {V2_TILE_SCHEMA.simpleString()}")
    out = tile_chain(
        d, lambda row, gbx: {"w": gbx.rst_width(row["t"])}, {"w": "int"}
    ).collect()
    assert out[0]["w"] == 64 and bytes(out[0]["t"]["raster"]) == t["raster"]


def test_materialize_reads_as_an_engine_call_does(tmp_path):
    """A virtual tile the engine refuses (a file off the virtual-tile allowlist) or cannot read (corrupt) gives the
    error tile with the engine's reason; a missing file fails, as an engine call does; a tile with bytes is itself.
    """
    from databricks.labs.gbx.bench import oracles
    from databricks.labs.gbx.engine import run
    from databricks.labs.gbx.pyrx.tile_chain import Calls

    if run.unavailable_reason():
        pytest.skip(run.unavailable_reason())
    gbx = Calls()
    refused = oracles._build("dem_gti", str(tmp_path))
    out = gbx.materialize(refused)
    assert (
        out["raster"] is None
        and "tile_chain materialize" in out["metadata"]["last_error"]
    )
    bad = tmp_path / "corrupt.tif"
    bad.write_bytes(b"II*\x00" + b"\x00" * 64)
    out = gbx.materialize({**_bytes_tile(0.0), "raster": None, "path": str(bad)})
    assert out["raster"] is None and out["metadata"]["last_error"]
    with pytest.raises(FileNotFoundError):
        gbx.materialize(
            {**_bytes_tile(0.0), "raster": None, "path": str(tmp_path / "absent.tif")}
        )
    b = _bytes_tile(5.0)
    assert gbx.materialize(b) is b


def test_the_chain_runs_the_python_level_and_matches_the_batch_form(spark, flights):
    """tile_chain runs the engine's row-wise form (c0), which ``register`` picks for the engine rows the Strata blocks
    use. The engine's batch form (c1), forced here for the Column calls on tiles with bytes, gives the same pixels.
    """
    from databricks.labs.gbx import _api
    from databricks.labs.gbx.manager import levels
    from databricks.labs.gbx.manifest import load

    fns = load().functions
    engine_rows = ("gbx_rst_ndvi", "gbx_rst_mapalgebra", "gbx_rst_resample_to_res")
    for name in engine_rows:
        assert (
            levels.engine_form(fns[name]) == "engine-c0"
        ), name  # the default everywhere: what tile_chain runs
    register(spark, only=FUNCS, _levels={n: ("L3", "engine-c1") for n in engine_rows})
    try:
        assert all(_api.chosen(spark)[n] == ("L3", "engine-c1") for n in engine_rows)
        from databricks.labs.gbx.pyrx.core import open_tile as ot
        from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile

        new, _ = flights
        # the windows as tiles with bytes: the batch form takes them (it sends a virtual tile to c0)
        rows = [(x["r"], x["c"], ot.materialize_to_bytes(VirtualTile.from_row(x["new"].asDict(recursive=True))).to_row())
                for x in _windows(spark, new).collect()]  # fmt: skip
        d = spark.createDataFrame(
            rows, f"r INT, c INT, new {V2_TILE_SCHEMA.simpleString()}"
        ).repartition(2, "r", "c")
        a = {(x["r"], x["c"]): x for x in d.select(
            "r", "c",
            rx.rst_resample_to_res(rx.rst_ndvi(rx.rst_initnodata("new"), 1, 4), 2.4, 2.4, "max").alias("n"),
            rx.rst_resample_to_res(rx.rst_mapalgebra(F.array(rx.rst_initnodata("new")), F.lit(BRIGHT)), 2.4, 2.4, "average").alias("b"),
        ).collect()}  # fmt: skip
        assert "pandas" in _python_steps(
            d.select(rx.rst_ndvi("new", 1, 4))
        ).lower() or "ArrowEvalPython" in _python_steps(
            d.select(rx.rst_ndvi("new", 1, 4))
        )  # the batch form is a vectorized UDF

        def two(row, gbx):
            t = gbx.rst_initnodata(row["new"])
            return {"n": gbx.rst_resample_to_res(gbx.rst_ndvi(t, 1, 4), 2.4, 2.4, "max"),
                    "b": gbx.rst_resample_to_res(gbx.rst_mapalgebra([t], BRIGHT), 2.4, 2.4, "average")}  # fmt: skip

        b = {
            (x["r"], x["c"]): x
            for x in tile_chain(
                d, two, {"n": "tile", "b": "tile"}, keep=["r", "c"]
            ).collect()
        }
        assert set(a) == set(b) and len(a) == 16
        for k in a:
            assert a[k]["n"]["raster"] is not None
            assert _same(a[k]["n"], b[k]["n"]) and _same(a[k]["b"], b[k]["b"]), k
    finally:
        register(
            spark, only=FUNCS, _levels={n: ("L3", "engine-c0") for n in engine_rows}
        )
