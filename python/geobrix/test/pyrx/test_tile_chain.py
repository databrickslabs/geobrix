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
