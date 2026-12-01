"""The partial state of the cells of a raster is built, and handed to Spark, as columns.

``raster_to_grid_partial_columns`` gives one ``CellStates`` per band (numpy arrays); ``raster_to_grid_partial`` is the same
cells as the dicts it always returned, and the Arrow form of the ``gbx_rst_<grid>_rastertogrid_partial`` UDF turns the
columns into one Arrow array, with no Python object a cell. Values and the SQL return type are the dict path's.
"""

import tracemalloc

import numpy as np
import pyarrow as pa
import pytest
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx import _transport
from databricks.labs.gbx.pyrx import _serde, functions
from databricks.labs.gbx.pyrx.core import gridagg


def _tif(n=64, crs="EPSG:32615", tr=None, nodata=-9999.0, seed=2):
    rng = np.random.default_rng(seed)
    data = (1000 + rng.random((n, n)) * 50).astype("float32")
    data[rng.random((n, n)) < 0.3] = nodata
    tr = tr or from_origin(446000.0, 4650000.0, 30.0, 30.0)
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=n,
            height=n,
            count=2,
            dtype="float32",
            crs=crs,
            transform=tr,
            nodata=nodata,
        ) as dst:
            dst.write(data, 1)
            dst.write(data * 2, 2)
        return mf.read()


def _open(b):
    mf = MemoryFile(b)
    return mf, mf.open()


CASES = [
    ("h3", 12, "covering", "sparse"),
    ("h3", 12, "covering", "complete"),
    ("h3", 12, "centroid", "complete"),
    ("quadbin", 18, "centroid", "complete"),
    ("quadbin", 18, "covering", "sparse"),
]


@pytest.mark.parametrize("grid,res,assignment,coverage", CASES)
def test_the_columns_are_the_dict_rows_field_for_field(grid, res, assignment, coverage):
    mf, ds = _open(_tif())
    with mf, ds:
        kw = dict(coverage=coverage, assignment=assignment)
        cols = gridagg.raster_to_grid_partial_columns(ds, res, grid, **kw)
        rows = gridagg.raster_to_grid_partial(ds, res, grid, **kw)
    assert len(cols) == len(rows) == 2
    for c, r in zip(cols, rows):
        assert isinstance(c, gridagg.CellStates) and len(c) == len(r) > 0
        assert c.ids.dtype == np.int64 and c.state.shape == (len(r), 5)
        for i, row in enumerate(r):
            assert row["cellID"] == c.ids[i]
            got = tuple(row[k] for k in gridagg.PARTIAL_FIELDS)
            if c.empty is not None and c.empty[i]:
                assert got == (0.0, None, None, None, None)
            else:
                assert got == tuple(c.state[i].tolist())


def test_a_covered_cell_with_no_valid_pixel_is_null_but_for_its_count():
    mf, ds = _open(_tif())
    with mf, ds:
        band, _ = gridagg.raster_to_grid_partial_columns(
            ds, 12, "h3", coverage="complete", assignment="covering"
        )
    assert band.empty is not None and band.empty.any()
    rows = list(band)
    empties = [r for r in rows if r["measure"][1] is None]
    assert len(empties) == int(band.empty.sum()) and all(
        r["measure"] == (0.0, None, None, None, None) for r in empties
    )


def test_bng_ids_stay_strings():
    mf, ds = _open(
        _tif(crs="EPSG:27700", tr=from_origin(530000.0, 180000.0, 10.0, 10.0))
    )
    with mf, ds:
        band, _ = gridagg.raster_to_grid_partial_columns(
            ds, 4, "bng", coverage="sparse", assignment="covering"
        )
        rows = gridagg.raster_to_grid_partial(
            ds, 4, "bng", coverage="sparse", assignment="covering"
        )[0]
    assert band.ids.dtype == object and isinstance(band.ids[0], str)
    assert [r["cellID"] for r in rows] == band.ids.tolist()


def _udf_rows(b, res, coverage, assignment, grid="h3"):
    tile = _serde.build_tile(b, "GTiff")
    return functions._rastertogrid_partial_cells(tile, res, grid, coverage, assignment)


def test_the_udf_rows_are_the_old_dicts_with_band_and_cellid():
    b = _tif()
    rows = _udf_rows(b, 12, "complete", "covering")
    mf, ds = _open(b)
    with mf, ds:
        want = gridagg.raster_to_grid_partial(
            ds, 12, "h3", coverage="complete", assignment="covering"
        )
    expected = [
        {
            "band": i,
            "cellid": int(c["cellID"]),
            **{k: c[k] for k in gridagg.PARTIAL_FIELDS},
        }
        for i, cells in enumerate(want, start=1)
        for c in cells
    ]
    assert rows == expected
    assert list(rows[0]) == ["band", "cellid", "count", "sum", "m2", "min", "max"]


def test_the_pickled_form_of_the_udf_runs_the_function_to_dicts():
    udf = functions._build_h3_rastertogrid_partial_udf(None)
    tile = _serde.build_tile(_tif(), "GTiff")
    rows = udf.func(
        tile, 12, "sparse", "covering"
    )  # the plain function of the pickled form
    assert isinstance(rows, list) and isinstance(rows[0], dict)
    assert udf.func(None, 12, "sparse", "covering") is None


def _arrow_of(results, return_type):
    """What the ``arrow_udf`` batch builds from the row results of a column of one-int rows."""
    it = iter(results)
    batch = _transport._arrow_batch(lambda x: next(it), return_type)
    return batch(pa.array(range(len(results)), type=pa.int32()))


def test_the_arrow_form_builds_one_array_from_the_columns_of_the_rows():
    b = _tif()
    tile = _serde.build_tile(b, "GTiff")
    full = functions._rastertogrid_partial_columns(
        tile, 12, "h3", "complete", "covering"
    )
    arr = _arrow_of([full, None, full], functions._GRID_PARTIAL_SCHEMA)
    assert (
        arr.type == _transport._output_converter(functions._GRID_PARTIAL_SCHEMA).atype
    )
    got = arr.to_pylist()
    assert got[1] is None and got[0] == got[2] == full.rows()
    assert len(got[0]) == len(full) > 1000


def test_the_arrow_form_of_no_cell_is_an_empty_array_not_null():
    tile = _serde.build_tile(_tif(), "GTiff")
    cols = functions._rastertogrid_partial_columns(tile, 12, "h3", "sparse", "covering")
    arr = _arrow_of(
        [cols.__class__({k: v[:0] for k, v in cols.columns.items()})],
        functions._GRID_PARTIAL_SCHEMA,
    )
    assert arr.to_pylist() == [[]]


def test_the_arrow_form_equals_the_converter_of_the_dict_rows():
    # the Arrow array of the columns is the array pyspark's converter builds from the dicts: same type, same values
    tile = _serde.build_tile(_tif(), "GTiff")
    cols = functions._rastertogrid_partial_columns(
        tile, 12, "h3", "complete", "covering"
    )
    via_columns = _arrow_of([cols], functions._GRID_PARTIAL_SCHEMA)
    out = _transport._output_converter(functions._GRID_PARTIAL_SCHEMA)
    via_dicts = out([cols.rows()])
    assert via_columns.type == via_dicts.type
    assert via_columns.to_pylist() == via_dicts.to_pylist()


def test_columns_hold_a_fraction_of_the_memory_of_the_dict_rows():
    mf, ds = _open(_tif(n=160))
    with mf, ds:
        tracemalloc.start()
        try:
            cols = gridagg.raster_to_grid_partial_columns(
                ds, 12, "h3", coverage="sparse", assignment="covering"
            )
            held_cols = tracemalloc.get_traced_memory()[0]
            rows = [list(c) for c in cols]
            held_rows = tracemalloc.get_traced_memory()[0] - held_cols
        finally:
            tracemalloc.stop()
    n = sum(len(c) for c in cols)
    assert n > 10_000
    assert held_cols / n < 80  # ~56 B raw
    assert held_rows / n > 300  # the dicts: ~430 B
    assert len(rows[0]) == len(cols[0])


def test_the_arrow_form_of_null_rows_and_of_no_rows():
    atype = _transport._output_converter(functions._GRID_PARTIAL_SCHEMA).atype
    nulls = _transport._list_of_structs([None, None], atype)
    assert nulls.type == atype and nulls.to_pylist() == [None, None]
    assert len(_transport._list_of_structs([], atype)) == 0


def _arrow_columns(tile, res, coverage, assignment):
    conv = _transport._output_converter(_serde.V2_TILE_SCHEMA)
    return (
        conv([tile]),
        pa.array([res], type=pa.int32()),
        pa.array([coverage]),
        pa.array([assignment]),
    )


@pytest.mark.parametrize("coverage", ["sparse", "complete"])
def test_the_arrow_form_of_the_udf_gets_the_function_that_returns_columns(
    coverage, monkeypatch
):
    # a stand-in for arrow_udf (pyspark 4.1+): it hands back the batch function it is given
    import pyspark.sql.functions as spark_functions

    monkeypatch.setattr(
        spark_functions, "arrow_udf", lambda fn, returnType: fn, raising=False
    )
    built = []
    real = _transport._list_of_structs
    monkeypatch.setattr(
        _transport,
        "_list_of_structs",
        lambda r, t: built.append(list(r))
        or real(r, t),  # a copy: the build consumes the list
    )
    udf = functions._build_h3_rastertogrid_partial_udf(None)
    tile = _serde.build_tile(_tif(), "GTiff")
    out = udf.form("arrow")(*_arrow_columns(tile, 12, coverage, "covering"))
    assert built and isinstance(built[0][0], _transport.StructColumns)
    assert isinstance(out, pa.ListArray)
    # the same rows as the pickled form's function
    assert out.to_pylist() == [udf.func(tile, 12, coverage, "covering")]


def test_the_arrow_form_of_bng_complete_has_string_ids_and_null_empty_cells(
    monkeypatch,
):
    import pyspark.sql.functions as spark_functions

    monkeypatch.setattr(
        spark_functions, "arrow_udf", lambda fn, returnType: fn, raising=False
    )
    udf = functions._build_bng_rastertogrid_partial_udf(None)
    # valid pixels only in one corner: the cells of the rest are covered and empty
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=64,
            height=64,
            count=1,
            dtype="float32",
            crs="EPSG:27700",
            transform=from_origin(530000.0, 180000.0, 10.0, 10.0),
            nodata=-9999.0,
        ) as dst:
            data = np.full((64, 64), -9999.0, dtype="float32")
            data[:8, :8] = 5.0
            dst.write(data, 1)
        b = mf.read()
    tile = _serde.build_tile(b, "GTiff")
    out = udf.form("arrow")(*_arrow_columns(tile, 4, "complete", "covering"))
    rows = out.to_pylist()[0]
    want = udf.func(tile, 4, "complete", "covering")
    assert (
        out.type
        == _transport._output_converter(functions._GRID_PARTIAL_STRING_SCHEMA).atype
    )
    assert rows == want and len(rows) > 10
    assert isinstance(rows[0]["cellid"], str)
    assert any(r["sum"] is None and r["count"] == 0.0 for r in rows)
