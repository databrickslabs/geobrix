"""``zarr_gbx``: the session-free, read-only DataSource for plain Zarr stores."""

import json

import numpy as np
import pytest

zarr = pytest.importorskip("zarr")

from databricks.labs.gbx import manifest  # noqa: E402
from databricks.labs.gbx.zarr import datasource  # noqa: E402
from databricks.labs.gbx.zarr.datasource import (  # noqa: E402
    ZarrGbxDataSource,
    ZarrGbxReader,
)
from databricks.labs.gbx.zarr.errors import (  # noqa: E402
    ZarrAccessUnavailable,
    ZarrError,
)
from databricks.labs.gbx.zarr.functions import gbx_zarr_read  # noqa: E402


@pytest.fixture(scope="module")
def spark(spark_delta):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark_delta, only=["zarr"])
    return spark_delta


def _load(spark, path, **options):
    """``spark.read.format("zarr_gbx")`` with ``options``; a non-string is sent as JSON."""
    reader = spark.read.format("zarr_gbx")
    for key, value in options.items():
        reader = reader.option(
            key, value if isinstance(value, str) else json.dumps(value)
        )
    return reader.load(str(path))


def _without_cap(row):
    """A tile row with the tile-size cap taken out of its ``zarr_meta``. The function takes
    the cap from its session (classic: 256 MiB) and the reader from the runtime it plans
    on (Serverless 64 MiB, classic 256 MiB; test_the_tile_cap_follows_the_runtime)."""
    row = row.asDict(recursive=True)
    meta = row["tile"]["metadata"]
    meta["zarr_meta"] = json.dumps({**json.loads(meta["zarr_meta"]), "cap": None})
    return row


# --- the DataSource reads what the function reads ---------------------------------------


@pytest.mark.parametrize("store", ["era5_v3_sharded", "era5_v2"])
def test_blocks_via_datasource_equal_function_read(spark, request, store):
    """The reader is pickled to a Python worker and each unit is read there: whole blocks
    (data bytes included) must equal what ``gbx_zarr_read`` returns for the same cut."""
    path = request.getfixturevalue(store)
    df = _load(
        spark,
        path,
        sel={"latitude": [60, 50], "longitude": [-10, 10]},
        isel={"time": [0, 30]},
    )
    want = gbx_zarr_read(
        spark,
        str(path),
        sel={"latitude": slice(60, 50), "longitude": slice(-10, 10)},
        isel={"time": slice(0, 30)},
    )
    assert df.schema == want.schema
    key = lambda r: (r["variable"], r["start"])  # noqa: E731
    got, expected = sorted(df.collect(), key=key), sorted(want.collect(), key=key)
    assert got and got == expected
    assert {r["variable"] for r in got} == {"t2m", "u10"}
    # nothing selected plans no partition, and Spark then hands read() a partition of None
    assert _load(spark, path, sel={"latitude": [200, 300]}).count() == 0


@pytest.mark.parametrize(
    "output, options, call",
    [
        (
            "tiles",
            {"variables": "t2m", "isel": {"time": [0, 2]}},
            {"variables": ["t2m"], "isel": {"time": slice(0, 2)}},
        ),
        (
            "tiles",  # materialized: the tile holds its GeoTIFF bytes
            {"variables": "t2m", "isel": {"time": [0, 1]}, "virtualTiles": "false"},
            {
                "variables": ["t2m"],
                "isel": {"time": slice(0, 1)},
                "virtual_tiles": False,
            },
        ),
        (
            "table",
            {
                "variables": "t2m,u10",
                "sel": {"latitude": [60, 50], "longitude": [0, 10]},
                "isel": {"time": [0, 2]},
            },
            {
                "variables": ["t2m", "u10"],
                "sel": {"latitude": slice(60, 50), "longitude": slice(0, 10)},
                "isel": {"time": slice(0, 2)},
            },
        ),
    ],
    ids=["tiles", "tiles-materialized", "table"],
)
def test_tiles_and_table_outputs(spark, era5_v3_sharded, output, options, call):
    df = _load(spark, era5_v3_sharded, output=output, **options)
    want = gbx_zarr_read(spark, str(era5_v3_sharded), output=output, **call)
    assert df.schema == want.schema
    if output == "tiles":
        key = lambda r: (  # noqa: E731
            r["source"],
            r["tile"]["window"]["row_off"],
            r["tile"]["window"]["col_off"],
        )
        got, expected = (
            sorted(map(_without_cap, df.collect()), key=key),
            sorted(map(_without_cap, want.collect()), key=key),
        )
        virtual = "virtualTiles" not in options
        assert all((r["tile"]["raster"] is None) == virtual for r in got)
    else:
        order = [c for c in want.columns if c in ("time", "latitude", "longitude")]
        got, expected = df.orderBy(*order).collect(), want.orderBy(*order).collect()
    assert expected and got == expected


@pytest.mark.parametrize(
    "options",
    [
        {"output": "tiles", "variables": "t2m", "isel": {"time": [0, 2]}},
        {  # materialized: the tile holds its GeoTIFF bytes
            "output": "tiles",
            "variables": "t2m",
            "isel": {"time": [0, 1]},
            "virtualTiles": "false",
        },
        {"output": "blocks", "variables": "t2m", "isel": {"time": [0, 2]}},
        {"output": "table", "variables": "t2m", "isel": {"time": [0, 1]}},
    ],
    ids=["tiles", "tiles-materialized", "blocks", "table"],
)
def test_batches_carry_the_declared_schema(spark, era5_v3_sharded, options):
    """Spark 4.1+ (Databricks 19, Serverless env 6) compares the Arrow schema of every batch
    a Python source yields with the schema it declared, nullability included, and fails
    the read with DATA_SOURCE_RETURN_SCHEMA_MISMATCH; Spark 4.0 only compares the names.
    This is that comparison, run where the batches are made (a session parses the DDL).
    """
    from pyspark.sql.types import StructType

    from databricks.labs.gbx.ds._arrow_utc import arrow_schema_utc

    options = {
        "path": str(era5_v3_sharded),
        **{k: v if isinstance(v, str) else json.dumps(v) for k, v in options.items()},
    }
    declared = ZarrGbxDataSource(options).schema()
    if isinstance(declared, str):
        declared = StructType.fromDDL(declared)
    # the reader types its timestamp UTC on every PySpark (4.1 and the Databricks builds want a session zone here)
    want = arrow_schema_utc(declared)
    reader = ZarrGbxReader(options)
    batches = [b for p in reader.partitions() for b in reader.read(p)]
    assert batches
    for batch in batches:
        assert batch.schema.equals(want), f"{batch.schema}\n!=\n{want}"


# --- options ----------------------------------------------------------------------------


def _cube(path):
    """A (time, level, latitude, longitude) store: a variable with two non-spatial dims."""
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    for name, values in (
        ("time", np.arange(3.0)),
        ("level", np.array([1000.0, 850.0])),
        ("latitude", np.array([1.5, 0.5, -0.5, -1.5])),
        ("longitude", np.arange(6.0) * 0.5),
    ):
        coord = g.create_array(
            name, shape=values.shape, dtype="float64", dimension_names=(name,)
        )
        coord[:] = values
    dims = ("time", "level", "latitude", "longitude")
    g.create_array(
        "t",
        shape=(3, 2, 4, 6),
        chunks=(1, 1, 4, 6),
        dtype="float32",
        dimension_names=dims,
    )
    return path


def test_options_parse_dimindex_fanout_banddim(era5_v3_sharded, tmp_path):
    """dimIndex / fanout / bandDim / tileSize go through the NetCDF and raster readers' own
    parsers; the rest is JSON and comma lists, and a direct access that a session-free
    reader cannot vend is refused. Then what they mean for the planner: dimIndex pins a
    dimension, fanout names the ones to expand and, as in the NetCDF reader, the other
    non-spatial dimensions are read at index 0."""
    base = {"path": str(era5_v3_sharded)}
    opts = datasource.parse_options(
        {
            **base,
            "variables": " t2m , u10 ",
            "sel": '{"latitude": [60, 50], "time": "2023-01-01T05:00", "x": [1, 2, 3]}',
            "isel": '{"longitude": [0, 5], "depth": 2}',
            "dimIndex": "member=2,step=1",
            "output": "TILES",
            "virtualTiles": "False",
            "fanout": "time, level",
            "bandDim": " band ",
            "tileSize": "64,32",
            "access": "FUSE",
        }
    )
    assert opts.variables == ("t2m", "u10")
    assert opts.sel == {
        "latitude": slice(60, 50),  # a 2-element list is an inclusive slice
        "time": "2023-01-01T05:00",
        "x": [1, 2, 3],  # any other length selects those labels
    }
    assert opts.dim_index == {"member": 2, "step": 1}
    assert opts.isel == {"longitude": slice(0, 5), "depth": 2}
    assert (opts.output, opts.virtual_tiles) == ("tiles", False)
    assert (opts.fanout, opts.band_dim, opts.tile_size) == (
        ("time", "level"),
        "band",
        (64, 32),
    )

    with pytest.warns(UserWarning, match="duplicate dim"):  # the NetCDF parser's own
        again = datasource.parse_options({**base, "dimIndex": "time=2,time=3"})
    assert again.dim_index == {"time": 3}

    plain = datasource.parse_options(base)
    assert (plain.output, plain.virtual_tiles, plain.engine) == ("blocks", True, "auto")
    assert plain.variables is None and plain.sel is None and plain.fanout is None

    with pytest.raises(
        ZarrAccessUnavailable, match=r"Fix: .*access=\"auto\" or \"fuse\""
    ):
        datasource.parse_options({**base, "access": "direct"})
    for bad in (
        {"path": ""},  # no store
        {"output": "cube"},
        {"access": "cloud"},
        {"engine": "gdal"},
        {"virtualTiles": "maybe"},
        {"sel": "[1, 2]"},  # JSON, but not a dict of dimension to selection
        {"dimIndex": "time"},  # not dim=index
        {
            "output": "tiles",
            "dimIndex": "time=1",
            "fanout": "time",
        },  # pinned and expanded
        {"output": "tiles", "bandDim": "time", "fanout": "time"},
        {"output": "tiles", "bandDim": "time", "dimIndex": "time=1"},
        {"dimIndex": "time=1", "isel": '{"time": 2}'},  # one dimension, two selections
        {"output": "table", "bandDim": "time"},  # tiles-only options
        {"output": "blocks", "tileSize": "64"},
        {"output": "tiles", "engine": "zarr"},  # tiles are read by the tile engine
    ):
        with pytest.raises(ValueError, match="Fix:"):
            datasource.parse_options({**base, **bad})

    cube = _cube(tmp_path / "cube.zarr")

    def isel_of(**options):
        opts = datasource.parse_options(
            {"path": str(cube), "output": "tiles", **options}
        )
        return datasource._open(opts)[3]

    assert isel_of() is None  # every slice of every dimension
    assert isel_of(fanout="time") == {"level": 0}
    assert isel_of(fanout="level", dimIndex="time=2") == {"time": 2}
    assert isel_of(dimIndex="time=1,level=1") == {"time": 1, "level": 1}
    assert isel_of(fanout="time", isel='{"level": [0, 2]}') == {"level": slice(0, 2)}
    assert isel_of(fanout="time", bandDim="level") is None  # stacked, so not pinned
    # any one of the three switches on the NetCDF rules: what nothing names is read at 0
    assert isel_of(dimIndex="time=1") == {"time": 1, "level": 0}
    assert isel_of(bandDim="level") == {"time": 0}
    for given in ({"fanout": "depth"}, {"dimIndex": "depth=1"}, {"bandDim": "depth"}):
        with pytest.raises(ValueError, match="Fix:"):
            isel_of(**given)


# --- a read plans for the store it reads ------------------------------------------------


def _growing(path):
    """A (time=4, 4, 6) store with a coordinate per dimension; returns its group."""
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    for name, values in (
        ("time", np.arange(4.0)),
        ("latitude", np.array([1.5, 0.5, -0.5, -1.5])),
        ("longitude", np.arange(6.0) * 0.5),
    ):
        coord = g.create_array(
            name, shape=values.shape, dtype="float64", dimension_names=(name,)
        )
        coord[:] = values
    v = g.create_array(
        "v",
        shape=(4, 4, 6),
        chunks=(2, 4, 6),
        dtype="float32",
        dimension_names=("time", "latitude", "longitude"),
    )
    v[:] = 1.0
    return g


def _grow(path, steps):
    """Append ``steps`` time steps to the store made by ``_growing``."""
    g = zarr.open_group(str(path), mode="r+")
    n = g["time"].shape[0]
    g["time"].resize((n + steps,))
    g["time"][n:] = np.arange(n, n + steps, dtype="float64")
    g["v"].resize((n + steps, 4, 6))
    g["v"][n:] = 1.0


def _cells(reader, partitions):
    return sum(
        len(x) // 4
        for p in partitions
        for b in reader.read(p)
        for x in b.column("data").to_pylist()
    )


def test_a_reread_of_a_changed_store_plans_for_the_store_it_reads(tmp_path):
    """Spark reuses Python workers, so what one read derived must not serve the next read of
    the same path and options: after the time axis grows, a new read sees all of it. A store
    that changes between planning a read and reading it is an error, not other cells."""
    path = tmp_path / "s.zarr"
    _growing(path)
    options = {"path": str(path), "variables": "v"}

    def read_all():
        reader = ZarrGbxReader(options)  # a new read: Spark makes a new reader
        return _cells(reader, reader.partitions())

    assert read_all() == 4 * 4 * 6
    _grow(path, 2)
    assert read_all() == 6 * 4 * 6  # the first read's plan must not be reused

    reader = ZarrGbxReader(options)
    partitions = reader.partitions()
    _grow(path, 2)  # after planning, before a task reads
    datasource._task_state.cache_clear()  # a worker that has not planned this read yet
    with pytest.raises(ZarrError, match="Fix:"):
        _cells(reader, partitions)


@pytest.mark.parametrize("output", ["blocks", "tiles"])
def test_a_rewrite_after_a_workers_first_task_is_not_read_stale(tmp_path, output):
    """A worker derives the plan once and serves it to its later tasks from a cache; a rewrite after
    that first task must raise the changed-store error in the next task (never read the old plan's
    cells). A fresh worker raises it too, so the two agree."""
    path = tmp_path / "s.zarr"
    _growing(path)
    reader = ZarrGbxReader({"path": str(path), "variables": "v", "output": output})
    partitions = reader.partitions()
    list(
        reader.read(partitions[0])
    )  # this worker's first task: it derives and caches the plan
    assert (
        list(reader.read(partitions[0])) is not None
    )  # a later task: the cache, store unchanged
    _grow(path, 2)  # rewritten after the worker's first task
    with pytest.raises(
        ZarrError, match="changed between planning this read and reading it"
    ):
        list(reader.read(partitions[0]))
    datasource._task_state.cache_clear()  # a fresh worker says the same
    with pytest.raises(
        ZarrError, match="changed between planning this read and reading it"
    ):
        list(reader.read(partitions[0]))


# no label is 0, the fill value a Zarr v2 array is written with (a label equal to it reads as missing)
_COORDS = (
    ("time", np.arange(4.0) + 1),
    ("latitude", np.array([1.5, 0.5, -0.5, -1.5])),
    ("longitude", np.arange(6.0) * 0.5 + 0.25),
)


def _array(group, name, values, dims, fmt, chunks=None, attrs=None):
    """An array of ``values`` over ``dims`` in Zarr v``fmt`` (v2 names its dimensions in ``_ARRAY_DIMENSIONS``)."""
    values = np.asarray(values)
    attributes = dict(attrs or {})
    kw = {"dimension_names": dims} if fmt == 3 else {}
    if fmt == 2:
        attributes["_ARRAY_DIMENSIONS"] = list(dims)
    if values.ndim:
        kw["chunks"] = chunks or values.shape
    a = group.create_array(
        name,
        shape=values.shape,
        dtype=values.dtype,
        attributes=attributes,
        overwrite=True,
        **kw,
    )
    a[...] = values
    return a


def _small_store(path, fmt, *, group="", grid_mapping=None):
    """A (time=4, latitude=4, longitude=6) store in Zarr v``fmt``: a coordinate per dimension at the root and
    ``v`` in ``group``; with ``grid_mapping`` (an EPSG code) ``v`` names a CF grid-mapping array ``crs``.
    """
    g = zarr.open_group(str(path), mode="w", zarr_format=fmt)
    for name, values in _COORDS:
        _array(g, name, values, (name,), fmt)
    attrs = {}
    if grid_mapping is not None:
        _array(g, "crs", np.int32(0), (), fmt, attrs={"epsg_code": grid_mapping})
        attrs["grid_mapping"] = "crs"
    parent = g.require_group(group) if group else g
    _array(
        parent,
        "v",
        np.ones((4, 4, 6), "float32"),
        ("time", "latitude", "longitude"),
        fmt,
        chunks=(2, 4, 6),
        attrs=attrs,
    )
    return g


def _level(g, name, step, fmt):
    """Level ``name`` of a ``_pyramid``: ``step`` degree cells over 4 x 8 degrees."""
    ny, nx = int(4 / step), int(8 / step)
    lvl = g.require_group(name)
    _array(lvl, "time", np.arange(3.0) + 1, ("time",), fmt)
    _array(lvl, "latitude", 4.0 - step * (np.arange(ny) + 0.5), ("latitude",), fmt)
    _array(lvl, "longitude", step * (np.arange(nx) + 0.5), ("longitude",), fmt)
    _array(
        lvl,
        "t2m",
        np.full((3, ny, nx), float(name), "float32"),
        ("time", "latitude", "longitude"),
        fmt,
        chunks=(1, ny, nx),
    )
    return lvl


def _pyramid(path, fmt, layout=("0", "1")):
    """A GeoZarr multiscale store with no ``spatial:transform``: each level's cell is read from its longitude
    (``_level_cell``). Level ``0`` (1 degree) is the finest, ``1`` has 2 degree cells. ``layout`` may name
    assets the store does not hold.
    """
    from databricks.labs.gbx.zarr import _geozarr

    g = zarr.open_group(str(path), mode="w", zarr_format=fmt)
    for name, step in (("0", 1.0), ("1", 2.0)):
        _level(g, name, step, fmt)
    g.attrs.update(
        {
            "zarr_conventions": [_geozarr.convention("multiscales")],
            "multiscales": {"layout": [{"asset": a} for a in layout]},
        }
    )
    return g


def _guard_after_first_task(options, rewrite):
    """A worker's first task derives the plan, a second is served from its cache; ``rewrite`` changes the
    store; the worker's next task must raise the changed-store error, and a fresh worker raises it too (so
    the rewrite is one the plan sees, and the cached worker agrees with a fresh one)."""
    reader = ZarrGbxReader(options)
    partitions = reader.partitions()
    list(reader.read(partitions[0]))  # derives and caches the plan
    list(reader.read(partitions[0]))  # served from the cache, store unchanged
    rewrite()
    with pytest.raises(ZarrError, match="changed between planning this read"):
        list(reader.read(partitions[0]))
    datasource._task_state.cache_clear()  # a fresh worker
    with pytest.raises(ZarrError, match="changed between planning this read"):
        list(reader.read(partitions[0]))


@pytest.mark.parametrize("fmt", [2, 3])
def test_a_grid_mapping_rewritten_after_a_workers_first_task_is_not_read_stale(
    tmp_path, fmt
):
    """The CF grid-mapping array is neither a variable read nor a coordinate, yet the tiles' CRS comes from it:
    a cached worker must not stamp the old CRS on tiles of the store as it is now."""
    path = tmp_path / "s.zarr"
    _small_store(path, fmt, grid_mapping="EPSG:4326")

    def rewrite():
        zarr.open_group(str(path), mode="r+")["crs"].attrs["epsg_code"] = "EPSG:4269"

    _guard_after_first_task(
        {"path": str(path), "variables": "v", "output": "tiles"}, rewrite
    )


@pytest.mark.parametrize("output", ["blocks", "tiles"])
@pytest.mark.parametrize("fmt", [2, 3])
def test_a_variable_added_after_a_workers_first_task_is_not_read_stale(
    tmp_path, fmt, output
):
    """With no ``variables`` option the plan is every gridded variable of the store: one added after the
    worker's first task is a store the plan did not count."""
    path = tmp_path / "s.zarr"
    g = _small_store(path, fmt)

    def rewrite():
        dims = ("time", "latitude", "longitude")
        _array(g, "w", np.zeros((4, 4, 6), "float32"), dims, fmt, chunks=(2, 4, 6))

    _guard_after_first_task({"path": str(path), "output": output}, rewrite)


@pytest.mark.parametrize("how", ["array", "values only"])
@pytest.mark.parametrize("output", ["blocks", "tiles"])
@pytest.mark.parametrize("fmt", [2, 3])
def test_a_level_not_read_rewritten_after_a_workers_first_task_is_not_read_stale(
    tmp_path, fmt, output, how
):
    """A multiscale read picks its level from every level's longitude (``_level_cell``): level ``1`` rewritten
    finer than ``0`` makes ``1`` the level to read, though the plan read none of ``1``'s data. Rewritten as a
    new array (its document too) or its values only (the chunk file alone changes).
    """
    path = tmp_path / "s.zarr"
    g = _pyramid(path, fmt)
    finer = 0.5 * (np.arange(4) + 0.5)

    def rewrite():
        if how == "array":
            _array(g["1"], "longitude", finer, ("longitude",), fmt)
        else:
            g["1"]["longitude"][:] = finer

    _guard_after_first_task(
        {"path": str(path), "variables": "t2m", "output": output}, rewrite
    )


@pytest.mark.parametrize("output", ["blocks", "tiles"])
@pytest.mark.parametrize("fmt", [2, 3])
def test_coordinate_values_rewritten_after_a_workers_first_task_are_not_read_stale(
    tmp_path, fmt, output
):
    """The plan's labels, cell steps and bounds come from the coordinates' chunk files: rewriting the values
    alone (``arr[:] = ...``, no document changes) must not leave a cached worker on the old labels.
    """
    path = tmp_path / "s.zarr"
    g = _small_store(path, fmt)

    def rewrite():
        g["longitude"][:] = np.arange(6.0) * 0.5 + 10.25

    _guard_after_first_task(
        {"path": str(path), "variables": "v", "output": output}, rewrite
    )


@pytest.mark.parametrize("output", ["blocks", "tiles"])
@pytest.mark.parametrize("fmt", [2, 3])
def test_a_nearer_coordinate_added_after_a_workers_first_task_is_not_read_stale(
    tmp_path, fmt, output
):
    """A document that was not there when the plan was made: a coordinate added in the variable's own group is
    nearer than the root's (``_coordinate_of``), so the labels change."""
    path = tmp_path / "s.zarr"
    g = _small_store(path, fmt, group="g")

    def rewrite():
        _array(g["g"], "time", np.arange(4.0) + 100, ("time",), fmt)

    _guard_after_first_task(
        {"path": str(path), "variables": "g/v", "output": output}, rewrite
    )


@pytest.mark.parametrize("output", ["blocks", "tiles"])
def test_a_zattrs_created_after_a_workers_first_task_is_not_read_stale(
    tmp_path, output
):
    """Zarr v2: an array with no ``.zattrs`` has unnamed dimensions, so ``time`` is no coordinate of ``v``;
    the ``.zattrs`` written later names its dimension, and ``time`` labels ``v``'s time axis.
    """
    path = tmp_path / "s.zarr"
    _small_store(path, 2)
    zattrs = path / "time" / ".zattrs"
    zattrs.unlink()

    def rewrite():
        zattrs.write_text(json.dumps({"_ARRAY_DIMENSIONS": ["time"]}))

    _guard_after_first_task(
        {"path": str(path), "variables": "v", "output": output}, rewrite
    )


@pytest.mark.parametrize("output", ["blocks", "tiles"])
@pytest.mark.parametrize("fmt", [2, 3])
def test_a_layout_level_built_after_a_workers_first_task_is_not_read_stale(
    tmp_path, fmt, output
):
    """The layout names a level the store does not hold yet: the plan scans its (absent) group for a
    longitude and finds none. Built later, finer than ``0``, it is the level a fresh plan reads; a cached
    worker must see it arrive."""
    path = tmp_path / "p.zarr"
    g = _pyramid(path, fmt, layout=("0", "1", "2"))
    assert not (path / "2").exists()

    def rewrite():
        _level(g, "2", 0.5, fmt)

    _guard_after_first_task(
        {"path": str(path), "variables": "t2m", "output": output}, rewrite
    )


@pytest.mark.parametrize("output", ["blocks", "tiles"])
@pytest.mark.parametrize("fmt", [2, 3])
def test_a_coordinate_added_while_a_worker_derives_its_plan_is_seen(
    tmp_path, monkeypatch, fmt, output
):
    """A coordinate looked up and not found is absent as of the lookup: one that arrives later in the same
    derivation (here, while the plan reads its coordinates) is a difference at the worker's next task.
    """
    from databricks.labs.gbx.zarr import _read

    path = tmp_path / "s.zarr"
    g = _small_store(path, fmt, group="g")
    options = {"path": str(path), "variables": "g/v", "output": output}
    reader = ZarrGbxReader(options)
    partitions = reader.partitions()
    real = _read._read_coordinates
    done = []

    def reading(src, paths):
        if (
            src.record is not None and not done
        ):  # a worker's derivation, after its lookups
            done.append(1)
            _array(g["g"], "time", np.arange(4.0) + 100, ("time",), fmt)
        return real(src, paths)

    monkeypatch.setattr(_read, "_read_coordinates", reading)
    list(reader.read(partitions[0]))  # derives: the store it looked at is the planner's
    assert done
    with pytest.raises(ZarrError, match="changed between planning this read"):
        list(reader.read(partitions[0]))
    datasource._task_state.cache_clear()  # a fresh worker
    with pytest.raises(ZarrError, match="changed between planning this read"):
        list(reader.read(partitions[0]))


def _agree_after_first_task(options, rewrite) -> bool:
    """Whether a cached worker and a fresh one agree on the store after ``rewrite`` (both read, or both refuse
    with the changed-store error); returns whether they refused."""

    def refused(reader, part) -> bool:
        try:
            list(reader.read(part))
        except ZarrError as e:
            assert "changed between planning this read" in str(e)
            return True
        return False

    reader = ZarrGbxReader(options)
    partitions = reader.partitions()
    list(reader.read(partitions[0]))  # derives and caches
    list(reader.read(partitions[0]))  # cached
    rewrite()
    cached = refused(reader, partitions[0])
    datasource._task_state.cache_clear()
    fresh = refused(reader, partitions[0])
    assert (
        cached == fresh
    ), f"cached worker refused={cached}, fresh worker refused={fresh}"
    return fresh


def _text_store(path, fmt, layout="plain"):
    """v over (scenario, latitude, longitude) whose scenario coordinate is text. ``layout="sharded+crc32c"``
    (Zarr v3) stores it in shards with a checksum after ``sharding_indexed``: zarr-python reads it, GeoBrix
    does not parse that layout as bytes (``_meta.byte_probe``)."""
    g = zarr.open_group(str(path), mode="w", zarr_format=fmt)
    kw = (
        {"dimension_names": ("scenario",)}
        if fmt == 3
        else {"attributes": {"_ARRAY_DIMENSIONS": ["scenario"]}}
    )
    if layout == "sharded+crc32c":
        from zarr.codecs import Crc32cCodec, ShardingCodec, VLenUTF8Codec

        kw["serializer"] = ShardingCodec(chunk_shape=(1,), codecs=[VLenUTF8Codec()])
        kw["compressors"] = [Crc32cCodec()]
    s = g.create_array("scenario", shape=(3,), chunks=(3,), dtype=str, **kw)
    s[:] = np.array(["ssp126", "ssp245", "ssp585"], dtype=object)
    for name, values in _COORDS[1:]:
        _array(g, name, values, (name,), fmt)
    _array(
        g,
        "v",
        np.ones((3, 4, 6), "float32"),
        ("scenario", "latitude", "longitude"),
        fmt,
        chunks=(1, 4, 6),
    )
    return g


@pytest.mark.parametrize(
    "fmt, layout",
    [(2, "plain"), (3, "plain"), (3, "sharded+crc32c")],
    ids=["v2", "v3", "v3-sharded+crc32c"],
)
@pytest.mark.parametrize("output", ["blocks", "tiles"])
def test_text_labels_rewritten_after_a_workers_first_task_are_not_read_stale(
    tmp_path, fmt, layout, output
):
    """A text coordinate's labels are chunk data the plan reads with zarr-python: rewritten in place (no
    document changes), a cached worker must refuse as a fresh one does, whether or not GeoBrix parses the
    array's layout."""
    from databricks.labs.gbx.zarr._meta import byte_probe

    path = tmp_path / "t.zarr"
    _text_store(path, fmt, layout)
    metas = {
        f"scenario/{n}": (path / "scenario" / n).read_bytes()
        for n in ("zarr.json", ".zarray", ".zattrs")
        if (path / "scenario" / n).exists()
    }
    assert (byte_probe(metas, "scenario") is None) is (layout != "plain")

    def rewrite():
        zarr.open_group(str(path), mode="r+")["scenario"][:] = np.array(
            ["a", "b", "c"], dtype=object
        )

    assert _agree_after_first_task(
        {"path": str(path), "variables": "v", "output": output}, rewrite
    )


@pytest.mark.parametrize("output", ["blocks", "tiles"])
@pytest.mark.parametrize("fmt", [2, 3])
def test_a_level_under_a_corrupt_group_document_gaining_children_agrees(
    tmp_path, fmt, output
):
    """A layout level whose group document is not JSON: arrays written under it later (its document left as
    it is) leave a cached worker where a fresh one is."""
    path = tmp_path / "p.zarr"
    g = _pyramid(path, fmt, layout=("0", "1", "2"))
    (path / "2").mkdir()
    (path / "2" / ("zarr.json" if fmt == 3 else ".zgroup")).write_text("not json")

    def rewrite():  # a finer level's arrays, moved in under the corrupt document
        import shutil

        _level(
            zarr.open_group(str(tmp_path / "x"), mode="w", zarr_format=fmt),
            "2",
            0.5,
            fmt,
        )
        for child in (tmp_path / "x" / "2").iterdir():
            if child.is_dir():
                shutil.move(str(child), str(path / "2" / child.name))

    _agree_after_first_task(
        {"path": str(path), "variables": "t2m", "output": output}, rewrite
    )
    del g


@pytest.mark.parametrize(
    "change, variables, derived",
    [
        ("touched", "v", True),
        ("stray directory", "v", False),
        ("array not read", "v", False),
        ("stray directory", None, True),
    ],
)
@pytest.mark.parametrize("fmt", [2, 3])
def test_a_touched_but_unchanged_store_is_read_on(
    tmp_path, fmt, change, variables, derived
):
    """A difference the plan does not depend on never refuses a read. A document only touched is a difference
    the check sees: the plan is derived again, finds the planner's fingerprint, and the task reads. A directory
    or an array a plan of named ``variables`` never looked at is not in its identity: the cached plan serves
    the task. A plan of every variable lists the store, so a new directory derives it again, and it reads on.
    """
    import os

    path = tmp_path / "s.zarr"
    g = _small_store(path, fmt)
    options = {"path": str(path), "output": "blocks"}
    if variables:
        options["variables"] = variables
    reader = ZarrGbxReader(options)
    partitions = reader.partitions()
    first = _cells(reader, partitions)
    part = partitions[0]
    before = datasource._task_state(part.nonce, reader._key, part.cap)
    if change == "touched":
        doc = path / "v" / ("zarr.json" if fmt == 3 else ".zarray")
        st = doc.stat()
        os.utime(doc, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))
    elif change == "stray directory":
        (path / "notes").mkdir()
    else:
        dims = ("time", "latitude", "longitude")
        _array(g, "w", np.zeros((4, 4, 6), "float32"), dims, fmt)
    assert _cells(reader, partitions) == first
    after = datasource._task_state(part.nonce, reader._key, part.cap)
    assert (after is not before) is derived
    assert after.fingerprint == before.fingerprint


@pytest.mark.parametrize("fmt", [2, 3])
def test_a_named_plans_identity_is_what_its_decisions_looked_at(tmp_path, fmt):
    """With named ``variables`` the identity is the entries of the nodes the plan looked up (the variable, each
    coordinate candidate from its group up to the root, the grid-mapping candidates, the groups above them),
    found or not, and the chunk files of the coordinates it read; never an array it did not look at, and no
    listing. So it is the same with 40 unrelated arrays in the store as with none."""
    path = tmp_path / "s.zarr"
    g = _small_store(path, fmt, group="a/b", grid_mapping="EPSG:4326")
    # a tiles plan: its CRS is the grid mapping's (a blocks plan never looks the grid mapping up)
    key = tuple(
        sorted({"path": str(path), "variables": "a/b/v", "output": "tiles"}.items())
    )

    def identity():
        datasource._task_state.cache_clear()
        return datasource._task_state("n", key, None).identity

    lean = identity()
    dims = ("time", "latitude", "longitude")
    for i in range(40):
        _array(g, f"u{i:02d}", np.zeros((4, 4, 6), "float32"), dims, fmt)
    wide = identity()
    assert [e[:2] for e in wide] == [e[:2] for e in lean]
    nodes = {rel.rpartition("/")[0] for kind, rel, _ in wide if kind == "doc"}
    assert not any(n.startswith("u") for n in nodes)
    assert {"", "a", "a/b", "a/b/v", "time", "latitude", "longitude", "crs"} <= nodes
    absent = {
        rel.rpartition("/")[0] for kind, rel, v in wide if kind == "doc" and v is None
    }
    assert {"a/b/time", "a/time", "a/b/crs"} <= absent  # looked up, not there
    chunks = sorted(rel for kind, rel, _ in wide if kind == "chunk")
    assert [c.split("/")[0] for c in chunks] == ["latitude", "longitude", "time"]
    assert not [e for e in wide if e[0] == "dir"]
    assert len(wide) == NAMED_IDENTITY[fmt], wide


NAMED_IDENTITY = {
    3: 20,
    2: 37,
}  # entries of test_a_named_plans_identity_is_what_its_decisions_looked_at


@pytest.mark.parametrize(
    "store", ["era5_v2", "era5_v3_sharded", "pyramid_v2", "pyramid_v3", "nested_v2"]
)
def test_the_identity_is_every_document_the_plan_read(tmp_path, request, store):
    """By construction: a plan of every variable walks the whole store, so its identity is what the metadata
    walk read (each document, each path it found absent, each group listing), recorded as it read it. Every
    document the plan holds is in it but ``.zmetadata``, which only hints the walk (the plan's documents are
    each node's own).
    """
    if store.startswith("pyramid"):
        path = tmp_path / "p.zarr"
        _pyramid(path, int(store[-1]))
    elif store == "nested_v2":
        path = tmp_path / "n.zarr"
        _small_store(path, 2, group="a/b", grid_mapping="EPSG:4326")
        zarr.consolidate_metadata(str(path), zarr_format=2)
    else:
        path = request.getfixturevalue(store)
    opts = datasource.parse_options({"path": str(path), "output": "blocks"})
    src = datasource._open(opts)[0]
    datasource._task_state.cache_clear()
    state = datasource._task_state(
        "n", tuple(sorted({"path": str(path)}.items())), None
    )
    docs = {rel for kind, rel, _ in state.identity if kind == "doc"}
    dirs = {rel for kind, rel, _ in state.identity if kind == "dir"}
    assert set(src.metas) - {".zmetadata"} <= docs
    assert ".zmetadata" not in docs
    groups = {""}
    for key, raw in src.metas.items():
        node, _, doc = key.rpartition("/")
        if doc == ".zgroup" or (
            doc == "zarr.json" and json.loads(raw).get("node_type") == "group"
        ):
            groups.add(node)
    assert groups <= dirs  # every group was listed
    # documents probed and found absent are in it too (``None``): the root of either format has one
    assert any(v is None for kind, _, v in state.identity if kind == "doc")


def _probe_store(path):
    """The layout of the probe store (``ida_msl_default.zarr``, ERA5 mean sea-level pressure): Zarr v2 with
    ``.zmetadata``, root ``.zattrs``, three coordinates, one variable, and a file that is no document.
    """
    g = zarr.open_group(str(path), mode="w", zarr_format=2)
    g.attrs["Conventions"] = "CF-1.6"
    for name, values in _COORDS:
        _array(g, name, values, (name,), 2)
    _array(
        g,
        "mean_sea_level_pressure",
        np.ones((4, 4, 6), "float32"),
        ("time", "latitude", "longitude"),
        2,
        chunks=(1, 4, 6),
    )
    zarr.consolidate_metadata(str(path), zarr_format=2)
    (path / "_gbx_cut.json").write_text("{}")


# probe store, per cached task: 12 document stats (4 root paths, 2 per array x 4), 3 coordinate chunk stats,
# and for a plan of every variable 1 listing of the root
PER_TASK_REQUESTS = {"named": 15, "every": 16}


@pytest.mark.parametrize("plan", ["named", "every"])
@pytest.mark.parametrize("output", ["blocks", "tiles"])
def test_the_per_task_identity_check_asks_for_stats_and_listings_only(
    tmp_path, monkeypatch, output, plan
):
    """A task served from the worker's cache stats each document the plan read (and each path it found absent)
    and lists each group it listed: one request each, issued together, nothing opened. The count on the probe
    store's layout is pinned from both sides."""
    import builtins
    import os

    path = tmp_path / "ida.zarr"
    _probe_store(path)
    options = {"path": str(path), "output": output}
    if plan == "named":
        options["variables"] = "mean_sea_level_pressure"
    reader = ZarrGbxReader(options)
    partitions = reader.partitions()
    list(reader.read(partitions[0]))  # derive and cache
    seen = []
    real = {"stat": os.stat, "listdir": os.listdir, "scandir": os.scandir}
    real_open = builtins.open

    def counting(name):
        def call(p, *a, **k):
            seen.append((name, os.fspath(p)))
            return real[name](p, *a, **k)

        return call

    for name in real:
        monkeypatch.setattr(os, name, counting(name))
    monkeypatch.setattr(
        builtins,
        "open",
        lambda f, *a, **k: (seen.append(("open", str(f))), real_open(f, *a, **k))[1],
    )
    state = datasource._current_state(
        partitions[0].nonce, reader._key, partitions[0].cap
    )
    monkeypatch.undo()
    kinds = sorted({k for k, _ in seen})
    assert kinds == (["listdir", "stat"] if plan == "every" else ["stat"]), seen
    assert 10 <= len(seen) <= PER_TASK_REQUESTS[plan], (len(seen), seen)
    asked = sorted(os.path.relpath(p, path) for _, p in seen)
    assert asked == sorted(rel or "." for _, rel, _ in state.identity)  # each once
    assert sum(1 for k, _ in seen if k == "stat") == 15  # 12 documents, 3 chunk files


def test_the_tile_cap_follows_the_runtime(tmp_path, monkeypatch):
    """A session-free reader takes the largest tile a task may hold from the runtime probe
    (as raster_gbx sizes its tiles): 64 MiB on Serverless, 256 MiB on classic, and
    GBX_STREAM_MAX_BYTES wins. It is planned once, on the planner, and travels in the tiles.
    """
    from databricks.labs.gbx.pyrx.core import budget

    path = tmp_path / "s.zarr"
    _growing(path)

    def cap():
        reader = ZarrGbxReader({"path": str(path), "output": "tiles"})
        first = next(iter(reader.read(reader.partitions()[0])))
        meta = dict(first.to_pylist()[0]["tile"]["metadata"])  # an Arrow map
        return json.loads(meta["zarr_meta"])["cap"]

    monkeypatch.delenv("GBX_STREAM_MAX_BYTES", raising=False)
    monkeypatch.setattr(budget, "runtime_kind", lambda: "serverless")
    assert cap() == 64 * 1024**2
    monkeypatch.setattr(budget, "runtime_kind", lambda: "classic")
    assert cap() == 256 * 1024**2
    monkeypatch.setenv("GBX_STREAM_MAX_BYTES", "12345")
    assert cap() == 12345


def test_the_tile_cap_is_the_one_the_registration_carried(tmp_path, monkeypatch):
    """A registered reader plans by the stream cap the driver carried (``carrying_source``): on standard access mode
    the planner sees a worker's signals (``test._standard_access``), whose own probe says Serverless, while the
    driver's says classic (256 MiB)."""
    from test import _standard_access

    path = tmp_path / "s.zarr"
    _growing(path)
    _standard_access.apply(monkeypatch, "worker")
    monkeypatch.delenv("GBX_STREAM_MAX_BYTES", raising=False)
    reader = ZarrGbxReader({"path": str(path), "output": "tiles"})
    reader._gbx_read_cap = 256 * 1024**2
    first = next(iter(reader.read(reader.partitions()[0])))
    meta = dict(first.to_pylist()[0]["tile"]["metadata"])
    assert json.loads(meta["zarr_meta"])["cap"] == 256 * 1024**2


# --- the shape of the source ------------------------------------------------------------


def test_no_pushfilters_method():
    """On Serverless env 6 a reader that merely defines pushFilters fails with
    DATA_SOURCE_PUSHDOWN_DISABLED (measured); pruning is option-based."""
    from pyspark.sql.datasource import DataSource, DataSourceReader

    # PySpark 4.1 (Databricks 19) gives the base classes a pushFilters of their own: what must hold is no override
    assert getattr(ZarrGbxReader, "pushFilters", None) is getattr(
        DataSourceReader, "pushFilters", None
    )
    assert getattr(ZarrGbxDataSource, "pushFilters", None) is getattr(
        DataSource, "pushFilters", None
    )


def test_register_lists_zarr_gbx(spark, era5_v3_sharded):
    from databricks.labs.gbx import manager as gbx_manager

    assert ZarrGbxDataSource in manifest.datasource_classes()
    assert ZarrGbxDataSource.name() == "zarr_gbx"
    gbx_manager.register_sources(
        spark, only=["zarr_gbx"]
    )  # the bare name works too: "zarr"
    assert _load(spark, era5_v3_sharded, variables="t2m", isel={"time": [0, 1]}).count()


# --- what a read task loads and asks the store ------------------------------------------
#
# A Serverless read task is a fresh Python process that plans again (the guard above), so each import
# and each request of a plan is paid by every task. Measured (Task P, warm read task of 7.0 s): zarr-python
# 1.5 s (2.3 to 3.0 s cold), xarray with pandas 1.6 s, tensorstore 0.7 s.


def test_planning_a_tiles_read_loads_no_zarr_python_xarray_or_pandas(era5_v2):
    """The plan reads the coordinates through tensorstore and decodes them with numpy: no zarr-python,
    numcodecs, xarray or pandas is imported (tensorstore is the env6 ``[zarr]`` extra's reader).
    """
    pytest.importorskip("tensorstore")
    import subprocess
    import sys

    code = (
        "import sys\n"
        "from databricks.labs.gbx.zarr import datasource\n"
        f"opts = datasource.parse_options({{'path': {str(era5_v2)!r}, 'output': 'tiles'}})\n"
        "plans = datasource._tile_plans(opts, 64 * 1024**2)\n"
        "assert plans and plans[0].n_tiles > 0\n"
        "bad = [m for m in ('zarr', 'numcodecs', 'xarray', 'pandas') if m in sys.modules]\n"
        "assert not bad, bad\n"
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr


@pytest.mark.parametrize("engine", ["auto", "zarr", "tensorstore"])
def test_a_blocks_read_task_loads_no_gdal_rasterio_pyproj_or_netcdf_reader(
    era5_v2, engine
):
    """A blocks read task (options, plan and read) resolves no CRS: it imports none of GDAL, rasterio, pyproj
    or the netcdf/raster readers (``ds.netcdf`` imports rasterio through ``core.crs``: about 1 s per Serverless
    read task, each a fresh Python process)."""
    if engine == "tensorstore":
        pytest.importorskip("tensorstore")
    import subprocess
    import sys

    code = (
        "import sys\n"
        "from databricks.labs.gbx.zarr import datasource\n"
        f"r = datasource.ZarrGbxReader({{'path': {str(era5_v2)!r}, 'output': 'blocks', 'engine': {engine!r}}})\n"
        "parts = r.partitions()\n"
        "assert sum(b.num_rows for b in r.read(parts[0])) > 0\n"
        "bad = [m for m in ('osgeo', 'rasterio', 'pyproj', 'databricks.labs.gbx.ds.netcdf',\n"
        "                   'databricks.labs.gbx.ds.raster', 'databricks.labs.gbx.core.crs') if m in sys.modules]\n"
        "assert not bad, bad\n"
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr


REQUESTS_PER_PLAN = 17  # era5_v2: 15 opens, 1 listing of the root and 1 stat (23 with the 6 format probes of 3 coordinates)


def test_the_plan_of_a_store_asks_for_each_document_once(era5_v2, monkeypatch):
    """Requests per plan, as Python sees them (open, listdir, scandir, stat): no path is asked for twice,
    and the count is pinned from both sides. The planner and each task plan again on purpose (the guard
    above); within one plan there is no repeat. Tensorstore's own C++ reads are not counted: it is handed
    the documents the plan has read, so a store with them removed still opens (test_engine).
    """
    import os
    import sys

    root = str(era5_v2)
    seen: list[tuple[str, str]] = []
    live = {"on": False}

    def hook(event, args):
        if live["on"] and event in ("open", "os.listdir", "os.scandir") and args:
            target = args[0]
            if isinstance(target, (str, os.PathLike)) and os.fspath(target).startswith(
                root
            ):
                seen.append((event, os.fspath(target)))

    real_stat = os.stat

    def counting_stat(path, *a, **k):
        if live["on"] and isinstance(path, (str, os.PathLike)):
            if os.fspath(path).startswith(root):
                seen.append(("stat", os.fspath(path)))
        return real_stat(path, *a, **k)

    sys.addaudithook(hook)  # a hook cannot be removed: ``live`` switches it off
    monkeypatch.setattr(os, "stat", counting_stat)
    opts = datasource.parse_options({"path": root, "output": "tiles"})
    live["on"] = True
    try:
        datasource._tile_plans(opts, 64 * 1024**2)
    finally:
        live["on"] = False
    # an open and a stat of one document are a repeat, and so are two listings of one directory: a store
    # with no .zmetadata lists its root once, to look for it and for the arrays
    paths = [p for e, p in seen if e in ("open", "stat")]
    again = sorted({p for p in paths if paths.count(p) > 1})
    assert not again, [p.replace(root, "") for p in again]
    lists = [p for e, p in seen if e in ("os.listdir", "os.scandir")]
    assert len(lists) == len(set(lists)), sorted(lists)
    assert 10 <= len(seen) <= REQUESTS_PER_PLAN, len(seen)


@pytest.mark.parametrize("installed", [True, False])
def test_engine_auto_reads_a_blocks_task_with_tensorstore_where_it_is_installed(
    era5_v2, monkeypatch, installed
):
    """Measured on Serverless, one 16 MiB unit of 1 to 4096 chunks: tensorstore read it in less time than zarr-python
    at every count, in a fresh read task (0.55 vs 1.55 s at 1 chunk, 14.1 vs 20.0 s at 4096) and again in the same
    process. ``auto`` is tensorstore, and zarr-python where tensorstore is not installed.
    """
    from databricks.labs.gbx.zarr import _engine

    if installed:
        pytest.importorskip("tensorstore")
    opened = []
    real_ts, real_zarr = _engine._open_tensorstore, _engine._open_zarr

    def ts(*a, **k):
        opened.append("tensorstore")
        return real_ts(*a, **k)

    def zr(*a, **k):
        opened.append("zarr")
        return real_zarr(*a, **k)

    monkeypatch.setattr(_engine, "_open_tensorstore", ts)
    monkeypatch.setattr(_engine, "_open_zarr", zr)
    monkeypatch.setattr(_engine, "_tensorstore_importable", lambda: installed)
    r = datasource.ZarrGbxReader({"path": str(era5_v2), "output": "blocks"})
    parts = r.partitions()
    assert sum(b.num_rows for b in r.read(parts[0])) > 0
    assert set(opened) == {"tensorstore" if installed else "zarr"}


def _codec_store(path, case):
    """v over (time, latitude, longitude) written with a codec or filter tensorstore's zarr driver lacks, its
    coordinates too (``time`` carries the same codec)."""
    import numcodecs
    import zarr.codecs as zc

    fmt, kw = {
        "v2-delta": (2, {"filters": [numcodecs.Delta(dtype="f8")]}),
        "v2-fixedscaleoffset": (
            2,
            {
                "filters": [
                    numcodecs.FixedScaleOffset(
                        offset=0, scale=100, dtype="f8", astype="i4"
                    )
                ]
            },
        ),
        "v2-lz4": (2, {"compressors": numcodecs.LZ4()}),
        "v3-numcodecs-delta": (3, {"filters": [zc.Delta(dtype="f8")]}),
        "v3-numcodecs-lz4": (3, {"compressors": [zc.LZ4()]}),
    }[case]
    g = zarr.open_group(str(path), mode="w", zarr_format=fmt)
    for name, values in _COORDS:
        dims = {"dimension_names": (name,)} if fmt == 3 else {}
        attrs = {} if fmt == 3 else {"_ARRAY_DIMENSIONS": [name]}
        a = g.create_array(
            name,
            shape=values.shape,
            chunks=values.shape,
            dtype="f8",
            attributes=attrs,
            **dims,
            **kw,
        )
        a[:] = values
    dims = {"dimension_names": ("time", "latitude", "longitude")} if fmt == 3 else {}
    attrs = {} if fmt == 3 else {"_ARRAY_DIMENSIONS": ["time", "latitude", "longitude"]}
    v = g.create_array(
        "v",
        shape=(4, 4, 6),
        chunks=(2, 4, 6),
        dtype="f8",
        attributes=attrs,
        **dims,
        **kw,
    )
    v[:] = np.arange(96, dtype="f8").reshape(4, 4, 6) / 4
    return g


_CODEC_CASES = [
    "v2-delta",
    "v2-fixedscaleoffset",
    "v2-lz4",
    "v3-numcodecs-delta",
    "v3-numcodecs-lz4",
]


def _rows(path, **options):
    r = datasource.ZarrGbxReader({"path": str(path), "variables": "v", **options})
    return sorted(
        (
            tuple(row)
            for p in r.partitions()
            for b in r.read(p)
            for row in b.to_pylist()
        ),
        key=repr,
    )


@pytest.mark.parametrize("case", _CODEC_CASES)
@pytest.mark.parametrize("output", ["blocks", "table"])
def test_engine_auto_reads_with_zarr_python_what_tensorstore_does_not_decode(
    tmp_path, case, output
):
    """``auto`` prefers tensorstore, never at the cost of a read: an array whose codecs or filters tensorstore's
    zarr driver lacks is read by zarr-python, as ``engine="zarr"`` reads it. ``engine="tensorstore"`` refuses it
    with a ``Fix:``."""
    pytest.importorskip("tensorstore")
    from databricks.labs.gbx.zarr import _engine
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    _codec_store(tmp_path / "s.zarr", case)
    path = tmp_path / "s.zarr"
    assert datasource.parse_options({"path": str(path)}).engine == "auto"
    want = _rows(path, output=output, engine="zarr")
    assert want and _rows(path, output=output) == want
    with pytest.raises(ZarrUnsupported) as err:
        _rows(path, output=output, engine="tensorstore")
    assert "Fix:" in str(err.value) and "engine='zarr'" in str(err.value)
    assert not _engine.tensorstore_reads(
        _register_meta(path, "v")
    ), "the codec check should send this array to zarr-python without a failed open"


def _register_meta(path, name):
    from databricks.labs.gbx.zarr import _register

    return _register.read_base_metadata(str(path))[1][name]


def test_engine_auto_keeps_tensorstore_for_the_codecs_it_reads(tmp_path):
    """Blosc, zstd, zlib, gzip, bz2, crc32c, transpose and sharding: tensorstore reads them, and ``auto`` keeps it."""
    pytest.importorskip("tensorstore")
    import numcodecs
    import zarr.codecs as zc

    from databricks.labs.gbx.zarr import _engine

    cases = {
        "v2-blosc": (2, {"compressors": numcodecs.Blosc()}),
        "v2-zstd": (2, {"compressors": numcodecs.Zstd()}),
        "v2-zlib": (2, {"compressors": numcodecs.Zlib()}),
        "v2-bz2": (2, {"compressors": numcodecs.BZ2()}),
        "v2-none": (2, {"compressors": None}),
        "v3-blosc": (3, {"compressors": [zc.BloscCodec()]}),
        "v3-zstd-crc32c": (3, {"compressors": [zc.ZstdCodec(), zc.Crc32cCodec()]}),
        "v3-sharded": (3, {"shards": (4, 6), "compressors": [zc.ZstdCodec()]}),
        "v3-transpose": (3, {"filters": [zc.TransposeCodec(order=(1, 0))]}),
    }
    for case, (fmt, kw) in cases.items():
        path = tmp_path / f"{case}.zarr"
        a = zarr.create_array(
            str(path), shape=(4, 6), chunks=(2, 6), dtype="f4", zarr_format=fmt, **kw
        )
        a[:] = np.arange(24, dtype="f4").reshape(4, 6)
        meta = _engine.open_plain_array(str(tmp_path), f"{case}.zarr", engine="auto")
        assert type(meta).__name__ == "_TensorstorePlainArray", case


# --- the reader carries the planner's state to its tasks ------------------------------------


def _wide_v2(path, n=12):
    """A Zarr v2 store of ``n`` gridded variables with coordinates, unconsolidated (each node is read)."""
    import zarr as _zarr

    g = _zarr.open_group(str(path), mode="w", zarr_format=2)
    for name, values in _COORDS:
        a = g.create_array(
            name,
            shape=values.shape,
            dtype="float64",
            attributes={"_ARRAY_DIMENSIONS": [name]},
        )
        a[:] = values
    for i in range(n):
        a = g.create_array(
            f"v{i:02d}",
            shape=(4, 4, 6),
            chunks=(2, 4, 6),
            dtype="float32",
            attributes={"_ARRAY_DIMENSIONS": ["time", "latitude", "longitude"]},
        )
        a[:] = 1.0
    return g


def _shipped(reader):
    """The reader as a task gets it: pickled after planning, as Spark does, then unpickled."""
    from pyspark import cloudpickle

    return cloudpickle.loads(cloudpickle.dumps(reader))


@pytest.mark.parametrize("output", ["blocks", "table", "tiles"])
def test_a_task_reads_from_the_plan_the_reader_carried(tmp_path, monkeypatch, output):
    """Spark pickles the reader before partitions(): the reader plans then, carries the state, and a task
    reads from it without walking the store again. partitions() cuts its units from that same plan.
    """
    path = tmp_path / "w.zarr"
    _wide_v2(path)
    options = {"path": str(path), "output": output}
    want_reader = ZarrGbxReader(options)
    want = [b for p in want_reader.partitions() for b in want_reader.read(p)]

    reader = ZarrGbxReader(options)
    walks = []
    real = datasource._unit_plan if output != "tiles" else datasource._tile_plans
    name = "_unit_plan" if output != "tiles" else "_tile_plans"
    monkeypatch.setattr(
        datasource, name, lambda *a, **k: walks.append(1) or real(*a, **k)
    )
    task = _shipped(reader)
    partitions = reader.partitions()
    assert len(walks) == 1  # one plan for the pickle and for partitions()
    assert (
        task._carried is not None
        and task._carried.fingerprint == partitions[0].fingerprint
    )

    datasource._task_state.cache_clear()  # a fresh worker
    monkeypatch.setattr(
        datasource, "_derive_state", lambda *a: pytest.fail("a task walked the store")
    )
    got = [b for p in partitions for b in task.read(p)]
    assert [b.to_pylist() for b in got] == [b.to_pylist() for b in want]


def test_a_store_changed_after_the_carried_plan_raises_in_a_task(tmp_path):
    """The carried state is as old as the plan: a fresh worker takes again what it was derived from, and a
    store rewritten since raises the changed-store error rather than read the plan's cells.
    """
    path = tmp_path / "s.zarr"
    _growing(path)
    reader = ZarrGbxReader({"path": str(path), "variables": "v"})
    task = _shipped(reader)
    partitions = reader.partitions()
    _grow(path, 2)
    datasource._task_state.cache_clear()
    with pytest.raises(
        ZarrError, match="changed between planning this read and reading it"
    ):
        list(task.read(partitions[0]))


def test_a_touched_store_reads_on_from_the_carried_plan(tmp_path):
    """A document rewritten with the same content changes its stat, so the task derives again; the plan it
    derives is the planner's, and the task reads on."""
    import os
    import time as _time

    path = tmp_path / "w.zarr"
    _wide_v2(path, n=2)
    reader = ZarrGbxReader({"path": str(path)})
    task = _shipped(reader)
    partitions = reader.partitions()
    doc = path / "v00" / ".zattrs"
    raw = doc.read_bytes()
    _time.sleep(0.01)
    doc.write_bytes(raw)
    os.utime(doc, ns=(_time.time_ns(), _time.time_ns()))
    datasource._task_state.cache_clear()
    assert sum(b.num_rows for p in partitions for b in task.read(p)) > 0


def test_a_plan_over_the_carry_limit_is_derived_by_each_worker(tmp_path, monkeypatch):
    path = tmp_path / "w.zarr"
    _wide_v2(path, n=2)
    monkeypatch.setattr(datasource, "_CARRY_MAX", 0)
    reader = ZarrGbxReader({"path": str(path)})
    task = _shipped(reader)
    partitions = reader.partitions()
    assert task._carried is None
    datasource._task_state.cache_clear()
    assert sum(b.num_rows for p in partitions for b in task.read(p)) > 0


def test_a_plan_that_fails_raises_from_partitions_not_the_pickle(tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    reader = ZarrGbxReader({"path": str(tmp_path / "missing.zarr")})
    task = _shipped(reader)  # pickling never raises the plan's error
    assert task._carried is None
    with pytest.raises((ZarrError, ZarrUnsupported)):
        reader.partitions()


def test_a_blocks_task_from_a_carried_plan_imports_no_xarray(tmp_path):
    """A fresh task given the planner's state walks nothing and decodes no coordinate. Its blocks' fill (a v2
    fill_value of 0, which CF masking turns missing) and its cells are masked with numpy, so the task does not
    import xarray (with pandas, 1.0 to 1.7 s and about 90 MB per fresh Serverless task). pandas itself comes
    in through pyarrow (``pa.array`` of a list asks whether it is a pandas object), as in any Arrow task.
    """
    import subprocess
    import sys

    from pyspark import cloudpickle

    path = tmp_path / "w.zarr"
    _wide_v2(path, n=3)
    reader = ZarrGbxReader({"path": str(path), "output": "blocks"})
    blob = tmp_path / "r.pkl"
    blob.write_bytes(cloudpickle.dumps(reader))
    part = tmp_path / "p.pkl"
    part.write_bytes(cloudpickle.dumps(reader.partitions()[0]))
    want = [b.to_pylist() for b in reader.read(reader.partitions()[0])]
    assert want and want[0][0]["fill_value"] == "NaN"
    code = (
        "import sys, json\n"
        "from pyspark import cloudpickle\n"
        f"r = cloudpickle.loads(open({str(blob)!r}, 'rb').read())\n"
        f"p = cloudpickle.loads(open({str(part)!r}, 'rb').read())\n"
        "rows = [b.to_pylist() for b in r.read(p)]\n"
        "assert 'xarray' not in sys.modules\n"
        "print(json.dumps(rows, default=str))\n"
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout) == json.loads(json.dumps(want, default=str))


def test_small_units_share_a_partition_and_read_the_same(tmp_path, monkeypatch):
    """A store of many small arrays is one unit per array; a partition reads up to ``_UNITS_PER_TASK`` of them
    in turn, so a task's fixed costs (the identity check, the task itself) are paid once per partition, not per
    array. What is read is the same as one unit per partition."""
    path = tmp_path / "w.zarr"
    _wide_v2(path, n=40)
    options = {"path": str(path), "output": "blocks"}

    packed = ZarrGbxReader(options)
    parts = packed.partitions()
    units = [u for p in parts for u in p.units]
    assert len(units) == 40 and len(parts) == 3
    assert all(len(p.units) <= datasource._UNITS_PER_TASK for p in parts)

    single = ZarrGbxReader(options)
    single._units_per_task = 1
    one = single.partitions()
    assert len(one) == 40 and [p.units[0] for p in one] == units

    def rows(reader, partitions):
        return sorted(
            (r["variable"], tuple(r["start"]), r["data"])
            for p in partitions
            for b in reader.read(p)
            for r in b.to_pylist()
        )

    assert rows(packed, parts) == rows(single, one)


def test_a_unit_that_fills_a_partition_stays_alone(tmp_path, monkeypatch):
    """Packing never puts more decoded bytes in a partition than one unit may hold: units at the unit size
    each keep their own partition."""
    from databricks.labs.gbx.pyrx.core import budget

    path = tmp_path / "w.zarr"
    _wide_v2(path, n=4)
    monkeypatch.setattr(
        budget, "read_unit_bytes", lambda *a, **k: 1
    )  # every unit is a full one
    parts = ZarrGbxReader({"path": str(path), "output": "blocks"}).partitions()
    # the planner cuts each array's two chunks into units of one at this size too: eight units, eight partitions
    assert [len(p.units) for p in parts] == [1] * 8


def _one_per_partition(path):
    reader = ZarrGbxReader({"path": str(path), "output": "blocks"})
    reader._units_per_task = 1
    return reader, {p.units[0].array: p for p in reader.partitions()}


def _rewrite_doc(doc):
    import os
    import time as _time

    raw = json.loads(doc.read_text())
    raw["note"] = "rewritten"
    doc.write_text(json.dumps(raw))
    os.utime(doc, ns=(_time.time_ns(), _time.time_ns()))


def test_a_blocks_task_checks_what_its_arrays_depend_on(tmp_path):
    """A blocks task's check covers its own arrays, their coordinates and every shared entry (the group's
    documents and listings), not the documents of the other variables: 554 entries for a 270-array plan, about
    50 for a task of 16 arrays. Another variable rewritten after the plan leaves this task's cells as planned,
    so it reads on; a task of the rewritten variable raises."""
    path = tmp_path / "w.zarr"
    _wide_v2(path, n=6)
    reader, by_array = _one_per_partition(path)
    state = reader._plan()[1]
    scoped = datasource._scoped_identity(state, ("v00",))
    assert {e[1] for e in scoped} >= {
        "v00/.zarray",
        "v00/.zattrs",
        "time/.zarray",
        ".zgroup",
        "",
    }
    assert not any(e[1].startswith("v01/") for e in scoped)
    assert len(scoped) < len(state.identity)

    datasource._task_state.cache_clear()
    list(reader.read(by_array["v00"]))  # derives and caches the plan
    _rewrite_doc(path / "v03" / ".zattrs")
    assert sum(b.num_rows for b in reader.read(by_array["v00"])) > 0
    with pytest.raises(ZarrError, match="changed between planning this read"):
        list(reader.read(by_array["v03"]))


def test_a_variable_added_after_the_plan_reaches_every_blocks_task(tmp_path):
    """The group's listing is shared: a variable added after the plan raises in a task of any variable."""
    import zarr as _zarr

    path = tmp_path / "w.zarr"
    _wide_v2(path, n=3)
    reader, by_array = _one_per_partition(path)
    datasource._task_state.cache_clear()
    list(reader.read(by_array["v00"]))
    g = _zarr.open_group(str(path), mode="r+")
    a = g.create_array(
        "v99",
        shape=(4, 4, 6),
        chunks=(2, 4, 6),
        dtype="float32",
        attributes={"_ARRAY_DIMENSIONS": ["time", "latitude", "longitude"]},
    )
    a[:] = 2.0
    with pytest.raises(ZarrError, match="changed between planning this read"):
        list(reader.read(by_array["v00"]))


def test_a_coordinate_rewritten_after_the_plan_reaches_every_blocks_task(tmp_path):
    path = tmp_path / "w.zarr"
    _wide_v2(path, n=3)
    reader, by_array = _one_per_partition(path)
    datasource._task_state.cache_clear()
    list(reader.read(by_array["v01"]))
    import zarr as _zarr

    _zarr.open_group(str(path), mode="r+")["latitude"][:] = np.array(
        [9.5, 8.5, 7.5, 6.5]
    )
    with pytest.raises(ZarrError, match="changed between planning this read"):
        list(reader.read(by_array["v01"]))


def test_engine_auto_reads_with_zarr_python_where_tensorstore_fails_to_import(
    tmp_path, monkeypatch
):
    """A tensorstore that is installed but fails on import (a binary built for another numpy, say) is read
    around in auto mode, as a missing one is: zarr-python opens the arrays and the rows are the same.
    """
    import sys

    from databricks.labs.gbx.zarr import _engine

    path = tmp_path / "w.zarr"
    _wide_v2(path, n=2)
    want = _rows(path, variables="v00", engine="zarr")
    datasource._task_state.cache_clear()
    monkeypatch.setattr(_engine, "_tensorstore_importable", lambda: True)
    monkeypatch.setitem(
        sys.modules, "tensorstore", None
    )  # ``import tensorstore`` raises ImportError
    assert _rows(path, variables="v00") == want


def test_a_failing_unit_in_a_packed_partition_raises_its_own_error(
    tmp_path, monkeypatch
):
    """Units of one partition are read at once; one that fails surfaces its own error, type and message, and
    the read neither hangs nor goes on with the other units' rows."""
    import threading

    from databricks.labs.gbx.zarr import _read
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    path = tmp_path / "w.zarr"
    _wide_v2(path, n=12)
    reader = ZarrGbxReader({"path": str(path), "output": "blocks"})
    parts = reader.partitions()
    assert len(parts[0].units) > 1
    bad = parts[0].units[3].array
    real = _read._run_unit

    def run(cfg, unit, engine="zarr"):
        if unit.array == bad:
            raise ZarrUnsupported(
                f"cannot decode {unit.array}", fix="read it another way"
            )
        return real(cfg, unit, engine)

    monkeypatch.setattr(_read, "_run_unit", run)
    out = {}

    def go():
        try:
            list(reader.read(parts[0]))
        except Exception as e:  # noqa: BLE001 - the test inspects it
            out["error"] = e

    t = threading.Thread(target=go, daemon=True)
    t.start()
    t.join(60)
    assert not t.is_alive(), "the read hung"
    assert isinstance(out.get("error"), ZarrUnsupported)
    assert f"cannot decode {bad}" in str(out["error"]) and "Fix:" in str(out["error"])
