"""Helpers for the Zarr tests that run a read without Spark.

A ``gbx_zarr_read`` is two halves. The driver plans (``_read._plan``: which chunks, which
rows) and each Spark task runs one unit of that plan (``_read._task_function``). ``run``
feeds a plan's units to the task body one at a time, in this process, as Spark would, so a
correctness matrix (selections, dtypes, CF decoding, layouts) takes milliseconds a case
instead of a Spark job. What it leaves out is the work Spark itself does: distributing the
units, and fetching manifest rows from a Delta table. ``registered_source`` stands in for
that second part with a plain store's own files as manifest rows.

The Delta tests keep one end-to-end test per behaviour (``test_read.py``); these helpers
carry the matrix around it.
"""

import bisect
import dataclasses
import json
import math
from fractions import Fraction

import numpy as np
import pyarrow as pa
import rasterio


def plan(
    source,
    variables=None,
    sel=None,
    isel=None,
    output="blocks",
    decode=True,
    flag=None,
    access=None,
    level=None,
    resolution=None,
    bbox=None,
    bbox_crs="EPSG:4326",
    valid_time=False,
    grid_crs=None,
):
    """``(src, names, units, cfg)`` of a read of ``source``: a path (a plain store) or a
    ``registered_source``. ``access`` is the ``AccessConfig`` its tasks read with. ``level``
    and ``resolution`` pick a level of a multiscale store, as ``gbx_zarr_read`` does (the
    finest by default). ``bbox``, ``bbox_crs``, ``valid_time`` and ``grid_crs`` are
    ``gbx_zarr_read``'s, resolved by the same ``_cube_selection``."""
    from databricks.labs.gbx.zarr import _read

    src = (
        _read._open_source(None, str(source), "path", None, None)
        if isinstance(source, (str, bytes)) or hasattr(source, "__fspath__")
        else source
    )
    chosen = _read.resolve_level(src, level, resolution)
    names = _read._choose_variables(variables, src, level=chosen)
    sel, isel, valid = _read._cube_selection(
        src,
        names,
        sel,
        isel,
        output,
        decode,
        flag,
        bbox=bbox,
        bbox_crs=bbox_crs,
        grid_crs=grid_crs,
        valid_time=valid_time,
    )
    units, cfg = _read._plan(
        None, src, names, sel, isel, output, decode, flag, level=chosen, valid=valid
    )
    return src, names, units, dataclasses.replace(cfg, access=access)


def run(units, cfg):
    """Every unit through the task body, as one Spark task each; the batches in order.

    The task function is pickled and unpickled first, as Spark ships it, so a plan that
    only works because it shares memory with the driver fails here. (The pickle holds this
    process's own closure and is read back at once; nothing comes from outside.)
    """
    from pyspark import cloudpickle

    from databricks.labs.gbx.zarr import _read

    task = cloudpickle.loads(cloudpickle.dumps(_read._task_function(cfg)))
    out = []
    for i, unit in enumerate(units):
        batch = pa.record_batch(
            {"id": pa.array([i], pa.int64()), "unit": pa.array([unit.to_json()])}
        )
        out += list(task([batch]))
    return out


def read_blocks(source, **kw):
    """The block rows (dicts) of a read of ``source``, as ``gbx_zarr_read(...).collect()``."""
    _, _, units, cfg = plan(source, output="blocks", **kw)
    return [r for b in run(units, cfg) for r in b.to_pylist()]


def read_table(source, **kw):
    """``(cfg, pa.Table)`` of a table-output read of ``source``."""
    from databricks.labs.gbx.zarr import _read

    _, _, units, cfg = plan(source, output="table", **kw)
    schema = pa.schema([(n, _read._TABLE_ARROW[k]) for n, k in cfg.columns])
    batches = run(units, cfg)
    table = (
        pa.Table.from_batches(batches, schema=schema)
        if batches
        else schema.empty_table()
    )
    return cfg, table


def read_variable(spark, table, name, version_as_of=None):
    """Variable ``name`` of the store of manifest ``table``, assembled from its blocks (NaN,
    or NaT, where no block).

    The blocks come from the read's own planner and task body, run in this process
    (``run``): the manifest is queried for real, but no Spark job decodes the chunks, which
    is most of a read's cost on a local session. The Spark-distributed read has its
    end-to-end tests in test_read.py.
    """
    from databricks.labs.gbx.zarr import _read
    from databricks.labs.gbx.zarr._read import block_to_numpy

    src = _read._open_source(spark, table, "table", version_as_of, None)
    names = _read._choose_variables([name], src)
    units, cfg = _read._plan(spark, src, names, None, None, "blocks", True, None)
    rows = [r for b in run(units, cfg) for r in b.to_pylist()]
    stops = [r["stop"] for r in rows]
    shape = tuple(max(s[i] for s in stops) for i in range(len(stops[0])))
    first = block_to_numpy(rows[0])
    out = np.full(shape, np.nan if first.dtype.kind == "f" else 0, dtype=first.dtype)
    if first.dtype.kind == "M":
        out = np.full(shape, np.datetime64("NaT"), dtype=first.dtype)
    for r in rows:
        out[tuple(slice(a, b) for a, b in zip(r["start"], r["stop"]))] = block_to_numpy(
            r
        )
    return out


DIMS = ("time", "latitude", "longitude")


def history(spark, table) -> str:
    """The Delta history of ``table``, one ``version operation parameters`` line per version: a failure message that
    names a version no GeoBrix call made (a platform's compaction, say) without another run to find it.
    """
    try:
        rows = (
            spark.sql(f"DESCRIBE HISTORY {table}")
            .select("version", "operation", "operationParameters")
            .orderBy("version")
            .collect()
        )
    except (
        Exception
    ) as e:  # noqa: BLE001 - a message must not hide the failure it explains
        return f"(no history: {type(e).__name__}: {e})"
    return "\n".join(
        f"{r['version']} {r['operation']} {dict(r['operationParameters'] or {})}"
        for r in rows
    )


def blocks_frame(spark, *blocks):
    """A blocks DataFrame of ``(variable, start, values)``; values are decoded values."""
    from databricks.labs.gbx.zarr._read import BLOCKS_SCHEMA

    rows = []
    for name, start, values in blocks:
        values = np.ascontiguousarray(values)
        rows.append(
            (
                name,
                [name] if name in DIMS else list(DIMS[-values.ndim :]),
                list(start),
                [a + n for a, n in zip(start, values.shape)],
                None,
                None,
                values.dtype.str,
                list(values.shape),
                values.tobytes(),
                None,
                None,
            )
        )
    return spark.createDataFrame(rows, BLOCKS_SCHEMA)


def assemble(rows, variable, shape, dtype="float32"):
    """The blocks of ``variable`` laid back into an array of ``shape``, and a mask of the
    cells they cover (NaN, or 0, where no block)."""
    from databricks.labs.gbx.zarr._read import block_to_numpy

    out = np.zeros(shape, dtype=dtype)
    if out.dtype.kind == "f":
        out[...] = np.nan
    seen = np.zeros(shape, dtype=bool)
    for r in rows:
        if r["variable"] != variable:
            continue
        box = tuple(slice(a, b) for a, b in zip(r["start"], r["stop"]))
        block = block_to_numpy(r)
        assert (
            block.shape
            == tuple(r["shape"])
            == tuple(b - a for a, b in zip(r["start"], r["stop"]))
        )
        assert not seen[box].any(), "blocks overlap"
        out[box] = block
        seen[box] = True
    return out, seen


def mask(shape, *index_lists):
    """A boolean array of ``shape``, true on the outer product of ``index_lists``."""
    out = np.zeros(shape, dtype=bool)
    out[np.ix_(*index_lists)] = True
    return out


def direct(store, name):
    """Array ``name`` of the store at ``store``, read by zarr itself."""
    import zarr

    return zarr.open_array(str(store / name), mode="r")[...]


# --- a registered or managed store, without a Delta table ------------------------------

_ROW_COLUMNS = (
    "kind array key shard_key file offset length checksum origin identity write_id tag meta"
).split()


def _fake_read_rows(all_rows):
    """A ``_manifest.read_rows`` over rows held in memory: the same filters, no Delta."""

    def read_rows(spark, snap, *, kinds=None, arrays=None, shard_keys=None, keys=None):
        def as_set(value):
            return (
                None
                if value is None
                else {value} if isinstance(value, str) else set(value)
            )

        kinds, arrays = as_set(kinds), as_set(arrays)
        shard_keys, keys = as_set(shard_keys), as_set(keys)
        out = []
        for r in all_rows:
            if kinds is not None and r["kind"] not in kinds:
                continue
            if arrays is not None and r["array"] not in arrays:
                continue
            if shard_keys is not None and r.get("shard_key") not in shard_keys:
                continue
            if keys is not None and r["key"] not in keys:
                continue
            out.append(r)
        return pa.Table.from_pylist([{c: r.get(c) for c in _ROW_COLUMNS} for r in out])

    return read_rows


def _plain_rows(store, origin):
    from databricks.labs.gbx.zarr._testing import plain_store_rows

    return plain_store_rows(store, origin=origin)


def _register_rows(store, origin):
    """``(metas, rows, array names)`` as ``gbx_zarr_register`` builds them, tolerating
    arrays GeoBrix cannot decode (their documents are kept and their chunks get rows).
    """
    from pathlib import Path

    from databricks.labs.gbx.zarr import _register

    metas, arrays, unsupported = _register.read_base_metadata(str(store), tolerant=True)
    layouts = {a: _register._layout_of(m) for a, m in arrays.items()}
    layouts.update({a: _register._layout_of_unsupported(a, metas) for a in unsupported})
    files = sorted(f for f in Path(store).rglob("*") if f.is_file())
    objects = pa.table(
        {
            "relpath": [f.relative_to(store).as_posix() for f in files],
            "length": [f.stat().st_size for f in files],
            "mtime_ms": [f.stat().st_mtime_ns // 1_000_000 for f in files],
        }
    )
    rows, _ = _register._chunk_rows(objects, layouts, "a" * 32)
    rows = [{**r, "origin": origin} for r in rows.to_pylist()]
    return metas, rows, set(arrays) | set(unsupported)


def registered_source(
    monkeypatch, store, *, overlay=None, rows=None, origin="external"
):
    """A table-kind ``_Source`` over the local store ``store``, as a read would open it.

    The manifest rows are those of the store's own files (``plain_store_rows``), or
    ``rows`` when given (for example with one inner chunk rewritten into ``overlay``).
    ``origin="external"`` is a registered store (its files are the base, ``overlay`` is
    where GeoBrix wrote); ``origin="gbx"`` is a managed store, whose data root is ``store``.
    ``_manifest.read_rows`` is replaced, through ``monkeypatch``, by a filter over those
    rows, so ``_read`` plans exactly as it does against a table.
    """
    from databricks.labs.gbx.zarr import _manifest, _read
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    try:
        metas, base_rows, arrays = _plain_rows(store, origin)
        arrays = set(arrays)
    except (
        ZarrUnsupported
    ):  # an array GeoBrix cannot decode: register's own row builder
        metas, base_rows, arrays = _register_rows(store, origin)
    rows = list(base_rows if rows is None else rows)
    docs = []
    for key, raw in sorted(metas.items()):
        prefix, _, name = key.rpartition("/")
        docs.append(
            dict(
                kind="array" if prefix in arrays else "group",
                array=prefix or None,
                key=name,
                meta=raw.decode(),
            )
        )
    monkeypatch.setattr(_manifest, "read_rows", _fake_read_rows(rows + docs))
    held = {
        "/".join(p for p in (d["array"], d["key"]) if p): d["meta"].encode()
        for d in docs
    }
    parsed, unsupported = _read.parse_documents(held)
    managed = origin == "gbx"
    return _read._Source(
        "table",
        str(store) if managed else str(overlay),
        None if managed else str(store),
        _read.store_documents(held),
        parsed,
        unsupported,
        spark=None,
        table="t",
        snap=None,
    )


def sample_table(
    source,
    points,
    *,
    crs=None,
    engine="auto",
    variables=None,
    sel=None,
    flag=None,
    access=None,
    batch_cells=None,
    box_bytes=None,
    valid_time=False,
):
    """``(cfg, pa.Table)`` of ``gbx_zarr_sample`` at the geometries ``points``, without Spark.

    ``source`` is a path or a ``registered_source``. The driver's planning and mapping and a
    task's reading run in this process, as the sampler runs them; the table has a ``point``
    column (the position in ``points``) before the sample's columns, in (point, step) order.
    """
    from databricks.labs.gbx.zarr import _read, _sample

    src = (
        _read._open_source(None, str(source), "path", None, None)
        if isinstance(source, (str, bytes)) or hasattr(source, "__fspath__")
        else source
    )
    names = _read._choose_variables(variables, src)
    sel, isel, valid = _read._cube_selection(
        src, names, sel, None, "table", True, flag, valid_time=valid_time
    )
    cfg = _sample._plan_sample(src, names, sel, crs, flag, isel=isel, valid=valid)
    cfg.read = dataclasses.replace(cfg.read, access=access)
    if batch_cells is not None:  # small batches: one unit read over many of them
        cfg = dataclasses.replace(cfg, batch_cells=batch_cells)
    if box_bytes is not None:  # a cap the dense box cannot fit
        cfg = dataclasses.replace(cfg, box_bytes=box_bytes)
    uid, row, col = cfg.grid.map(points, crs)
    units = _sample._units(src, cfg, np.unique(uid[uid >= 0]))
    parts = []
    for point, extra in _sample._sample_points(cfg, units, uid, row, col, engine):
        parts.append(
            pa.Table.from_batches([extra]).add_column(0, "point", pa.array(point))
        )
    table = (
        pa.concat_tables(parts)
        if parts
        else pa.schema([("point", pa.int64()), *cfg.extra_schema]).empty_table()
    )
    order = np.argsort(table.column("point").to_numpy(), kind="stable")
    return cfg, table.take(pa.array(order))


def json_attrs(row):
    """The attributes of a block row as a dict."""
    return json.loads(row["attrs"] or "{}")


# --- small stores several tests read -----------------------------------------------------


def make_mixed(path):
    """A v3 store whose two variables have different chunks, and ``b`` shards.

    ``a`` has chunks (2, 3) and no shards; ``b`` has chunks (4, 2) inside shards (8, 4), so
    one chunk of ``a`` lies in two chunks, often of two shards, of ``b``. No value is 0 (the
    fill), so a chunk read from the wrong place, or not at all, is seen. ``a`` is
    ``1..96`` and ``b`` its negative, both ``(8, 12)`` over dimensions ``y`` and ``x``.
    """
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    data = np.arange(1, 97, dtype="f8").reshape(8, 12)
    a = g.create_array(
        "a", shape=(8, 12), chunks=(2, 3), dtype="f8", dimension_names=("y", "x")
    )
    b = g.create_array(
        "b",
        shape=(8, 12),
        chunks=(4, 2),
        shards=(8, 4),
        dtype="f8",
        dimension_names=("y", "x"),
    )
    a[:] = data
    b[:] = -data
    return path


def packed_store(path, zarr_format=3):
    """int16 with scale_factor/add_offset and a _FillValue, and a v2-style zero fill_value."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=zarr_format)
    attrs = {"scale_factor": 0.5, "add_offset": 10.0, "_FillValue": -1}
    if zarr_format == 2:
        attrs["_ARRAY_DIMENSIONS"] = ["x"]
    a = g.create_array(
        "p",
        shape=(6,),
        chunks=(3,),
        dtype="i2",
        fill_value=0,
        attributes=attrs,
        **({"dimension_names": ("x",)} if zarr_format == 3 else {}),
    )
    a[:] = np.array([0, 2, -1, 4, 6, 0], dtype="i2")
    return path


def store_with_a_string_coordinate(path, **create):
    """A float variable ``v`` over ``station``, whose coordinate is strings (undecodable).

    ``create`` goes to the coordinate's ``create_array`` (``compressors=None`` for a fixed byte size).
    """
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    v = g.create_array(
        "v", shape=(3,), chunks=(2,), dtype="f4", dimension_names=("station",)
    )
    v[:] = np.array([1, 2, 3], dtype="f4")
    s = g.create_array(
        "station",
        shape=(3,),
        chunks=(2,),
        dtype=str,
        dimension_names=("station",),
        **create,
    )
    s[:] = np.array(["a", "bb", "ccc"], dtype=object)
    return path


def labelled_store(path):
    """v over (scenario, latitude, longitude); scenario is an int index with gbx:labels."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    s = g.create_array("scenario", shape=(3,), chunks=(3,), dtype="i4", dimension_names=("scenario",),
                       attributes={"gbx:labels": ["ssp126", "ssp245", "ssp585"]})  # fmt: skip
    s[:] = [0, 1, 2]
    for name, vals, units in (
        ("latitude", [1.0, 0.0], "degrees_north"),
        ("longitude", [0.0, 1.0], "degrees_east"),
    ):
        a = g.create_array(
            name,
            shape=(2,),
            chunks=(2,),
            dtype="f8",
            dimension_names=(name,),
            attributes={"units": units},
        )
        a[:] = vals
    v = g.create_array(
        "v",
        shape=(3, 2, 2),
        chunks=(3, 2, 2),
        dtype="f4",
        dimension_names=("scenario", "latitude", "longitude"),
    )
    v[:] = np.arange(12, dtype="f4").reshape(3, 2, 2)
    return path


def nested_store(path, root_copy=False):
    """The public HRRR Zarr layout: the data array two groups below its projection coordinates."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    top = g.require_group("2m_above_ground").require_group("TMP")
    y = top.create_array(
        "projection_y_coordinate",
        shape=(3,),
        chunks=(3,),
        dtype="f8",
        dimension_names=("projection_y_coordinate",),
    )
    y[:] = [6000.0, 3000.0, 0.0]
    x = top.create_array(
        "projection_x_coordinate",
        shape=(4,),
        chunks=(4,),
        dtype="f8",
        dimension_names=("projection_x_coordinate",),
    )
    x[:] = [0.0, 3000.0, 6000.0, 9000.0]
    if (
        root_copy
    ):  # a same-named coordinate further up, with other values: the nearest one must win
        r = g.create_array(
            "projection_x_coordinate",
            shape=(4,),
            chunks=(4,),
            dtype="f8",
            dimension_names=("projection_x_coordinate",),
        )
        r[:] = [-1.0, -2.0, -3.0, -4.0]
    data = top.require_group("2m_above_ground").create_array(
        "TMP", shape=(3, 4), chunks=(3, 4), dtype="f2", dimension_names=("projection_y_coordinate", "projection_x_coordinate"))  # fmt: skip
    data[:] = np.arange(12, dtype="f2").reshape(3, 4)
    return path


def v2_text_store(path, filters=None, chunk=None):
    """A Zarr v2 store: ``v`` over ``station``, whose coordinate is a ``|O`` text array.

    By default zarr-python writes it with the ``vlen-utf8`` object codec. ``filters`` replaces
    the codec list in its ``.zarray`` and ``chunk`` (bytes) the chunk file, for a store that
    names another object codec (``pickle``) around bytes of the test's own making."""
    import json
    from pathlib import Path

    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=2)
    attrs = {"_ARRAY_DIMENSIONS": ["station"]}
    s = g.create_array("station", shape=(3,), chunks=(3,), dtype=str, attributes=attrs)
    s[:] = np.array(["a", "bb", "ccc"], dtype=object)
    v = g.create_array("v", shape=(3,), chunks=(3,), dtype="f4", attributes=attrs)
    v[:] = np.array([1, 2, 3], dtype="f4")
    if filters is not None:
        doc = Path(path) / "station" / ".zarray"
        zarray = json.loads(doc.read_text())
        zarray["filters"], zarray["compressor"] = filters, None
        doc.write_text(json.dumps(zarray))
    if chunk is not None:
        (Path(path) / "station" / "0").write_bytes(chunk)
    return path


class Tripwire:
    """Pickles to a call that creates ``marker``: unpickling it is visible, and nothing else runs."""

    def __init__(self, marker):
        self.marker = str(marker)

    def __reduce__(self):
        return (open, (self.marker, "w"))


def multiscale_store(path, with_multiscales=True, coarse_first=False):
    """A two-level GeoZarr pyramid: 0/ (16 x 32 cells of 1 degree) and 1/ (8 x 16 of 2 degrees), 3 hours each.

    ``coarse_first`` lists the layout coarse level first (a GeoZarr pyramid another tool wrote may).
    """
    import zarr

    from databricks.labs.gbx.zarr import _geozarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    t = np.array(
        ["2024-01-01T00", "2024-01-01T01", "2024-01-01T02"], dtype="datetime64[h]"
    ).astype("int64")
    layout = []
    for name, step, ny, nx in (("0", 1.0, 16, 32), ("1", 2.0, 8, 16)):
        lvl = g.require_group(name)
        tt = lvl.create_array(
            "time",
            shape=(3,),
            chunks=(3,),
            dtype="i8",
            dimension_names=("time",),
            attributes={"units": "hours since 1970-01-01", "calendar": "standard"},
        )
        tt[:] = t
        lat = lvl.create_array(
            "latitude",
            shape=(ny,),
            chunks=(ny,),
            dtype="f8",
            dimension_names=("latitude",),
            attributes={"units": "degrees_north"},
        )
        lat[:] = 16.0 - step * (np.arange(ny) + 0.5)
        lon = lvl.create_array(
            "longitude",
            shape=(nx,),
            chunks=(nx,),
            dtype="f8",
            dimension_names=("longitude",),
            attributes={"units": "degrees_east"},
        )
        lon[:] = step * (np.arange(nx) + 0.5)
        v = lvl.create_array(
            "t2m",
            shape=(3, ny, nx),
            chunks=(1, ny, nx),
            dtype="f4",
            dimension_names=("time", "latitude", "longitude"),
        )
        v[:] = np.full((3, ny, nx), float(name), dtype="f4")
        item = {
            "asset": name,
            "spatial:transform": [step, 0.0, 0.0, 0.0, -step, 16.0],
            "spatial:shape": [ny, nx],
        }
        if name == "1":
            item.update(
                {
                    "derived_from": "0",
                    "transform": {"scale": [2.0, 2.0]},
                    "resampling_method": "average",
                }
            )
        layout.append(item)
    if with_multiscales:
        g.attrs.update(
            {
                "zarr_conventions": [_geozarr.convention("multiscales")],
                "multiscales": {"layout": layout[::-1] if coarse_first else layout},
            }
        )
    zarr.consolidate_metadata(str(path), zarr_format=3)
    return path


# Dutch RD with a null datum shift: PROJ's 70% match names it EPSG:28992, another CRS about 177 m away (the CRS
# identity sweep's fixture, test/ds/test_crs_identity.py)
RD_NEAR = (
    "+proj=sterea +lat_0=52.15616055555555 +lon_0=5.38763888888889 +k=0.9999079 +x_0=155000 +y_0=463000 "
    "+ellps=bessel +towgs84=0,0,0,0,0,0,0 +units=m +no_defs"
)


def projected_store(path, mapping=None, nan_cols=None):
    """t over (y, x) in metres, EPSG:5070-like numbers, with a grid_mapping only when ``mapping`` is given.
    The value of cell (r, c) is ``4 r + c``; the columns in ``nan_cols`` hold NaN."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    y = g.create_array(
        "y",
        shape=(4,),
        chunks=(4,),
        dtype="f8",
        dimension_names=("y",),
        attributes={"standard_name": "projection_y_coordinate", "units": "m"},
    )
    y[:] = 2_000_000.0 - 1000.0 * (np.arange(4) + 0.5)
    x = g.create_array(
        "x",
        shape=(4,),
        chunks=(4,),
        dtype="f8",
        dimension_names=("x",),
        attributes={"standard_name": "projection_x_coordinate", "units": "m"},
    )
    x[:] = 100_000.0 + 1000.0 * (np.arange(4) + 0.5)
    attrs = {}
    if mapping is not None:
        m = g.create_array(
            "spatial_ref", shape=(), dtype="i4", attributes={"crs_wkt": mapping}
        )
        m[...] = 0
        attrs["grid_mapping"] = "spatial_ref"
    v = g.create_array(
        "t",
        shape=(4, 4),
        chunks=(4, 4),
        dtype="f4",
        dimension_names=("y", "x"),
        attributes=attrs,
    )
    data = np.arange(16, dtype="f4").reshape(4, 4)
    if nan_cols:
        data[:, list(nan_cols)] = np.nan
    v[:] = data
    return path


def lat_band_store(path):
    """``v`` over ``(latitude 59.5 .. 0.5, longitude 0.5)``: one column of 1 degree cells, ``v`` the latitude centre."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    lat = 59.5 - np.arange(60.0)
    for name, vals, units in (
        ("latitude", lat, "degrees_north"),
        ("longitude", np.array([0.5]), "degrees_east"),
    ):
        a = g.create_array(name, shape=vals.shape, chunks=vals.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    v = g.create_array("v", shape=(60, 1), chunks=(30, 1), dtype="f8", fill_value=float("nan"),
                       dimension_names=("latitude", "longitude"))  # fmt: skip
    v[:] = lat[:, None]
    return path


def forecast_store(path):
    """t2m over (init_time, lead_time, latitude, longitude): runs 2024-09-24T00Z and 25T00Z, leads 0-24 h every 6 h."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    i = g.create_array("init_time", shape=(2,), chunks=(2,), dtype="i8", dimension_names=("init_time",),
                       attributes={"units": "hours since 2024-09-24T00:00:00", "standard_name": "forecast_reference_time"})  # fmt: skip
    i[:] = [0, 24]
    ld = g.create_array("lead_time", shape=(5,), chunks=(5,), dtype="i8", dimension_names=("lead_time",),
                        attributes={"units": "hours", "standard_name": "forecast_period"})  # fmt: skip
    ld[:] = [0, 6, 12, 18, 24]
    for name, vals, units in (
        ("latitude", [1.0, 0.0], "degrees_north"),
        ("longitude", [0.0, 1.0], "degrees_east"),
    ):
        a = g.create_array(
            name,
            shape=(2,),
            chunks=(2,),
            dtype="f8",
            dimension_names=(name,),
            attributes={"units": units},
        )
        a[:] = vals
    v = g.create_array("t2m", shape=(2, 5, 2, 2), chunks=(1, 5, 2, 2), dtype="f4",
                       dimension_names=("init_time", "lead_time", "latitude", "longitude"))  # fmt: skip
    v[:] = np.arange(10, dtype="f4").reshape(2, 5)[:, :, None, None] * np.ones(
        (1, 1, 2, 2), "f4"
    )
    return path


# --- a regional ERA5-like box (the pyramid tests' source) ---------------------------------

ERA5_BOX_SHAPE = (80, 100)
ERA5_BOX_TRANSFORM = (0.25, 0.0, -100.0, 0.0, -0.25, 35.0)
ERA5_BOX_AFFINE = rasterio.Affine(*ERA5_BOX_TRANSFORM)


def era5_box_store(path, hours=6, lon0=-100.0, nx=100, nan_box=True, chunks=None):
    """A plain v3 store over a 0.25 degree box of the Gulf of Mexico: ``mean_sea_level_pressure`` (float32)
    over ``(time, latitude, longitude)``, ``hours`` hourly steps from 2021-08-26T00 and ``nx`` columns from
    ``lon0``. Latitudes run north to south, centres ``34.875 .. 15.125``; longitude centres are
    ``lon0 + 0.125 + 0.25 * i``. The value is ``100000 + 50 sin(lat) cos(lon) + 10 t`` (degrees), and rows 0-9
    and columns 0-9 are NaN (``nan_box=False`` leaves every cell valid). That corner is 2.5 degrees, far less
    than one web tile at zoom 3 (45 degrees), so it never blanks a whole tile; a test that needs an all-fill
    tile blanks more columns itself. ``chunks`` is the chunk shape of the variable (default ``(1, 40, 50)``).
    """
    import zarr

    ny = ERA5_BOX_SHAPE[0]
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    t = g.create_array(
        "time",
        shape=(hours,),
        chunks=(hours,),
        dtype="i8",
        dimension_names=("time",),
        attributes={"units": "hours since 2021-08-26T00:00:00", "calendar": "standard"},
    )
    t[:] = np.arange(hours)
    lat = 34.875 - 0.25 * np.arange(ny)
    lon = lon0 + 0.125 + 0.25 * np.arange(nx)
    for name, vals, units in (
        ("latitude", lat, "degrees_north"),
        ("longitude", lon, "degrees_east"),
    ):
        a = g.create_array(
            name,
            shape=vals.shape,
            chunks=vals.shape,
            dtype="f8",
            dimension_names=(name,),
            attributes={"units": units},
        )
        a[:] = vals
    base = 100000.0 + 50.0 * np.outer(np.sin(np.radians(lat)), np.cos(np.radians(lon)))
    data = base[None] + 10.0 * np.arange(hours)[:, None, None]
    if nan_box:
        data[:, :10, :] = np.nan
        data[:, :, :10] = np.nan
    v = g.create_array(
        "mean_sea_level_pressure",
        shape=(hours, ny, nx),
        chunks=chunks or (1, 40, min(nx, 50)),
        dtype="f4",
        fill_value=float("nan"),
        dimension_names=("time", "latitude", "longitude"),
    )
    v[:] = data.astype("f4")
    return path


# --- a global 0..360 grid (the longitude wrap tests) -------------------------------------


def global_0_360_store(
    path,
    *,
    steps=1,
    deg=1.0,
    variables=("t",),
    noisy=False,
    lon0=None,
    poles=False,
    classes=(),
    flat=(),
):
    """A v3 store with ``variables`` (float32, NaN fill) over ``(time, latitude, longitude)`` of the whole globe at
    ``deg`` degrees: latitude centres run north to south, longitude centres ``lon0 + deg * i`` (default ``deg / 2``,
    edges at 0 and 360; ``lon0=0`` is the ARCO-ERA5 layout, with a centre at exactly 180) so stored longitudes pass
    180. ``poles`` puts latitude centres on the poles (``90 - deg * j``, one more row). The value is
    ``cos(lat) * (1 + 0.1 sin(lon)) + k`` for step ``k``, continuous across 180 and across the stored seam, and
    ``noisy`` adds noise and gives each step its own NaN mask (about 10 % of the cells a step), so a cut of the work
    shows in the bytes. ``classes`` names uint8 variables with no fill value (classes 1 to 4 in 5 degree blocks;
    class 0 is not in the data). A variable named in ``flat`` holds ``cos(lat) + k``, the same in every column.
    """
    import zarr

    ny, nx = round(180 / deg) + (1 if poles else 0), round(360 / deg)
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    t = g.create_array("time", shape=(steps,), chunks=(steps,), dtype="i8", dimension_names=("time",),
                       attributes={"units": "hours since 2021-08-26T00:00:00", "calendar": "standard"})  # fmt: skip
    t[:] = np.arange(steps)
    lat = (90.0 if poles else 90.0 - deg / 2) - deg * np.arange(ny)
    lon = (deg / 2 if lon0 is None else lon0) + deg * np.arange(nx)
    for name, vals, units in (
        ("latitude", lat, "degrees_north"),
        ("longitude", lon, "degrees_east"),
    ):
        a = g.create_array(name, shape=vals.shape, chunks=vals.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    field = (
        np.cos(np.radians(lat))[:, None] * (1 + 0.1 * np.sin(np.radians(lon)))[None, :]
    )
    chunks = (1, min(ny, 181), min(nx, 360))
    rng = np.random.default_rng(5)
    for name in variables:
        base = (
            np.broadcast_to(np.cos(np.radians(lat))[:, None], field.shape)
            if name in flat
            else field
        )
        data = base[None] + np.arange(steps)[:, None, None]
        if noisy:
            data = data + 0.5 * rng.random(data.shape)
            for k in range(steps):
                data[k][rng.random(data.shape[1:]) < 0.1 * (k + 1)] = np.nan
        v = g.create_array(name, shape=(steps, ny, nx), chunks=chunks, dtype="f4",
                           fill_value=float("nan"), dimension_names=("time", "latitude", "longitude"))  # fmt: skip
        v[:] = data.astype("f4")
    for name in classes:
        cls = (
            1 + ((lon[None, :] // 5).astype(int) + (lat[:, None] // 5).astype(int)) % 4
        )
        v = g.create_array(name, shape=(steps, ny, nx), chunks=chunks, dtype="u1",
                           dimension_names=("time", "latitude", "longitude"))  # fmt: skip
        v[:] = np.broadcast_to(cls.astype("u1"), (steps, ny, nx))
    return path


def text_labelled_store(path, zarr_format=3):
    """``v`` (float32, over 1 degree cells at latitudes 41, 40 and longitudes 10, 11, away from 0 so no v2 fill value masks one) over ``(scenario, latitude, longitude)`` whose ``scenario`` coordinate is a real string array
    ("ssp126", "ssp245", "ssp585"), as a v3 ``string`` or a v2 ``|O`` array, with a ``long_name`` attribute.
    """
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=zarr_format)

    def attrs(*dims, **more):
        # a v2 store names its dimensions in an attribute, a v3 one in the array document
        return {"_ARRAY_DIMENSIONS": list(dims), **more} if zarr_format == 2 else more

    def make(name, dims, **kw):
        extra = {} if zarr_format == 2 else {"dimension_names": dims}
        return g.create_array(name, **extra, **kw)

    s = make("scenario", ("scenario",), shape=(3,), chunks=(3,), dtype=str,
             attributes=attrs("scenario", long_name="emissions scenario"))  # fmt: skip
    s[:] = np.array(["ssp126", "ssp245", "ssp585"], dtype=object)
    for name, vals, units in (
        ("latitude", [41.0, 40.0], "degrees_north"),
        ("longitude", [10.0, 11.0], "degrees_east"),
    ):
        a = make(name, (name,), shape=(2,), chunks=(2,), dtype="f8", attributes=attrs(name, units=units))  # fmt: skip
        a[:] = vals
    v = make("v", ("scenario", "latitude", "longitude"), shape=(3, 2, 2), chunks=(3, 2, 2), dtype="f4",
             attributes=attrs("scenario", "latitude", "longitude"))  # fmt: skip
    v[:] = np.arange(1, 13, dtype="f4").reshape(
        3, 2, 2
    )  # no 0: a v2 store would mask it
    return path


def rolled_minus180(path, name="t", pad=0, box=None):
    """``(array, transform)`` of step 0 of ``name`` in the store at ``path`` rolled to longitudes -180..180 with numpy
    (a centre at 180 stays at 180): the reference a wrapped pyramid is compared with. With ``box=(lo, hi)`` the columns
    outside ``lo < longitude < hi`` are NaN. ``pad`` adds that many columns
    from across the seam on each side (the grid is periodic), so a warp of it sees what a kernel at the edge sees.
    """
    import zarr

    g = zarr.open_group(str(path), mode="r")
    data = np.asarray(g[name][0])
    lon, lat = np.asarray(g["longitude"][:]), np.asarray(g["latitude"][:])
    if (
        box is not None
    ):  # only the longitudes lo < lon < hi are data; the rest of the circle is NaN
        data = data.astype("f4")
        data[:, ~((lon > box[0]) & (lon < box[1]))] = np.nan
    first = int(np.argmax(lon > 180.0))
    step = float(lon[1] - lon[0])
    ystep = float(lat[0] - lat[1])
    rolled = np.roll(data, -first, axis=1)
    if pad:
        rolled = np.concatenate([rolled[:, -pad:], rolled, rolled[:, :pad]], axis=1)
    left = float(lon[first]) - 360.0 - step / 2 - pad * step
    transform = (step, 0.0, left, 0.0, -ystep, float(lat[0]) + ystep / 2)
    return rolled, transform


def reference_web_warp(grid, z, layout=None, method="average"):
    """``rasterio.warp.reproject`` (``method``) of ``grid = (array, transform)``, EPSG:4326 cells, onto the WebMercatorQuad
    level of zoom ``z`` that ``_tms.tile_levels`` lays out for ``layout`` (default ``grid``; a padded ``grid`` takes the
    unpadded one's layout)."""
    from rasterio.warp import Resampling, reproject

    from databricks.labs.gbx.core.crs import resolve_crs
    from databricks.labs.gbx.zarr import _tms

    array, transform = grid
    larray, ltransform = layout or grid
    lv = _tms.tile_levels(
        "WebMercatorQuad", "EPSG:4326", ltransform, larray.shape, max_zoom=z
    )[0]
    out = np.full(lv.shape, np.nan, "f4")
    reproject(
        array.astype("f4"),
        out,
        src_transform=rasterio.Affine(*transform),
        src_crs=resolve_crs("EPSG:4326"),
        dst_transform=lv.transform_affine,
        dst_crs=resolve_crs(lv.crs),
        resampling=Resampling[method],
        src_nodata=float("nan"),
        dst_nodata=float("nan"),
    )
    return out


def categorical_store(path, fill=255, *, flags=True, fill_attr=True, zarr_fill=None):
    """``land_cover`` (uint8) over ``(latitude 30..20, longitude -95..-85)`` at 0.25 degrees: classes 1 to 4 in
    10 x 10 blocks and ``fill`` in the first five rows. ``flags`` adds CF ``flag_values``, ``fill_attr`` the CF
    ``_FillValue`` attribute, and ``zarr_fill`` is the Zarr ``fill_value`` of the array (default 0).
    """
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    lat = 29.875 - 0.25 * np.arange(40)
    lon = -94.875 + 0.25 * np.arange(40)
    for name, vals, units in (
        ("latitude", lat, "degrees_north"),
        ("longitude", lon, "degrees_east"),
    ):
        a = g.create_array(name, shape=(40,), chunks=(40,), dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    rows, cols = np.indices((40, 40))
    data = (1 + (rows // 10 + cols // 10) % 4).astype("u1")
    data[:5, :] = fill
    attrs = {}
    if flags:
        attrs["flag_values"] = [1, 2, 3, 4]
    if fill_attr:
        attrs["_FillValue"] = fill
    v = g.create_array(
        "land_cover",
        shape=(40, 40),
        chunks=(20, 20),
        dtype="u1",
        fill_value=zarr_fill,
        dimension_names=("latitude", "longitude"),
        attributes=attrs,
    )
    v[:] = data
    return path


def class_zero_store(path):
    """``land_cover`` (uint8, no ``_FillValue``, no ``flag_values``) on the grid of ``categorical_store``: class 3 in
    a 10 x 10 block and class 0, a real class and also the Zarr default fill, everywhere else.
    """
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    lat = 29.875 - 0.25 * np.arange(40)
    lon = -94.875 + 0.25 * np.arange(40)
    for name, vals, units in (
        ("latitude", lat, "degrees_north"),
        ("longitude", lon, "degrees_east"),
    ):
        a = g.create_array(name, shape=(40,), chunks=(40,), dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    data = np.zeros((40, 40), "u1")
    data[10:20, 10:20] = 3
    v = g.create_array(
        "land_cover",
        shape=(40, 40),
        chunks=(20, 20),
        dtype="u1",
        dimension_names=("latitude", "longitude"),
    )
    v[:] = data
    return path


def meta_with(attrs=None, dtype="uint8", name="v", shape=(4, 4), dims=("y", "x")):
    """An ``ArrayMeta`` of a minimal v3 array with attributes ``attrs``: for a test that reads an array's
    metadata and never its cells."""
    from databricks.labs.gbx.zarr import _meta

    doc = {
        "zarr_format": 3,
        "node_type": "array",
        "shape": list(shape),
        "data_type": np.dtype(dtype).name,
        "chunk_grid": {
            "name": "regular",
            "configuration": {"chunk_shape": list(shape)},
        },
        "chunk_key_encoding": {"name": "default"},
        "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
        "fill_value": 0,
        "dimension_names": list(dims),
        "attributes": dict(attrs or {}),
    }
    return _meta.parse_v3(name, doc)


# --- a managed cube to pyramid, and the writes that change it (the pyramid lifecycle tests) ---


def _box_axes(lon0=-100.0, nx=100):
    ny = ERA5_BOX_SHAPE[0]
    return 34.875 - 0.25 * np.arange(ny), lon0 + 0.125 + 0.25 * np.arange(nx)


def _box_step(k, lat, lon, name="mean_sea_level_pressure", clouds=False):
    """Step ``k`` of the Ida box as ``era5_box_store`` writes it, for any variable: a ``v_`` variable also gets noise
    seeded by its name and the step, and ``clouds`` a NaN mask of its own (about 10 % more of the cells every step
    up to 50 %). A step is the same whenever it is made, so a store built in one go and one built in two are equal.
    """
    base = 100000.0 + 50.0 * np.outer(np.sin(np.radians(lat)), np.cos(np.radians(lon)))
    data = base + 10.0 * k
    if name.startswith("v_"):
        seed = [k, *name.encode()]
        data = data + 5 * np.random.default_rng(seed).random(data.shape)
    data[:10, :] = np.nan
    data[:, :10] = np.nan
    if clouds:
        rng = np.random.default_rng([7, k])
        data[rng.random(data.shape) < 0.1 * (k % 5 + 1)] = np.nan
    return data.astype("f4")


def methods_box_store(path, hours, methods, lon0=-100.0, nx=100, clouds=True):
    """The Ida box over ``hours`` steps with one variable ``v_<method>`` for each of ``methods`` (noisy, and with a
    NaN mask of its own each step when ``clouds``): built a step at a time, so ``extend_plain_hours`` of it equals
    this over more hours."""
    import zarr

    lat, lon = _box_axes(lon0, nx)
    era5_box_store(path, hours=1, lon0=lon0, nx=nx)
    g = zarr.open_group(str(path), mode="r+")
    base = g["mean_sea_level_pressure"]
    for m in methods:
        g.create_array(
            f"v_{m}",
            shape=base.shape,
            chunks=base.chunks,
            dtype="f4",
            fill_value=float("nan"),
            dimension_names=("time", "latitude", "longitude"),
        )[0] = _box_step(0, lat, lon, f"v_{m}", clouds)
    extend_plain_hours(path, hours - 1, lon0=lon0, nx=nx, clouds=clouds)
    return path


def extend_plain_hours(path, hours, lon0=-100.0, nx=100, clouds=False):
    """Append ``hours`` hourly steps to the plain store ``path`` by zarr-python (resize, then write): every
    variable of ``(time, latitude, longitude)`` continues as ``_box_step`` has it, and ``time`` goes on hourly.
    """
    import zarr

    g = zarr.open_group(str(path), mode="r+")
    lat, lon = _box_axes(lon0, nx)
    n = g["time"].shape[0]
    g["time"].resize((n + hours,))
    g["time"][n:] = np.arange(n, n + hours)
    for name, a in g.arrays():
        if a.ndim != 3:
            continue
        a.resize((n + hours, *a.shape[1:]))
        for k in range(n, n + hours):
            a[k] = _box_step(k, lat, lon, name, clouds and name.startswith("v_"))
    return path


def _box_dataset(start, hours, lon0=-100.0, nx=100):
    """The Ida box as an ``xarray.Dataset`` of ``hours`` steps from step ``start`` (what ``era5_box_store`` holds)."""
    import xarray as xr

    lat, lon = _box_axes(lon0, nx)
    data = np.stack(
        [_box_step(k, lat, lon) for k in range(start, start + hours)]
    ).astype("f4")
    time = np.datetime64("2021-08-26T00:00:00", "ns") + np.arange(
        start, start + hours
    ).astype("timedelta64[h]")
    return xr.Dataset(
        {"mean_sea_level_pressure": (("time", "latitude", "longitude"), data)},
        coords={"time": time, "latitude": lat, "longitude": lon},
    )


def _box_hours(spark, table) -> int:
    from databricks.labs.gbx.zarr._read import _open_source

    return _open_source(spark, table, "table", None, None).arrays["time"].shape[0]


def managed_cube(spark, drop, tmp_path, hours, label="m"):
    """``(table, root, version)`` of a managed store of the Ida box over ``hours`` steps, written by
    ``gbx_zarr_write(mode="create")`` (one chunk a step, shards of four)."""
    import uuid

    from databricks.labs.gbx.zarr import gbx_zarr_write

    table = f"gbx_zarr_pyr_{label}_{uuid.uuid4().hex[:8]}"
    root = tmp_path / f"root_{label}"
    drop(table)
    version = gbx_zarr_write(
        _box_dataset(0, hours),
        table,
        root=str(root),
        spark=spark,
        chunks={"time": 1, "latitude": 40, "longitude": 50},
        shards={"time": 4, "latitude": 80, "longitude": 100},
    )
    return table, root, version


def append_hours(spark, table, hours):
    """``gbx_zarr_write(mode="append")`` of ``hours`` more steps of the Ida box to the managed ``table``."""
    from databricks.labs.gbx.zarr import gbx_zarr_write

    n = _box_hours(spark, table)
    return gbx_zarr_write(
        _box_dataset(n, hours), table, mode="append", append_dim="time", spark=spark
    )


def update_hour(spark, table, hour):
    """``gbx_zarr_write(mode="update")`` of step ``hour`` (a past one) with other values."""
    from databricks.labs.gbx.zarr import gbx_zarr_write

    ds = _box_dataset(hour, 1)
    ds["mean_sea_level_pressure"] = ds["mean_sea_level_pressure"] + 1.0
    return gbx_zarr_write(ds, table, mode="update", spark=spark)


def unique_table(prefix):
    """A table name no other test uses: ``default.<prefix>_<uuid8>`` (a test drops it)."""
    import uuid

    return f"default.{prefix}_{uuid.uuid4().hex[:8]}"


def registered_v2_table(spark, drop, tmp_path):
    """The manifest table of a registered Zarr v2 store (a vendor store with consolidated metadata, read-only)."""
    from databricks.labs.gbx.zarr import gbx_zarr_register
    from databricks.labs.gbx.zarr._testing import make_era5_like

    store = make_era5_like(tmp_path / "vendor.zarr", zarr_format=2)
    table = unique_table("gbx_zarr_reg_v2")
    drop(table)
    gbx_zarr_register(spark, str(store), table)
    return table


# --- an exact reference for a sum level (test_pyramid_exact_sum, test_pyramid_build) -------

R_3857 = 6378137.0


def merc_y(lat):
    """EPSG:3857 northing of a latitude; NaN at and past the poles."""
    if abs(lat) >= 90.0:
        return math.nan
    return R_3857 * math.log(math.tan(math.pi / 4 + math.radians(lat) / 2))


def _axis_weights(src_edges, dst_edges, exact):
    """``W[d, s]``: the share of source cell ``s`` inside destination cell ``d``, one axis, source cell by source
    cell (a bisect finds the destination cells it meets). ``exact`` does the arithmetic in ``Fraction``. A source cell
    with an edge that is not a number (a Mercator edge at a pole) has none."""
    num = Fraction if exact else float
    dl = [min(a, b) for a, b in zip(dst_edges[:-1], dst_edges[1:])]
    dh = [max(a, b) for a, b in zip(dst_edges[:-1], dst_edges[1:])]
    order = sorted(range(len(dl)), key=lambda i: dl[i])
    lo_sorted = [dl[i] for i in order]
    W = np.zeros((len(dl), len(src_edges) - 1))
    for s in range(len(src_edges) - 1):
        a, b = src_edges[s], src_edges[s + 1]
        if not (math.isfinite(a) and math.isfinite(b)):
            continue
        lo, hi = min(a, b), max(a, b)
        k = max(0, bisect.bisect_right(lo_sorted, lo) - 1)
        while k < len(order) and lo_sorted[k] < hi:
            d = order[k]
            got = min(num(hi), num(dh[d])) - max(num(lo), num(dl[d]))
            if got > 0:
                W[d, s] = float(got / (num(hi) - num(lo)))
            k += 1
    return W


def exact_sum_reference(vals, lat, lon, lv, periodic=False):
    """The exact ``sum`` of ``vals`` (rows north to south at centres ``lat``, columns at centres ``lon``, NaN holes
    dropped) over level ``lv``, and its cover (the valid source cells under each level cell).
    """
    dy, dx = abs(lat[1] - lat[0]), abs(lon[1] - lon[0])
    ys = [float(lat[0]) + dy / 2 - dy * i for i in range(len(lat) + 1)]
    xs = [float(lon[0]) - dx / 2 + dx * i for i in range(len(lon) + 1)]
    a, _, c, _, e, f = lv.transform
    ny, nx = lv.shape
    ly = [f + e * i for i in range(ny + 1)]
    lx = [c + a * i for i in range(nx + 1)]
    merc = lv.crs == "EPSG:3857"
    if merc:
        ys = [merc_y(v) for v in ys]
    shifts = (-360.0, 0.0, 360.0) if periodic else (0.0,)
    Wx = 0
    for s in shifts:
        sx = [v + s for v in xs]
        if merc:
            sx = [R_3857 * math.radians(v) for v in sx]
        Wx = Wx + _axis_weights(sx, lx, exact=not merc)
    Wy = _axis_weights(ys, ly, exact=not merc)
    valid = ~np.isnan(vals)
    total = Wy @ np.where(valid, vals, 0.0).astype("f8") @ Wx.T
    return total, Wy @ valid.astype("f8") @ Wx.T


def log_unit_reads(monkeypatch, module, log):
    """Log each unit the read tasks of ``module`` open, one JSON line a unit, to the file ``log``.

    The tasks run in Spark's Python workers, where a patch made in the test process does not reach. So this wraps the
    closure that ``module.bounded_closure`` returns: the wrapper is a local function (pickled by value), and it patches
    ``_UnitReader`` in the worker for the length of the task. Returns a function that gives the logged units.
    """
    real_bounded = module.bounded_closure
    path = str(log)

    def bounded(spark, access, make):
        closure, rest = real_bounded(spark, access, make)

        def run(batches, closure=closure, path=path):
            from databricks.labs.gbx.zarr import _read

            real = _read._UnitReader.__init__

            def counting(self, cfg, unit, *a, **k):
                with open(path, "a") as f:
                    f.write(unit.to_json() + "\n")
                return real(self, cfg, unit, *a, **k)

            _read._UnitReader.__init__ = counting
            try:
                yield from closure(batches)
            finally:
                _read._UnitReader.__init__ = real

        return run, rest

    monkeypatch.setattr(module, "bounded_closure", bounded)

    def units():
        try:
            with open(path) as f:
                return [line.strip() for line in f if line.strip()]
        except FileNotFoundError:
            return []

    return units
