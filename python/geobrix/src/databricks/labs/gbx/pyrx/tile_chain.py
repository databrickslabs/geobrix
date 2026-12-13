"""Run a chain of light raster functions on each row in one Python call per Arrow batch (``rasterx.helpers.tile_chain``).

A Column-API chain such as ``rst_resample_to_res(rst_ndvi(rst_initnodata(tile), 1, 4), ...)`` is one Python UDF per
call: Spark evaluates each in its own step, and every step sends its tile from the JVM to Python and back. With a few
MB a tile and ten steps a row, the crossings cost more than the GDAL work. ``tile_chain`` hands the rows to Python once
(``mapInArrow``) and runs the user's function on each: the function calls the functions by name through
:class:`Calls` (``gbx.rst_ndvi(tile, 1, 4)``), and those run the Python level's row functions in the process, with
the SQL arguments and defaults. The intermediate tiles stay Python values; only
the columns the function returns, and the columns it keeps, go back.

Connect-safe: no ``.rdd``, ``_jvm``, ``_jsc`` or ``spark.conf.set``. The driver's remote-path switch and read cap are
carried to the workers as a registration carries them.
"""

# Before the pyspark imports: one clear error when PySpark is missing.
from databricks.labs.gbx import _pyspark  # noqa: F401

# isort: split

import threading
from types import SimpleNamespace
from typing import Callable, Mapping, Optional, Sequence, Union

from pyspark.sql import DataFrame
from pyspark.sql.types import DataType, StructField, StructType

TILE = "tile"


class Calls:
    """The raster functions at the Python level, called by name in the process: ``gbx.rst_ndvi(tile, 1, 4)`` runs the
    Python level's row function of ``gbx_rst_ndvi`` (the GDAL engine's row-wise form, or the Python or Rust kernel
    ``register`` would pick), with its SQL defaults for the arguments left out.

    Arguments are Python values: a tile is the dict (or ``Row``) a row function takes and returns, an ``ARRAY`` of tiles
    a list of them. A table function or an aggregate has no row function and is refused, naming the function.
    ``materialize(tile)`` returns the tile with its raster bytes read once, so the steps that read a virtual tile more
    than once read its window once. Every call runs the Python level (see :func:`tile_chain`).
    """

    def __init__(self, grid_dirs=(), read_cap: Optional[int] = None):
        self._grid_dirs = tuple(grid_dirs)
        self._read_cap = read_cap
        self._built = {}
        self._lock = threading.Lock()

    def __getstate__(self):
        return {"grid_dirs": self._grid_dirs, "read_cap": self._read_cap}

    def __setstate__(self, state):
        self.__init__(state["grid_dirs"], state["read_cap"])

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(name)
        call = self.function(f"gbx_{name}" if not name.startswith("gbx_") else name)
        return call

    def function(self, sql_name: str) -> Callable:
        """The row function of ``sql_name``, built once in this process."""
        with self._lock:
            if sql_name not in self._built:
                self._built[sql_name] = _row_function(
                    sql_name, self._grid_dirs, self._read_cap
                )
            return self._built[sql_name]

    def materialize(self, tile):
        """``tile`` with its raster bytes: a virtual tile's window read once, as an engine call reads it (the
        virtual-tile driver allowlist, the remote-path gate, the read cap, its pending instructions applied). A tile
        that cannot be read gives its error tile, as an engine call does; a file that is not there fails the task,
        as there. A tile with bytes, NULL, or an error tile comes back as it is."""
        from databricks.labs.gbx.engine import _tile as tile_checks
        from databricks.labs.gbx.engine import l3, run
        from databricks.labs.gbx.pyrx import _serde
        from databricks.labs.gbx.pyrx.core import open_tile as ot
        from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile

        if tile is None or tile_checks.is_empty(tile):
            return tile
        vt = ot._to_virtual_tile(tile)
        if not vt.is_virtual():
            return tile
        try:
            raster = l3._virtual_raster(_MATERIALIZE, tile, self._read_cap)
        except run.DataError as exc:
            return _serde.build_error_tile(str(exc), int(vt.cellid))
        meta = ot._without_pending(vt.metadata)
        meta["tile_byte_size"] = str(len(raster))
        return VirtualTile(
            cellid=vt.cellid,
            raster=raster,
            path=vt.path,
            window=vt.window,
            metadata=meta,
        ).to_row()


# What the engine's virtual read names in its messages for Calls.materialize (it reads no path-only row).
_MATERIALIZE = SimpleNamespace(
    sql_name="tile_chain materialize", gdal=SimpleNamespace(in_read=None)
)


def _sql_defaults(fn):
    from databricks.labs.gbx.engine.spec import sql_default

    return [p.default for p in fn.params], [
        None if p.default is None else sql_default(p.default) for p in fn.params
    ]


def _with_defaults(sql_name: str, fn, args: tuple) -> tuple:
    """``args`` with the SQL defaults of the parameters left out appended: what a SQL call that leaves them out binds."""
    given, values = _sql_defaults(fn)
    if len(args) > len(given):
        raise TypeError(
            f"{sql_name} takes at most {len(given)} arguments ({len(args)} given)"
        )
    missing = [
        fn.params[i].name for i in range(len(args), len(given)) if given[i] is None
    ]
    if missing:
        raise TypeError(f"{sql_name}: missing argument(s) {', '.join(missing)}")
    return tuple(args) + tuple(values[len(args) :])


def _plain_callable(udf):
    """The row function inside a light UDF object: a ``SessionTileUdf``'s own, or a ``pyspark`` UDF's ``func``."""
    for attr in ("_func", "func"):
        inner = getattr(udf, attr, None)
        if callable(inner):
            return inner
    if callable(udf):
        return udf
    raise TypeError(f"{udf!r} is not a row function")


def _row_function(sql_name: str, grid_dirs, read_cap) -> Callable:
    """The in-process row function of ``sql_name`` at the light level, with its SQL defaults filled in."""
    from databricks.labs.gbx import manifest
    from databricks.labs.gbx.manager.l3 import l3_variant
    from databricks.labs.gbx.manifest import resolve_ref

    rows = manifest.load().functions
    if sql_name not in rows:
        raise AttributeError(
            f"{sql_name} is not a GeoBrix function. Fix: name a gbx_* function, as in gbx.rst_ndvi(tile, 1, 4)"
        )
    fn = rows[sql_name]
    spec = (fn.levels or {}).get("L3") or {}
    if fn.kind != "scalar" or not spec:
        raise TypeError(
            f"{sql_name} is a {fn.kind} function: it has no row function to chain. "
            "Fix: call it on the DataFrame tile_chain returns"
        )
    if spec.get("engine") == "gdal":
        from databricks.labs.gbx.engine import l3 as engine_l3

        body = _plain_callable(
            engine_l3.c0(sql_name, tuple(grid_dirs), read_cap=read_cap)
        )
    elif "variants" in spec:
        body = _plain_callable(resolve_ref(spec["variants"][l3_variant(fn)[0]]))
    elif "factory" in spec:
        kind = spec.get("factory_args")
        args = (
            (read_cap,)
            if kind == "read_cap"
            else (tuple(grid_dirs),) if kind == "proj_grid_dirs" else ()
        )
        body = _plain_callable(resolve_ref(spec["factory"])(*args))
    elif "callable" in spec:
        body = _plain_callable(resolve_ref(spec["callable"]))
    else:
        raise TypeError(
            f"{sql_name} has no light row function to chain. Fix: call it on the DataFrame tile_chain returns"
        )

    def call(*args):
        return body(*_with_defaults(sql_name, fn, args))

    call.__name__ = sql_name
    return call


def _field_type(value: Union[str, DataType]) -> DataType:
    """A ``schema`` value as a Spark type: ``"tile"`` is the tile struct, a DDL string is parsed, a type is itself."""
    if isinstance(value, DataType):
        return value
    if isinstance(value, str) and value.strip().lower() == TILE:
        from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA

        return V2_TILE_SCHEMA
    if isinstance(value, str):
        from pyspark.sql.types import _parse_datatype_string

        return _parse_datatype_string(value)
    raise TypeError(
        f"a schema value is 'tile', a DDL type or a DataType, not {value!r}"
    )


def _out_fields(schema) -> list:
    if isinstance(schema, StructType):
        return list(schema.fields)
    if isinstance(schema, Mapping):
        return [StructField(k, _field_type(v), True) for k, v in schema.items()]
    raise TypeError(
        "schema is a StructType or a dict of column name -> 'tile', a DDL type or a DataType"
    )


def _result_bytes(value) -> int:
    """About what a returned value holds in memory: the raster bytes of a tile, the length of bytes or a string."""
    if value is None:
        return 0
    if isinstance(value, (bytes, bytearray, str)):
        return len(value)
    if isinstance(value, Mapping) or hasattr(value, "asDict"):
        d = value.asDict() if hasattr(value, "asDict") else value
        raster = d.get("raster")
        return len(raster) if raster is not None else 0
    if isinstance(value, (list, tuple)):
        return sum(_result_bytes(v) for v in value)
    return 8


def _checked(result, names: frozenset):
    """``fn``'s return value as a dict of the schema's columns; a key the schema does not name raises with a Fix."""
    if result is None:
        return {}
    if not isinstance(result, Mapping):
        raise TypeError(
            f"tile_chain: fn returned {type(result).__name__}, not a dict. "
            "Fix: return a dict of the schema's column names"
        )
    unknown = sorted(set(result) - names)
    if unknown:
        raise ValueError(
            f"tile_chain: fn returned columns the schema does not name: {unknown}. "
            f"Fix: name each in schema, or return only {sorted(names)}"
        )
    return result


def _chain_batches(
    batches,
    fn,
    gbx,
    in_cols,
    kept,
    out_types,
    arrow_schema,
    cap_bytes: Optional[int] = None,
):
    """The Arrow batches of ``tile_chain``: each input batch in slices of about ``cap_bytes`` of arguments (the
    transport's ``ARROW_SLICE_BYTES``, by default), and an output batch flushed whenever the results held reach
    ``cap_bytes``, so neither the inputs nor the outputs of a batch are Python values all at once. The sources the
    calls held for the task (``open_tile._TASK_SOURCES``: a VRT mosaic and its members) are closed at the end.
    """
    import pyarrow as pa

    from databricks.labs.gbx import _transport
    from databricks.labs.gbx._transport import _column_values, _output_converter
    from databricks.labs.gbx.pyrx import _env
    from databricks.labs.gbx.pyrx.core import open_tile as ot

    cap = _transport.ARROW_SLICE_BYTES if cap_bytes is None else int(cap_bytes)
    names = frozenset(name for name, _ in out_types)
    convs = [_output_converter(t) for _, t in out_types]
    kept_types = [arrow_schema.field(c).type for c in kept]

    def emit(part, results):
        arrays = [
            a if a.type == t else a.cast(t)
            for a, t in zip((part.column(c) for c in kept), kept_types)
        ]  # a session that sends large binary or string types: the declared ones
        arrays += [
            conv([r.get(name) for r in results])
            for (name, _), conv in zip(out_types, convs)
        ]
        return pa.RecordBatch.from_arrays(arrays, schema=arrow_schema)

    _env.configure_gdal_env(extra_proj_dirs=list(gbx._grid_dirs))
    try:
        for batch in batches:
            cols = [batch.column(c) for c in in_cols]
            for off, k in _transport._slices(cols) if cols else [(0, batch.num_rows)]:
                part = batch.slice(off, k)
                values = [_column_values(part.column(c)) for c in in_cols]
                results, held, start = [], 0, 0
                for i, row in enumerate(zip(*values)):
                    r = _checked(fn(dict(zip(in_cols, row)), gbx), names)
                    results.append(r)
                    held += sum(_result_bytes(v) for v in r.values())
                    if held >= cap:
                        yield emit(part.slice(start, len(results)), results)
                        results, held, start = [], 0, i + 1
                del values
                if results or start == 0:
                    yield emit(part.slice(start, len(results)), results)
                del results
    finally:
        ot._TASK_SOURCES.reset()  # an idle worker keeps no mosaic open between tasks


def tile_chain(
    df: DataFrame,
    fn: Callable,
    schema,
    *,
    keep: Optional[Sequence[str]] = None,
) -> DataFrame:
    """Run ``fn(row, gbx)`` on each row of *df*, in one Python call per Arrow batch, and return its columns.

    ``row`` is a dict of the row's columns, as a Python UDF receives them (a tile is a ``Row``). ``gbx`` is
    :class:`Calls`: ``gbx.rst_ndvi(tile, 1, 4)`` runs ``gbx_rst_ndvi`` in the process at the Python level, without a
    JVM <-> Python crossing per call. ``fn`` returns a dict of the columns of ``schema`` (``None`` for a NULL; a column
    it leaves out is NULL; a key the schema does not name raises).

    The calls always run the Python level, reading a virtual tile by its path: the GDAL engine's row-wise form for an
    engine row, else the Python (or Rust) kernel ``register`` would pick. Where ``register`` installs another form for
    the Column API (the engine's batch form on classic compute, a FILE-reference wrapper, the JVM level with the JAR),
    that form gives the same pixels; ``tile_chain`` does not use it.

    Args:
        df: The input rows.
        fn: ``(row: dict, gbx: Calls) -> dict``. It runs on the workers: what it uses must pickle. An exception it
            raises fails the task, as it would in a UDF.
        schema: The columns ``fn`` returns: a ``StructType``, or a dict of column name to ``"tile"`` (the tile struct),
            a DDL type (``"double"``) or a ``DataType``.
        keep: The columns of *df* carried to the output as they are (no Python conversion), before ``fn``'s; default
            every column of *df*. A name in both is ``fn``'s.

    Returns:
        A DataFrame of the kept columns and ``fn``'s columns, one row per input row.
    """
    # RUST-REVISIT: a per-row Python path (the register's NAIP change-chain row): after batching, the time is the GDAL
    # calls and the GTiff encodes between them, not this loop.
    from pyspark.sql.pandas.types import to_arrow_schema

    from databricks.labs.gbx import _gdal_policy
    from databricks.labs.gbx.core import proj_grids
    from databricks.labs.gbx.ds.file_gbx import report_detected_cap
    from databricks.labs.gbx.pyrx.core.budget import session_read_cap

    out_fields = _out_fields(schema)
    names = {f.name for f in out_fields}
    kept = [c for c in (df.columns if keep is None else list(keep)) if c not in names]
    missing = [c for c in kept if c not in df.columns]
    if missing:
        raise ValueError(f"tile_chain: keep names columns df does not have: {missing}")
    in_cols = list(df.columns)
    out_schema = StructType(
        [df.schema[c] for c in kept] + out_fields
    )  # the kept columns as they are, then fn's
    spark = df.sparkSession
    gbx = Calls(tuple(proj_grids.get_registered_dirs()), report_detected_cap(spark))
    out_types = [(f.name, f.dataType) for f in out_fields]
    arrow_schema = to_arrow_schema(out_schema)

    def run(batches):
        yield from _chain_batches(
            batches, fn, gbx, in_cols, kept, out_types, arrow_schema
        )

    body = _gdal_policy.carrying(
        run,
        _gdal_policy.driver_switch(),
        session_read_cap(_gdal_policy.real_session(spark)),
    )
    return df.mapInArrow(body, out_schema)
