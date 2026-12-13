"""Run a chain of light raster functions on each row in one Python call per Arrow batch (``rasterx.helpers.tile_chain``).

A Column-API chain such as ``rst_resample_to_res(rst_ndvi(rst_initnodata(tile), 1, 4), ...)`` is one Python UDF per
call: Spark evaluates each in its own step, and every step sends its tile from the JVM to Python and back. With a few
MB a tile and ten steps a row, the crossings cost more than the GDAL work. ``tile_chain`` hands the rows to Python once
(``mapInArrow``) and runs the user's function on each: the function calls the same functions by name through
:class:`Calls` (``gbx.rst_ndvi(tile, 1, 4)``), and those run the light level's own row functions in the process, the
ones the SQL registration runs, with the same arguments and defaults. The intermediate tiles stay Python values; only
the columns the function returns, and the columns it keeps, go back.

Connect-safe: no ``.rdd``, ``_jvm``, ``_jsc`` or ``spark.conf.set``. The driver's remote-path switch and read cap are
carried to the workers as a registration carries them.
"""

# Before the pyspark imports: one clear error when PySpark is missing.
from databricks.labs.gbx import _pyspark  # noqa: F401

# isort: split

import threading
from typing import Callable, Mapping, Optional, Sequence, Union

from pyspark.sql import DataFrame
from pyspark.sql.types import DataType, StructField, StructType

TILE = "tile"

# the rows of an output batch: a slice of the input batch at a time, so a batch's outputs are never all Python values
_ROWS_PER_SLICE = 16


class Calls:
    """The light raster functions, called by name in the process: ``gbx.rst_ndvi(tile, 1, 4)`` runs the row function
    of ``gbx_rst_ndvi`` that the light level registers (the GDAL engine's, the Python kernel's or the Rust kernel's,
    as ``register`` picks it), with its SQL defaults for the arguments left out.

    Arguments are Python values: a tile is the dict (or ``Row``) a row function takes and returns, an ``ARRAY`` of tiles
    a list of them. A table function or an aggregate has no row function and is refused, naming the function.
    ``materialize(tile)`` returns the tile with its raster bytes read once, so the steps that read a virtual tile more
    than once read its window once.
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
        """``tile`` with its raster bytes: a virtual tile's window read once (its pending instructions applied); a tile
        with bytes, NULL, or an error tile as it is."""
        from databricks.labs.gbx.engine import _tile as tile_checks
        from databricks.labs.gbx.pyrx.core import open_tile as ot

        if tile is None or tile_checks.is_empty(tile):
            return tile
        vt = ot._to_virtual_tile(tile)
        if not vt.is_virtual():
            return tile
        return ot.materialize_to_bytes(vt).to_row()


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


def tile_chain(
    df: DataFrame,
    fn: Callable,
    schema,
    *,
    keep: Optional[Sequence[str]] = None,
) -> DataFrame:
    """Run ``fn(row, gbx)`` on each row of *df*, in one Python call per Arrow batch, and return its columns.

    ``row`` is a dict of the row's columns, as a Python UDF receives them (a tile is a ``Row``). ``gbx`` is
    :class:`Calls`: ``gbx.rst_ndvi(tile, 1, 4)`` runs ``gbx_rst_ndvi`` in the process, the row function the light level
    registers, so a chain of calls gives what the same chain of Column calls gives, without a JVM <-> Python crossing
    per call. ``fn`` returns a dict with the columns of ``schema`` (``None`` for a NULL; a column it leaves out is
    NULL).

    Args:
        df: The input rows.
        fn: ``(row: dict, gbx: Calls) -> dict``. It runs on the workers: what it uses must pickle.
        schema: The columns ``fn`` returns: a ``StructType``, or a dict of column name to ``"tile"`` (the tile struct),
            a DDL type (``"double"``) or a ``DataType``.
        keep: The columns of *df* carried to the output as they are (no Python conversion), before ``fn``'s; default
            every column of *df*. A name in both is ``fn``'s.

    Returns:
        A DataFrame of the kept columns and ``fn``'s columns, one row per input row.
    """
    import pyarrow as pa
    from pyspark.sql.pandas.types import to_arrow_schema

    from databricks.labs.gbx import _gdal_policy
    from databricks.labs.gbx._transport import _column_values, _output_converter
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
    _arrow_schema = to_arrow_schema(out_schema)

    def run(batches):
        from databricks.labs.gbx.pyrx import _env

        _env.configure_gdal_env(extra_proj_dirs=list(gbx._grid_dirs))
        convs = [_output_converter(t) for _, t in out_types]
        for batch in batches:
            n = batch.num_rows
            for off in range(0, n, _ROWS_PER_SLICE):
                part = batch.slice(off, min(_ROWS_PER_SLICE, n - off))
                values = [_column_values(part.column(c)) for c in in_cols]
                results = [
                    fn(dict(zip(in_cols, row)), gbx) or {} for row in zip(*values)
                ]
                del values
                arrays = [part.column(c) for c in kept] + [
                    conv([r.get(name) for r in results])
                    for (name, _), conv in zip(out_types, convs)
                ]
                del results
                yield pa.RecordBatch.from_arrays(arrays, schema=_arrow_schema)

    body = _gdal_policy.carrying(
        run,
        _gdal_policy.driver_switch(),
        session_read_cap(_gdal_policy.real_session(spark)),
    )
    return df.mapInArrow(body, out_schema)
