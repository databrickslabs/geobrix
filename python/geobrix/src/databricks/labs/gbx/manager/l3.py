"""L3: register the light (Python or Rust) kernel for a manifest row."""

from __future__ import annotations

from typing import Optional, Tuple

from databricks.labs.gbx import _native_out
from databricks.labs.gbx.manifest import resolve_ref

_TYPES = {
    "binary": "BinaryType",
    "string": "StringType",
    "double": "DoubleType",
    "boolean": "BooleanType",
}


def _return_type(name: str):
    """A manifest `returns` value -> what `spark.udf.register` takes: the pyspark type of a word in `_TYPES` or
    `bng_chips` (imported here, so the manifest stays pyspark-free), else of a DDL type string such as ``array<bigint>``,
    built here (``_native_out.parse_type``). A UDF registered with the string has it parsed by the server on Spark
    Connect: two requests per function at every registration (measured on Serverless).
    """
    from pyspark.sql import types as T

    if (
        name == "bng_chips"
    ):  # array<struct<cellid, core, chip>>, the chips of gbx_bng_tessellate
        from databricks.labs.gbx.pygx._serde import BNG_CHIP_SCHEMA

        return T.ArrayType(BNG_CHIP_SCHEMA)
    if name in _TYPES:
        return getattr(T, _TYPES[name])()
    return _native_out.parse_type(name)


def l3_variant(fn) -> Tuple[str, Optional[str]]:
    """(variant, skip-reason) for the first usable variant in L3_ORDER."""
    from databricks.labs.gbx.manager.levels import L3_ORDER

    variants = fn.levels["L3"].get("variants")
    if not variants:
        return "-", None
    reason = None
    for v in L3_ORDER:
        if v not in variants:
            continue
        if v == "d":
            from databricks.labs.gbx import _rs

            why = _rs.unavailable_reason()
            if why:
                reason = f"geobrix: Rust kernels unavailable: {why}; using Python"
                continue
        return v, reason
    raise RuntimeError(f"{fn.sql_name}: no L3 variant")


def _factory_args(kind: str, spark=None):
    if kind == "proj_grid_dirs":
        from databricks.labs.gbx.core import proj_grids

        return (tuple(proj_grids.get_registered_dirs()),)
    if (
        kind == "read_cap"
    ):  # the driver's connect-aware read cap, which a worker cannot measure itself
        from databricks.labs.gbx.ds.file_gbx import report_detected_cap

        return (report_detected_cap(spark),)
    raise ValueError(kind)


def _carries_file_ref(spark, fn) -> bool:
    """True when the light level of ``fn`` takes the tile's FILE reference and this session can mint one: only a SQL
    wrapper can (``file_ref_sql`` is NULL where FILE is not supported, and the wrapper would carry nothing).
    """
    if fn.levels["L3"].get("file_ref") is None:
        return False
    from databricks.labs.gbx.ds.file_gbx import file_ref_sql

    return file_ref_sql(fn.params[0].name, spark) != "NULL"


def untyped_geometry(spark, fn) -> bool:
    """True when ``fn`` registers with no SQL wrapper because it has a geometry input and the session is in native mode.

    A SQL function declares each parameter's type, and the wrappers declare a geometry as its first session type
    (BINARY), which refuses a native GEOMETRY or GEOGRAPHY argument (no cast, and no overloading). So in native mode the
    light UDF itself is registered under the SQL name: a Python UDF declares no input types, and one name takes a
    native value, WKB, EWKB, WKT and EWKT. In ``wkb`` mode the wrappers stay as they are.

    The exception is a function whose light level reads the tile through its FILE reference (``rst_viewshed``) on a
    session that supports FILE: the FILE reference is minted in SQL, so it keeps a wrapper (see ``native_wrapper``).
    """
    from databricks.labs.gbx import _api

    return (
        fn.takes_geometry
        and _api.geometry_mode(spark) == "native"
        and not _carries_file_ref(spark, fn)
    )


def native_wrapper(spark, fn) -> bool:
    """True when the SQL wrapper of ``fn`` is built for a native session: a function with a geometry input that needs
    its wrapper for the FILE reference, in native mode. That wrapper types the geometry GEOMETRY and passes it on as
    ``{srid, wkb}``, so it takes a GEOMETRY and no other form (a SQL function has typed parameters; use
    ``st_geomfromwkb`` or ``st_geomfromwkt`` on a BINARY or STRING observer)."""
    from databricks.labs.gbx import _api

    return (
        fn.takes_geometry
        and _api.geometry_mode(spark) == "native"
        and _carries_file_ref(spark, fn)
    )


def register_l3(spark, fn, variant: str, name: Optional[str] = None) -> None:
    from databricks.labs.gbx import _gdal_policy

    spec, name = fn.levels["L3"], name or fn.sql_name
    reg = _native_out.registrar(
        spark,
        _gdal_policy.carrying_session(
            spark
        ),  # the driver's remote-path switch goes to the workers
        fn,
    )  # a native session registers a geometry result as GEOMETRY (see _native_out)
    returns = _native_out.sql_return_type(fn, spark)
    if (
        spec.get("file_ref") not in (None, "engine")
        and name == fn.sql_name
        and not untyped_geometry(spark, fn)
    ):
        from databricks.labs.gbx.manager import capabilities

        if capabilities._sql_functions(spark):
            # the light UDF that also takes a FILE reference (second), behind a wrapper that mints it from the
            # tile's path with the read rule of `file_ref_arg`
            from databricks.labs.gbx.ds.file_gbx import file_ref_sql
            from databricks.labs.gbx.manager import jvm, sqlwrap

            private = jvm._priv(fn, "L3f")
            file_udf = resolve_ref(spec["file_ref"])
            if (
                "factory" in spec
            ):  # a row built by a factory builds its FILE form the same way
                file_udf = file_udf(*_factory_args(spec["factory_args"], spark))
            for_session = getattr(file_udf, "for_session", None)
            if for_session is not None:  # a UDF whose transport the session chooses
                file_udf = for_session(spark)
            reg.udf.register(private, file_udf)
            jvm._create_wrapper(
                spark,
                fn,
                sqlwrap.file_ref_wrapper(
                    fn,
                    private,
                    file_ref_sql(fn.params[0].name, spark),
                    native=native_wrapper(spark, fn),
                    returns=returns,
                ),
            )
            return
    target = name
    # a factory builds its function from the session, once: the default check reads it, the registration reuses it
    built = (
        resolve_ref(spec["factory"])(*_factory_args(spec["factory_args"], spark))
        if "factory" in spec
        else None
    )
    if _needs_default_wrapper(spark, fn, spec, name, built):
        # a scalar UDF takes every argument it was written with, and a SQL call that leaves an optional one out
        # binds fewer: it registers under a private name, behind a wrapper that passes each default
        from databricks.labs.gbx.manager import jvm

        target = jvm._priv(fn, "L3d")
    if "variants" in spec:
        udf = resolve_ref(spec["variants"][variant])
        for_session = getattr(udf, "for_session", None)
        if (
            for_session is not None
        ):  # a UDF whose form the session chooses (a capability): the form it runs
            udf = for_session(spark)
        reg.udf.register(target, udf)
    elif "factory" in spec:
        for_session = getattr(built, "for_session", None)
        if for_session is not None:  # a UDF whose transport the session chooses
            built = for_session(spark)
        reg.udf.register(target, built)
    elif "callable" in spec:
        reg.udf.register(
            target, resolve_ref(spec["callable"]), _return_type(spec["returns"])
        )
    elif "udtf" in spec:
        table_fn = resolve_ref(spec["udtf"])
        if spec.get("factory_args") == "proj_grid_dirs":
            # a table function that reads the raster is built with the driver's PROJ grid directories (a worker has
            # no registry), as a UDF's factory is
            table_fn = table_fn.with_grid_dirs(*_factory_args("proj_grid_dirs"))
        if spec.get("arrow"):
            # a table function over tiles or large BINARY: Arrow batches between the JVM and Python where the session
            # hands an Arrow UDTF its arguments exactly (``arrow_tile_udtf_transport``), pickles elsewhere
            table_fn = _session_udtf(table_fn).for_session(spark)
        reg.udtf.register(name, table_fn)
    else:
        raise ValueError(
            f"{fn.sql_name}: its Python level is the GDAL spec engine alone, which this process cannot run "
            "(register it at L3 through the engine, or install the geobrix env wheel)"
        )
    if target != name:
        from databricks.labs.gbx.manager import jvm, sqlwrap

        jvm._create_wrapper(
            spark, fn, sqlwrap.default_wrapper(fn, target, returns=returns)
        )


def _session_udtf(table_fn):
    """*table_fn* as a ``SessionTileUdtf`` (the same handler class and return type), when it is not one already."""
    from databricks.labs.gbx._transport import SessionTileUdtf

    if isinstance(table_fn, SessionTileUdtf):
        return table_fn
    return SessionTileUdtf(table_fn.func, table_fn.returnType)


def _needs_default_wrapper(spark, fn, spec, name: str, built=None) -> bool:
    """True for a scalar row with optional parameters, registered under its own SQL name where SQL functions
    exist. (A generator or an aggregate cannot sit behind a scalar SQL function; the light kernels of those rows
    take their own defaults.)"""
    if name != fn.sql_name or fn.kind != "scalar" or fn.max_args == fn.min_args:
        return False
    if untyped_geometry(
        spark, fn
    ):  # a wrapper would type the geometry (see untyped_geometry)
        return False
    if not any(k in spec for k in ("variants", "factory", "callable")):
        return False
    from databricks.labs.gbx.manager import capabilities

    if not capabilities._sql_functions(spark):
        return False
    # The wrapper declares each parameter with its first session type, so a parameter that accepts several (a geometry
    # as BINARY or STRING, a resolution as INT or STRING) would cast the other forms: the kernel keeps its own defaults.
    if any(len(p.session) > 1 for p in fn.params):
        return False
    # A kernel that already defaults its own optional arguments needs no wrapper, and must not sit behind one:
    # Spark rejects a SQL function inside a generator, and `explode(gbx_bng_tessellate(g, 3))` is the way
    # to read the chips of an array-returning scalar.
    return not _takes_its_defaults(fn, spec, built)


def _takes_its_defaults(fn, spec, built=None) -> bool:
    """True when every registered form of the row gives each optional parameter a default in its own signature
    (a UDF object is read through the function it wraps). A form that cannot be read counts as one that does not.
    A factory row is read through `built`, the function its factory made.
    """
    import inspect

    from databricks.labs.gbx.manifest import resolve_ref

    if "variants" in spec:
        objs = [resolve_ref(r) for r in spec["variants"].values()]
    elif "callable" in spec:
        objs = [resolve_ref(spec["callable"])]
    else:
        objs = [built] if built is not None else []
    if not objs:
        return False
    for obj in objs:
        try:
            params = list(
                inspect.signature(getattr(obj, "func", obj)).parameters.values()
            )
        except (TypeError, ValueError):
            return False
        if any(p.kind is p.VAR_POSITIONAL for p in params):
            continue
        optional = params[fn.min_args : fn.max_args]
        if len(optional) < fn.max_args - fn.min_args or any(
            p.default is p.empty for p in optional
        ):
            return False
    return True


def register_engine_c0(spark, fn, name: str, file_ref: bool = False) -> None:
    """Register `fn`'s row-wise GDAL spec engine UDF under `name`, carrying the driver's remote-path switch and the
    connect-aware read cap. It reads virtual tiles and bytes alike. With `file_ref` it takes the tile's FILE
    reference second. Registering it never imports ``osgeo``: where the engine is missing a call refuses, naming the
    env wheel."""
    from databricks.labs.gbx import _gdal_policy
    from databricks.labs.gbx.ds.file_gbx import report_detected_cap
    from databricks.labs.gbx.engine import l3 as engine_l3

    reg = _native_out.registrar(spark, _gdal_policy.carrying_session(spark), fn)
    grid = _factory_args("proj_grid_dirs")[0]
    udf = engine_l3.c0(
        fn.sql_name, grid, read_cap=report_detected_cap(spark), file_ref=file_ref
    )
    for_session = getattr(udf, "for_session", None)
    if for_session is not None:  # its transport: the session's choice
        udf = for_session(spark)
    reg.udf.register(name, udf)


def _file_sql(spark, tile: str) -> str:
    from databricks.labs.gbx.ds.file_gbx import file_ref_sql

    return file_ref_sql(tile, spark)


def _engine_file_ref(spark, fn) -> bool:
    """True when `fn`'s light level reads a virtual tile through its FILE reference (`file_ref: "engine"`) and this
    session has SQL functions to carry the wrapper."""
    from databricks.labs.gbx.manager import capabilities, levels

    return (
        fn.levels["L3"].get("file_ref") == levels.ENGINE_FILE_REF
        and bool(capabilities._sql_functions(spark))
        and not untyped_geometry(spark, fn)
    )


def register_l3_engine(spark, fn, form: str = "engine") -> str:
    """Register `fn`'s GDAL spec engine UDFs under its SQL name, each carrying the driver's
    remote-path switch to the workers; returns the form used.

    ``engine-c1`` (and ``engine``, the default, where SQL functions work on a classic session): the batch UDF
    behind a wrapper that sends virtual, NULL and error tiles to the row-wise UDF. ``engine-c0`` (and the
    default anywhere else, Spark Connect included): the row-wise UDF alone. A generator row (a table function) registers
    its UDTF: the row UDTF for ``engine-c0``, the Arrow-optimized one for ``engine-c1`` where the session's tile UDTF
    transport is Arrow (the row UDTF elsewhere, and the returned form says ``engine-c0``). A row whose output is features has
    no batch form: every form registers its row-wise UDF, and the returned form says ``engine-c0``. The default is the form the row
    measured fastest (``levels.engine_form``).
    """
    from databricks.labs.gbx import _gdal_policy
    from databricks.labs.gbx.engine import l3 as engine_l3
    from databricks.labs.gbx.manager import capabilities, jvm, levels, sqlwrap

    reg = _native_out.registrar(
        spark,
        _gdal_policy.carrying_session(spark),  # its UDFs carry the driver's switch
        fn,
    )
    returns = _native_out.sql_return_type(fn, spark)
    grid = _factory_args("proj_grid_dirs")[0]
    name = fn.sql_name
    if form == levels.ENGINE:
        form = levels.engine_form(fn)
    if fn.kind == "generator":
        # a table function: no SQL wrapper and no batch UDF. engine-c0 is the row UDTF, engine-c1 the Arrow-optimized one
        from databricks.labs.gbx.ds.file_gbx import report_detected_cap

        # engine-c1 is the Arrow-optimized UDTF where the session hands it its arguments exactly; Spark 4.0 (and the
        # legacy UDTF pandas conversion) would give it a NULL INT as NaN, so the row UDTF serves there
        arrow = (
            form == "engine-c1"
            and capabilities.path(spark, "tile_udtf") == "tile_udtf:arrow"
        )
        reg.udtf.register(
            name,
            engine_l3.udtf(
                fn.sql_name, grid, read_cap=report_detected_cap(spark), arrow=arrow
            ),
        )
        return "engine-c1" if arrow else "engine-c0"
    wrapped = (
        fn.gdal.out_kind == "raster"
        and not untyped_geometry(spark, fn)
        and (
            form == "engine-c1"
            or (
                form == "engine"
                and not capabilities.is_connect(spark)
                and capabilities._sql_functions(spark)
            )
        )
    )  # a features output has no batch form: its row-wise UDF serves every form
    file_aware = _engine_file_ref(spark, fn)
    if not wrapped and file_aware:
        # the row-wise UDF that also takes a FILE reference, behind a wrapper that mints it from the tile's path
        from databricks.labs.gbx.ds.file_gbx import file_ref_sql

        private = jvm._priv(fn, "L3f")
        register_engine_c0(spark, fn, private, file_ref=True)
        jvm._create_wrapper(
            spark,
            fn,
            sqlwrap.file_ref_wrapper(
                fn,
                private,
                file_ref_sql(fn.params[0].name, spark),
                native=native_wrapper(spark, fn),
                returns=returns,
            ),
        )
        return "engine-c0"
    if not wrapped:
        register_engine_c0(spark, fn, name)
        return "engine-c0"
    c0_name, c1_name = jvm._priv(fn, "L3"), jvm._priv(fn, "L3c1")
    register_engine_c0(spark, fn, c0_name, file_ref=file_aware)
    reg.udf.register(c1_name, engine_l3.c1(fn.sql_name, grid))
    first = fn.params[0].name
    if fn.gdal.inputs[0][1] == "rasters":
        ddl = sqlwrap.tiles_dispatch(
            fn,
            sqlwrap.tile_from_result(
                c1_name + "(transform({tiles}, gbx_t -> gbx_t.raster){rest})",
                "{tiles}[0]",
            ),
            c0_name,
        )
    else:
        ddl = sqlwrap.tile_dispatch(
            fn,
            sqlwrap.tile_from_result(c1_name + "({tile}.raster{rest})", first),
            c0_name,
            (_file_sql(spark, first) if file_aware else ""),
            native=native_wrapper(spark, fn),
        )
    jvm._create_wrapper(spark, fn, ddl)
    return "engine-c1"
