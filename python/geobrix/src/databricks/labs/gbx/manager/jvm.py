"""The L1 installers (Catalyst companions over py4j; classic only).

Each returns None on success, else a one-line reason, and never raises, so the registrar can
fall back. Called only after `capabilities.detect` found a matching JAR.
"""

from __future__ import annotations

import importlib
from typing import Optional

from databricks.labs.gbx import _api, _native_out
from databricks.labs.gbx.manager import capabilities, l3, levels, sqlwrap, zone


def _priv(fn, level: str) -> str:
    return f"gbx__{level.lower()}_{fn.sql_name[len('gbx_'):]}"


NATIVE_DIR_KEY = (
    "spark.databricks.labs.gbx.native.dir"  # the JVM's GDALManager reads it
)
# The decoded size, in bytes, a materialized tile may have where the JVM reads its bytes (RasterDriver's one
# tile-from-bytes point, through ExpressionConfig): over it the tile is an error tile with a Fix. Imported from the
# rasterio-free budget module: the heavy tier registers through here and must not load the light readers (ds).
from databricks.labs.gbx.pyrx.core.budget import READ_CAP_KEY  # noqa: E402


def _point_jvm_at_payload(spark) -> None:
    """On dedicated (classic only) tell the JVM to load the wheel's natives, when the wheel ships them."""
    try:
        native = importlib.import_module("databricks.labs.gbx._native")
    except ModuleNotFoundError:
        return  # this wheel bundles no natives
    d = native.native_dir()
    if d and spark.conf.get(NATIVE_DIR_KEY, None) != d:
        spark.conf.set(
            NATIVE_DIR_KEY, d
        )  # classic dedicated only: never reached on Connect


def _pass_read_cap(spark) -> None:
    """On dedicated (classic only) give the JVM the light tier's decoded budget as its read cap, unless the session
    already names one: one number decides when a tile is too large to read, whichever level reads it.
    """
    if spark.conf.get(READ_CAP_KEY, None) is None:
        from databricks.labs.gbx.pyrx.core.budget import decoded_budget_bytes

        spark.conf.set(READ_CAP_KEY, str(decoded_budget_bytes("classic")))


def _install_light_side(spark, fn) -> str:
    """Register the light kernel under its private name for the dispatch wrapper; return that name."""
    name = _priv(fn, "L3")
    if levels.engine_only(fn, "L3"):
        # a row whose only light form is the GDAL spec engine (no numpy kernel): its row-wise UDF reads the virtual tile
        l3.register_engine_c0(spark, fn, name)
    else:
        l3.register_l3(spark, fn, l3.l3_variant(fn)[0], name=name)
    return name


def _create_wrapper(spark, fn, ddl: str) -> None:
    """Install the wrapper under the SQL name. CREATE OR REPLACE cannot replace a function that
    is not a SQL function (the light UDF an earlier registration left under the same name): the engine refuses it,
    and only then is the name dropped and created. The common case, a name nothing holds or a SQL function, costs one
    statement, not two (each is a round trip on Spark Connect).
    """
    with zone.creating(
        spark, fn
    ):  # a row with a `session_zone` is created under it (see manager.zone)
        try:
            spark.sql(ddl)
        except (
            Exception
        ):  # noqa: BLE001 - a non-SQL function holds the name (or the DDL is bad, and fails again below)
            spark.sql(f"DROP TEMPORARY FUNCTION IF EXISTS {fn.sql_name}")
            spark.sql(ddl)


def install_l1(spark, fn, caps) -> Optional[str]:
    try:
        _point_jvm_at_payload(spark)
        _pass_read_cap(spark)
        native = _api.geometry_mode(spark) == "native"
        if native:
            # a native session wraps the JVM function (a geometry in as EWKB, st_geomfromewkb out): an aggregate and a table
            # function cannot be wrapped, and a result whose SRID cannot be had in SQL is not wrapped either
            gap = levels.native_jvm_form_gap(fn)
            if gap is not None:
                return f"{fn.sql_name}: {gap}"
        spec = fn.levels["L1"]
        # the companion a native session installs where the row has one (the expression that writes the SRID the SQL cannot know)
        fqn = (spec.get("native_companion") if native else None) or spec["companion"]
        inst = spark._jvm.com.databricks.labs.gbx.kernels.L1Installer
        want = ",".join(str(n) for n in range(fn.min_args, fn.max_args + 1))
        got = str(inst.acceptedArities(fqn, fn.min_args, fn.max_args))
        if got != want:
            return f"{fn.sql_name}: the JVM level accepts {got or 'no'} argument counts, the signature needs {want}"
        if fn.kind == "generator":
            # A table function (FROM t, LATERAL f(...)), the shape the light UDTFs have. There is no
            # dispatch wrapper: a generator cannot be wrapped in a scalar SQL function.
            r = str(inst.installGenerator(spark._jsparkSession, fn.sql_name, fqn))
            return None if r == "ok" else r
        plan = _native_out.native_plan(spark, fn)
        # the native JVM form: the JVM function behind a builder that wraps a geometry input for it and its geometry result
        wrapped = native and (
            fn.takes_geometry
            or plan is not None
            or any(p.geometry_fields for p in fn.params)
        )
        if not fn.accepts_virtual_tile and not wrapped:
            r = str(inst.install(spark._jsparkSession, fn.sql_name, fqn))
            return None if r == "ok" else r
        if not fn.accepts_virtual_tile:
            # A native session: no SQL function stands in front of the JVM function. Spark refuses a SQL function inside a
            # generator (`explode(gbx_bng_polyfill(g, 3))`), so the installer puts a builder under the SQL name instead. It sees the
            # types of the arguments: a GEOMETRY goes to the JVM as EWKB, a BINARY or STRING as it is, and the result comes back as
            # a native geometry (`_native_out.geometry_sql`).
            served, light = _native_route(spark, fn, spec)
            template = sqlwrap.native_form_template(
                fn,
                plan,
                _native_out.sql_return_type(fn, spark),
                served=served,
                l3_name=light,
            )
            try:
                r = str(
                    inst.installNative(
                        spark._jsparkSession,
                        fn.sql_name,
                        fqn,
                        sqlwrap.native_form_spec(fn, template),
                    )
                )
            except Exception as exc:  # noqa: BLE001 - told apart below
                if _jar_lacks_native_builder(exc):
                    return f"{fn.sql_name}: {NO_NATIVE_BUILDER}"
                raise
            return None if r == "ok" else r
        r = str(inst.install(spark._jsparkSession, _priv(fn, "L1"), fqn))
        if r != "ok":
            return r
        light = _install_light_side(spark, fn)
        _create_wrapper(spark, fn, dispatch_ddl(fn, _priv(fn, "L1"), light, plan))
        return None
    except Exception as exc:  # noqa: BLE001 - any failure is a fallback reason
        return f"{fn.sql_name}: JVM level install failed ({type(exc).__name__}: {str(exc)[:160]})"


# Why a native session runs a JVM form at the Python level when the JAR on the classpath is older than the builder (its installer has
# no `installNative`): said plainly, not as the Py4J text of the missing method.
NO_NATIVE_BUILDER = "the JAR has no native builder; using the Python level"


def _jar_lacks_native_builder(exc: Exception) -> bool:
    """True when ``exc`` says the installer has no ``installNative``: an ``AttributeError`` (a stand-in installer) or the Py4J
    message of a method the JVM class does not have (``Method installNative([...]) does not exist``).
    """
    if isinstance(exc, AttributeError):
        return "installNative" in str(exc)
    text = str(exc)
    return "installNative" in text and (
        "does not exist" in text or "not found" in text.lower()
    )


def _native_route(spark, fn, spec):
    """``(served, l3_name)`` of a native JVM form whose row says under what condition the JVM answers (``native_serves``): the
    condition as SQL, with the row's L0 helpers inlined, and the Python level registered under its private name for the rows that
    fall outside it. ``("", "")`` for a row with no such condition."""
    cond = spec.get("native_serves")
    if not cond:
        return "", ""
    from databricks.labs.gbx.uc import sqlbody

    helpers = {h["name"]: h for h in fn.levels.get("L0", {}).get("sql_helpers", ())}
    helpers.update({h["name"]: h for h in spec.get("native_helpers", ())})
    return sqlbody.inlined(cond, list(helpers.values())), _install_light_side(spark, fn)


def _is_tiles(fn) -> bool:
    return fn.params[0].session[0] == "ARRAY<TILE>"


def dispatch_ddl(fn, l1_name: str, l3_name: str, plan=None) -> str:
    """The wrapper that goes under the SQL name of a tile function served by the JVM: a virtual tile (a path, no raster)
    goes to the light function ``l3_name``, which reads it, and a materialized tile to the JVM function ``l1_name``,
    which cannot (it raises ``VirtualTileException``). The array form (``ARRAY<TILE>``) sends an array with any virtual,
    NULL or error element to light. A row whose L1 ``dispatch`` is ``"bytes_to_jvm"`` sends every tile without bytes to
    light, NULL and error tiles included (``sqlwrap.bytes_dispatch``). With a native ``plan`` the JVM branch returns its
    geometry as a GEOMETRY (``_native_out.geometry_sql``) and the wrapper declares that type.
    """
    dispatch = fn.levels["L1"].get("dispatch")
    returns = "" if plan is None else _native_out.sql_return_type(fn, True)

    def call(args: str) -> str:
        text = f"{l1_name}({args})"
        if plan is None:
            return text
        return _native_out.geometry_sql(text, plan, fn.returns_session)

    if dispatch == "bytes_to_jvm":
        return sqlwrap.bytes_dispatch(
            fn, call("{tile}{rest}"), l3_name, returns=returns
        )
    if dispatch is not None:
        raise ValueError(f"{fn.sql_name}: unknown L1 dispatch {dispatch!r}")
    if _is_tiles(fn):
        return sqlwrap.tiles_dispatch(
            fn, call("{tiles}{rest}"), l3_name, returns=returns
        )
    return sqlwrap.tile_dispatch(fn, call("{tile}{rest}"), l3_name, returns=returns)


def install_companion(spark, fqn: str, name: str) -> Optional[str]:
    """Install the Catalyst companion `fqn` under the session name `name` (its own SQL name, or the private
    `gbx__l1_<x>`), with no dispatch wrapper in front of it. None when it is installed, else one line saying why
    not. Called only after `capabilities.detect` found a matching JAR. A Spark Connect session (Serverless, standard
    access mode) has no JVM bridge, so it is refused here, before any JVM access."""
    if capabilities.is_connect(spark):
        return (
            f"{name}: the JVM level cannot be installed from a Spark Connect session (Serverless or standard "
            "access mode). Fix: run on dedicated compute, or use the Python level here."
        )
    try:
        _point_jvm_at_payload(spark)
        _pass_read_cap(spark)
        r = str(
            spark._jvm.com.databricks.labs.gbx.kernels.L1Installer.install(
                spark._jsparkSession, name, fqn
            )
        )
        return None if r == "ok" else f"{name}: {r}"
    except Exception as exc:  # noqa: BLE001 - any failure is a fallback reason
        return (
            f"{name}: JVM level install failed ({type(exc).__name__}: {str(exc)[:160]})"
        )


def install_private_l1(spark, fqn: str, name: str) -> Optional[str]:
    """`install_companion` under a private session name (`gbx__l1_<x>`): a helper that calls the heavy step itself
    uses it as it is, beside whatever the registrar put under the SQL name."""
    return install_companion(spark, fqn, name)
