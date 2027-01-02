"""The single registrar: each SQL name gets one implementation level, chosen here."""

from __future__ import annotations

import contextlib
import dataclasses
import importlib
import importlib.util
import os
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Iterable, List, Optional, Tuple

from databricks.labs.gbx import _api, manifest
from databricks.labs.gbx.manager import capabilities, levels, messages, zone
from databricks.labs.gbx.manager.levels import Choice


class RegisterResult(Dict[str, Choice]):
    """What ``register`` returns: the level chosen for each name, as a plain ``dict`` (same keys, values and
    iteration), that shows itself as a one-line summary. A notebook cell that ends in ``gbx.register(spark)``
    displays the return value; a line per function is noise. ``notes`` are the lines register said (the
    names it skipped, the levels it fell back from)."""

    _MAX_NOTES = 1  # notes shown after the summary line; the rest are counted

    def __init__(self, *args, notes: Optional[List[str]] = None, label=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.notes: List[str] = list(notes or [])
        self.label: Optional[str] = label

    def __reduce__(self):
        return (_rebuild_result, (dict(self), self.notes, self.label))

    def __copy__(self):
        return _rebuild_result(dict(self), self.notes, self.label)

    def summary(self) -> str:
        from databricks.labs.gbx import __version__

        if self.label is not None:
            return f"GeoBrix {__version__}: {self.label}"
        n = len(self)
        by_level: Dict[str, int] = {}
        for choice in self.values():
            by_level[choice.level] = by_level.get(choice.level, 0) + 1
        levels_ = ", ".join(
            f"{lv} {c}"
            for lv, c in sorted(by_level.items(), key=lambda kv: (-kv[1], kv[0]))
        )
        head = f"GeoBrix {__version__}: {n} function{'' if n == 1 else 's'} registered"
        return f"{head} ({levels_})" if levels_ else head

    def _note_lines(self) -> List[str]:
        shown = self.notes[: self._MAX_NOTES]
        rest = len(self.notes) - len(shown)
        if rest:
            shown.append(f"... and {rest} more note{'' if rest == 1 else 's'}")
        return shown

    def __repr__(self) -> str:
        return "\n".join([self.summary(), *self._note_lines()])

    def _repr_html_(self) -> str:
        import html

        return "<br>".join(
            html.escape(x) for x in [self.summary(), *self._note_lines()]
        )

    def _repr_pretty_(self, p, cycle) -> None:
        p.text("RegisterResult(...)" if cycle else repr(self))


def _rebuild_result(items, notes, label):
    return RegisterResult(items, notes=notes, label=label)


def _active():
    from pyspark.sql import SparkSession

    return SparkSession.builder.getOrCreate()


def _check_geometry_arg(geometry: Optional[str], target: str) -> None:
    """Refuse a ``geometry`` that is no mode, or that comes with ``target='uc'``; each message ends in its Fix."""
    if geometry is None:
        return
    if target == "uc":
        raise ValueError(
            "register(geometry=...) applies to session functions, and target='uc' verifies the Unity Catalog "
            "functions, which take and return native GEOMETRY already. "
            "Fix: drop geometry=, or register the session with target='session'."
        )
    if geometry not in _api.GEOMETRY_MODES:
        raise ValueError(
            f"register(geometry=...) must be one of {_api.GEOMETRY_MODES} (got {geometry!r}). "
            'Fix: pass geometry="wkb" or geometry="native".'
        )


def _switch_mode(spark, geometry: Optional[str], man, names):
    """(the session's mode, the names to register): ``geometry`` sets the mode; when it changes, the names a mode
    changes (a geometry input or output) that this session registered before come again, besides ``names``, so no
    function stays registered as the old mode made it. ``None`` keeps the mode the session has.
    """
    current = _api.geometry_mode(spark)
    mode = current if geometry is None else geometry
    if geometry is not None:
        _api.set_geometry_mode(spark, mode)
    if mode == current:
        return mode, names
    again = [
        n
        for n in _api.chosen(spark)
        if n not in names
        and n in man.functions
        and (
            man.functions[n].takes_geometry
            or man.functions[n].returns_geometry
            or levels.l0_modes(man.functions[n]) == ("native",)
            or n
            in levels.NATIVE_PREFERENCE  # its native default differs from its wkb one (a function with no geometry too)
        )
    ]
    return mode, list(names) + again


def register(
    spark=None,
    target: str = "session",
    *,
    only: Optional[Iterable[str]] = None,
    catalog: Optional[str] = None,
    schema: Optional[str] = None,
    geometry: Optional[str] = None,
    _levels: Optional[Dict[str, Tuple[str, str]]] = None,
    _prefer: Optional[Dict[str, str]] = None,
) -> Dict[str, Choice]:
    """Register GeoBrix SQL functions on the best level this session offers.

    The return value is a ``dict`` (name -> ``Choice``) that displays as a one-line summary.

    ``geometry`` is the session's geometry mode, ``"wkb"`` (the default) or ``"native"``; ``None`` keeps the mode the
    session has. In ``"native"`` mode every geometry input takes a native GEOMETRY or GEOGRAPHY value, besides WKB, EWKB,
    WKT and EWKT, at the Python level, and a function with a geometry input registers with no SQL wrapper that would type
    the geometry. Two kinds of function run a faster form by default instead (``levels.NATIVE_PREFERENCE``): a SQL kernel
    (``gbx_st_crs``, ``gbx_st_setcrs``, ``gbx_st_makevalid`` and ``gbx_h3_cell_bbox``) and a JVM form, a builder the JAR
    installs under the SQL name (no SQL function stands in front of it, so ``explode`` takes it) that hands the JVM the EWKB
    of a GEOMETRY or GEOGRAPHY argument and returns a native geometry. The JVM defaults take every geometry form (GEOMETRY,
    GEOGRAPHY, WKB, EWKB, WKT, EWKT); the three SQL kernels that take a geometry take a GEOMETRY alone, so convert WKB and WKT
    first. Without the JAR a JVM form runs at the Python level, which takes every form.
    The other scalar functions have a JVM form too, installed only where the level is forced (``_levels``, the ``native-l1``
    bench forms). One function is the exception: ``gbx_rst_viewshed`` keeps a SQL wrapper where the session supports FILE
    (the FILE reference of its tile is minted in SQL), and that wrapper takes a GEOMETRY observer only.

    In ``"wkb"`` mode the Python level takes a native value too, but a name registered at the JVM level (a JAR is
    present, and the name has one: the BNG and custom-grid functions that take a geometry, ``gbx_st_triangulate``,
    ``gbx_st_interpolateelevationbbox`` and ``gbx_st_transformcrs``) refuses one, as does ``gbx_rst_viewshed``, whose
    wrapper types its observer BINARY. Use ``geometry="native"``, or pass ``st_asewkb(g)``, until the JVM level reads a
    native value too.

    In ``"native"`` mode every geometry a function returns is ``GEOMETRY(ANY)`` (a struct or array result holds it in the
    fields its manifest row lists; a table function's geometry column is one too), with the SRID the row's
    ``geometry_srid`` rule gives: the input's, the target CRS's, 27700 for a BNG cell, 4326 for a quadbin cell, the grid
    spec's. A result whose CRS has no integer SRID (``gbx_st_transformcrs`` to a CRS with no EPSG or ESRI code) is refused
    with a Fix to register with ``geometry="wkb"``. ``*_aswkb`` stays BINARY and ``*_aswkt`` STRING in both modes. The JVM level
    keeps a scalar function (its result goes through ``st_geomfromewkb``); an aggregate or a table function that returns a
    geometry runs at the Python level, and so does a scalar function whose geometry takes the SRID of an input the JVM does not
    write (a raster, a grid, a legacy geometry), unless the JVM form is forced.

    Registering a session in the other mode registers again every function the mode changes. If that registration
    fails, the session is left in the mode it had, with the functions registered again in that mode. ``geometry``
    with ``target='uc'`` is refused: Unity Catalog functions are native already.

    With no ``only`` it registers every GeoBrix SQL function and the light data sources (``raster_gbx`` and
    the others). ``target='uc'`` verifies the Unity Catalog functions instead of registering session ones.
    ``only`` limits the names (SQL names or short names, e.g. ``bng_eastnorthasbng``).
    Returns the level chosen for each name. A name no level can serve here is skipped (one line
    says why) and the others still register. A reason that several names share prints once, with a count.
    ``_levels`` forces a level and is for tests. ``_prefer`` (name -> level) tries that level first and falls back
    as usual when it is unavailable; it is how a name is registered again at the level it already has.

    A generator (a function that returns many rows per input) is a table function: call it as
    ``FROM t, LATERAL gbx_...(args)``. That form works at every level. The select-list form
    (``SELECT gbx_...(args)``, and ``LATERAL VIEW``) exists only where the Catalyst generator is
    installed (L1, dedicated clusters): a light generator is a Python table function, which Spark
    does not resolve there, and the light tier has never offered that form.
    """
    if target not in ("session", "uc"):
        raise ValueError(f"target must be 'session' or 'uc' (got {target!r})")
    _check_geometry_arg(geometry, target)
    # A catalog or schema name is checked first: a bad one fails before any session function is created.
    from databricks.labs.gbx.uc import ddl

    for kind, value in (("catalog", catalog), ("schema", schema)):
        if value is not None:
            ddl.quote_ident(kind, value)
    spark = spark if spark is not None else _active()
    messages.reminder(spark)
    man = manifest.load()

    def norm(n: str) -> str:
        n = n.lower()
        return n if n.startswith("gbx_") else f"gbx_{n}"

    requested = None if only is None else [norm(n) for n in only]
    if requested is None:
        names = list(man.functions)
    else:
        unknown = [n for n in requested if n not in man.functions]
        if unknown:
            raise ValueError(f"register(only=...) got unknown name(s): {unknown}")
        names = requested
    if target == "uc":
        from databricks.labs.gbx import uc

        uc.verify(
            spark,
            catalog,
            schema,
            [n for n in names if "L4" in man.functions[n].levels],
        )
        return RegisterResult(label="Unity Catalog functions verified")
    overrides = _levels or {}
    prefer = _prefer or {}
    before = (_api.geometry_mode(spark), dict(_api.chosen(spark)))
    mode, names = _switch_mode(spark, geometry, man, names)
    try:
        out = _register_names(
            spark,
            man,
            names,
            mode,
            only,
            overrides,
            prefer,
            catalog,
            schema,
        )
        if mode != before[0] and only is not None:
            # the vector readers this session registered carry the mode: they come again, as the functions did
            again = sorted(_api.mode_sources(spark))
            if again:
                register_sources(spark, only=again)
        return out
    except BaseException:
        if mode != before[0]:
            _restore_mode(spark, man, names, before)
        raise


def _restore_mode(spark, man, names, before) -> None:
    """A ``register`` that failed after it changed the session's geometry mode: the mode it had comes back, and each name
    it had registered, among the ones this call touched, is registered again in that mode, at the level it had. A name
    the call registered for the first time is dropped, so the session ends as it was. A name that cannot be restored or
    dropped is left as it is (the failure the caller sees is the first one).
    """
    mode, chosen = before
    _api.set_geometry_mode(spark, mode)
    again = sorted(_api.mode_sources(spark))
    if again:
        try:
            register_sources(spark, only=again)
        except Exception:  # noqa: BLE001 - the original failure is the one to raise
            pass
    for n in names:
        if n in chosen or n not in man.functions:
            continue
        try:
            spark.sql(f"DROP TEMPORARY FUNCTION IF EXISTS {man.functions[n].sql_name}")
        except Exception:  # noqa: BLE001 - the original failure is the one to raise
            continue
    try:
        caps = capabilities.detect(spark, True)
    except Exception:  # noqa: BLE001 - the original failure is the one to raise
        return
    # a native default that is a SQL kernel needs the SQL-function probe a full registration runs (Serverless reports none)
    kernel_caps = caps
    if mode == "native" and not caps.sql_functions:
        try:
            kernel_caps = dataclasses.replace(
                caps, sql_functions=capabilities.sql_functions_supported(spark)
            )
        except Exception:  # noqa: BLE001 - the original failure is the one to raise
            kernel_caps = caps
    for n in names:
        if n not in chosen or n not in man.functions:
            continue
        fn = man.functions[n]
        level, variant = chosen[n]
        use = kernel_caps if "L0" in levels.NATIVE_PREFERENCE.get(n, ()) else caps
        try:
            choice = levels.select(fn, use, None, level, geometry=mode)
            forced = False
            if choice.level != level:
                # the name was at a level the mode's defaults do not give it (a level forced when it was registered): it comes back there
                choice, forced = Choice(level, variant, ()), True
            _install_one(spark, use, fn, choice, forced)
        except Exception:  # noqa: BLE001
            continue


def _register_names(
    spark, man, names, mode, only, overrides, prefer, catalog, schema
) -> Dict[str, Choice]:
    """The part of ``register`` that selects a level for each of ``names`` and installs it."""
    if overrides or only is None:
        # a forced level, or a full registration, may follow a JAR staged since the last call; the per-name first-use
        # registrations of the Python API (`only=[name]`) keep the session's probes
        capabilities.forget(spark)
    # a native session's default can be a SQL kernel (`levels.NATIVE_PREFERENCE`): the names whose row lists one need the SQL
    # function probe, which `detect` runs with the JVM probes only, and Serverless reports no SQL functions to the other levels
    native_kernel_names = {
        n
        for n in names
        if mode == "native" and "L0" in levels.NATIVE_PREFERENCE.get(n, ())
    }
    need_jvm = any("L1" in man.functions[n].levels for n in names) or bool(
        native_kernel_names
    )
    caps = capabilities.detect(spark, need_jvm)
    # A name that may take its SQL kernel in this mode (its row lists L0, wkb or native) needs the SQL-function probe, which
    # `detect` leaves out when no name has a JVM row: a registration of one such name (the first use of a Python API function, or
    # `register_family`) would otherwise read "SQL functions are unavailable" and lose the kernel. The probe is the session's own
    # two statements, never a JVM probe (that uploads the JAR on Spark Connect), and Serverless keeps reporting none.
    kernel_names = native_kernel_names | {
        n
        for n in names
        if "L0"
        in levels.order(man.functions[n], mode)
        + ((prefer[n],) if prefer.get(n) in man.functions[n].levels else ())
    }
    kernel_caps = caps
    if not caps.sql_functions and (
        native_kernel_names or (kernel_names and not caps.serverless)
    ):
        kernel_caps = dataclasses.replace(
            caps, sql_functions=capabilities.sql_functions_supported(spark)
        )
    out = RegisterResult()
    lines: List[Tuple[str, str]] = []
    chosen = []
    for n in names:
        fn = man.functions[n]
        try:
            choice = levels.select(
                fn,
                kernel_caps if n in kernel_names else caps,
                overrides.get(n),
                prefer.get(n),
                geometry=mode,
            )
        except levels.NoLevelAvailable as exc:
            # The rest still register; the skipped name is reported once.
            why = "; ".join(r.removeprefix("geobrix: ") for r in exc.reasons)
            lines.append((n, f"geobrix: {n} not registered ({why})"))
            continue
        chosen.append((n, fn, choice))

    def install_item(item):
        return _install_one(
            spark, kernel_caps if item[0].sql_name in kernel_names else caps, *item
        )

    items = [(fn, choice, n in overrides) for n, fn, choice in chosen]
    # A row created under a fixed time zone (`session_zone`) changes the session's zone for the moment of its CREATE, so it is
    # created after the others and alone: no other function is created while the zone is set.
    free = [i for i in items if zone.zone_of(i[0]) is None]
    fixed = [i for i in items if zone.zone_of(i[0]) is not None]
    from databricks.labs.gbx import _arrow_default

    # the modules' ~30 UDFs made at import share one read of each Arrow default (a round trip each on Connect)
    with _arrow_default.one_read_per_conf(spark):
        if len(free) > 1:
            _warm_install_imports()  # the installs run while the items' modules import: none imports what one uses
        done_free = iter(
            _each(
                spark, free, install_item, prepare=lambda item: _warm_imports(item[0])
            )
        )
    done_fixed = iter([install_item(i) for i in fixed])
    installed = [
        next(done_fixed if zone.zone_of(i[0]) is not None else done_free) for i in items
    ]
    for (n, _fn, _choice), (done, said) in zip(chosen, installed):
        out[n] = done
        lines.extend(said)
    if only is None:
        try:
            register_sources(spark)
        except (
            Exception
        ) as exc:  # noqa: BLE001 - the functions are registered; this failure is a line like any other
            why = (
                f"{type(exc).__name__}: {str(exc).splitlines()[0][:160]}"
                if str(exc)
                else type(exc).__name__
            )
            lines.append(
                (
                    "data sources",
                    f"geobrix: data sources not registered ({why})",
                )
            )
    out.notes = messages.say_grouped(spark, lines)
    if catalog is not None and schema is not None:
        _warn_uc_version(spark, catalog, schema)
    _api.mark_registered(spark, out.keys(), out)
    return out


WORKERS_ENV = "GBX_REGISTER_WORKERS"
_CONNECT_WORKERS = 8


def _workers(spark, items: int) -> int:
    """How many threads install the functions of one ``register``. On Spark Connect every registration is a network
    round trip (a full registration makes about 300), so they overlap; on a classic session a call is a local py4j
    call and nothing is gained. ``GBX_REGISTER_WORKERS`` sets the number (``1`` installs one after the other).
    """
    from databricks.labs.gbx.manager import capabilities

    raw = os.environ.get(WORKERS_ENV, "").strip()
    if raw:
        try:
            n = int(raw)
        except ValueError:
            n = 0
        if n >= 1:
            return min(n, max(items, 1))
    return min(_CONNECT_WORKERS, max(items, 1)) if capabilities.is_connect(spark) else 1


def _each(spark, items: list, work, prepare=None) -> list:
    """``[work(item) for item in items]``, the calls overlapped when the session is remote (see ``_workers``). The
    results come back in the order of ``items``; when several calls fail, the first failure in that order is raised
    after every call has finished, as the one-after-the-other loop would have raised it. ``prepare(item)`` runs on
    the calling thread, only when the calls overlap, for one item after the other (the imports its call would make,
    so that no worker thread imports a module an item needs): each call starts once its own item is prepared, while
    the next items are prepared (the imports of a full registration take about 3 s on a cold Serverless driver, its
    round trips about 18 s).
    """
    workers = _workers(spark, len(items))
    if workers <= 1 or len(items) <= 1:
        return [work(i) for i in items]
    work = _carrying_thread_context(spark, work)
    with ThreadPoolExecutor(
        max_workers=workers, thread_name_prefix="gbx-register"
    ) as pool:
        futures = []
        for i in items:
            if prepare is not None:
                prepare(i)
            futures.append(pool.submit(work, i))
        results, first = [], None
        for f in futures:
            try:
                results.append(f.result())
            except BaseException as exc:  # noqa: BLE001 - re-raised below, in order
                results.append(None)
                first = first or exc
    if first is not None:
        raise first
    return results


def _carrying_thread_context(spark, work):
    """``work`` run on a worker thread with the calling thread's Spark Connect user-context extensions.

    Lakeflow tags each dataset function's requests with a thread-local ``PipelineAnalysisContext``. A request from a
    worker thread would not carry it, so each worker adds the same extensions for its call and removes them after.
    """
    from databricks.labs.gbx import _api

    exts = _api.thread_extensions(spark)
    if not exts:
        return work
    client = _api._client(spark)

    def carried(item):
        ids = [client.add_threadlocal_user_context_extension(e) for e in exts]
        try:
            return work(item)
        finally:
            for i in ids:
                client.remove_user_context_extension(i)

    return carried


def _warm_imports(fn) -> None:
    """Import the modules the light level of ``fn`` resolves, ignoring a failure (the install reports it)."""
    spec = fn.levels.get("L3") or {}
    refs = [spec.get(k) for k in ("callable", "factory", "udtf", "file_ref")]
    refs += list((spec.get("variants") or {}).values())
    modules = [r.partition(":")[0] for r in refs if isinstance(r, str) and ":" in r]
    if spec.get("engine"):  # its install may register the GDAL spec engine's UDF
        modules.append("databricks.labs.gbx.engine.l3")
    for name in modules:
        try:
            importlib.import_module(name)
        except Exception:  # noqa: BLE001
            pass


# The modules an install imports (``_install``, ``l3``, ``jvm``, ``sqlwrap``, ``_transport``, ``_native_out``): imported
# before the installs overlap the imports of the items' own modules (``_each``). The GDAL spec engine's module is the
# items' (``_warm_imports``). ``test_no_install_thread_imports_a_geobrix_module`` checks the list on a full registration.
_INSTALL_MODULES = (
    "databricks.labs.gbx.manager.jvm",
    "databricks.labs.gbx.manager.l3",
    "databricks.labs.gbx.manager.sqlwrap",
    "databricks.labs.gbx._native_out",
    "databricks.labs.gbx._transport",
    "databricks.labs.gbx._gdal_policy",
    "databricks.labs.gbx._geom",
    "databricks.labs.gbx._rs",
    "databricks.labs.gbx.ds.file_gbx",
    "databricks.labs.gbx.engine._tile",
    "databricks.labs.gbx.pygx._serde",
    "databricks.labs.gbx.pyrx._serde",
    "pyspark.sql.conversion",
)


def _warm_install_imports() -> None:
    for name in _INSTALL_MODULES:
        try:
            importlib.import_module(name)
        except (
            ImportError
        ):  # a module this runtime lacks: the install that needs it reports it
            pass


def _install_one(spark, caps, fn, choice: Choice, forced: bool):
    """``_install`` with its own lines: (the choice it made, the lines it has to say)."""
    said: List[Tuple[str, str]] = []
    return _install(spark, fn, choice, caps, forced=forced, lines=said), said


def _warn_uc_version(spark, catalog: str, schema: str) -> None:
    """Say once when the GeoBrix functions of a Unity Catalog schema were created by another wheel version.

    The session functions just registered shadow the schema's, so a user who reads unqualified ``gbx_`` names gets the
    session ones: the line tells them the schema is behind (or ahead of) this wheel. A schema that cannot be read is
    one line too, never a failed ``register``.
    """
    from databricks.labs.gbx import __version__
    from databricks.labs.gbx.uc import ddl

    qc = ddl.quote_ident("catalog", catalog)  # already checked by register
    wheel = __version__.split("+", 1)[0]
    try:
        rows = spark.sql(
            f"SELECT routine_name, comment FROM {qc}.information_schema.routines "
            f"WHERE lower(routine_schema) = {ddl.quote_str(schema.lower())} AND routine_name LIKE 'gbx!_%' ESCAPE '!'"
        ).collect()
    except (
        Exception
    ) as exc:  # noqa: BLE001 - an advisory check must not fail the registration it follows
        messages.say(
            spark,
            f"geobrix: Unity Catalog schema {catalog}.{schema} was not checked ({type(exc).__name__}); "
            "the version of its GeoBrix functions is unknown",
        )
        return
    # the product functions only: the private (gbx__) and probe (gbx_probe_) names are not versioned with the wheel
    product = [
        r
        for r in rows
        if not r["routine_name"].lower().startswith(("gbx_probe_", "gbx__"))
    ]
    have = sorted(
        {v for v in (ddl.version_of_comment(r["comment"]) for r in product) if v}
    )
    other = [v for v in have if v != wheel]
    if other:
        messages.say(
            spark,
            f"geobrix: Unity Catalog schema {catalog}.{schema} has geobrix {', '.join(other)}, this wheel is {wheel}; "
            "unqualified gbx_ names resolve to the session functions (re-run gbx.uc.install to update UC)",
        )


def manifest_names(prefix: str = "gbx_") -> List[str]:
    """Every SQL name starting with ``prefix`` that the manager serves (every manifest row)."""
    return sorted(
        n for n, f in manifest.load().functions.items() if n.startswith(prefix)
    )


def _format_name(name: str) -> str:
    """``raster``, ``RASTER`` and ``raster_gbx`` all name ``raster_gbx``."""
    n = name.strip().lower()
    return n if n.endswith("_gbx") else f"{n}_gbx"


def register_sources(spark=None, only: Optional[Iterable[str]] = None) -> List[str]:
    """Register the light data sources (``raster_gbx``, ``gtiff_gbx`` and the others) and no functions.

    The sources are the manifest's ``datasources`` rows with ``impl: python``. ``register(spark)`` does this as its
    last step; call this when a session needs only the readers and writers. ``only`` limits the formats
    (``raster_gbx`` or ``raster``, any case; ``[]`` registers nothing); an unrecognized format raises ``ValueError``
    that lists the close matches. Each source goes in through the driver's remote-path switch, which the readers
    carry into their planning. Returns the registered format names.
    """
    import difflib

    from databricks.labs.gbx import _gdal_policy

    spark = spark if spark is not None else _active()
    by_name = {src.name(): src for src in manifest.datasource_classes()}
    if only is None:
        selected = list(by_name)
    else:
        requested = [(orig, _format_name(orig)) for orig in only]
        unknown = [(orig, norm) for orig, norm in requested if norm not in by_name]
        if unknown:
            lines = []
            for orig, norm in unknown:
                near = difflib.get_close_matches(norm, by_name, n=3)
                lines.append(
                    f"  {orig!r}"
                    + (f" -> did you mean: {', '.join(near)}?" if near else "")
                )
            raise ValueError(
                "register(only=...) got unrecognized data source name(s):\n"
                + "\n".join(lines)
                + "\nPass a registerable format name (or its short form)."
            )
        selected = list(dict.fromkeys(n for _o, n in requested))
    # each reader carries the driver's remote-path switch into its planning (the workers never read it)
    allowed = _gdal_policy.driver_switch()
    # ... and the driver's read cap (64 MiB on Serverless, the classic 256 MiB elsewhere, standard access mode included),
    # which a planner process without a session could not tell
    from databricks.labs.gbx.ds.file_gbx import report_detected_cap

    cap = report_detected_cap(spark)
    # a vector reader carries the session's geometry mode: its geometry column is GEOMETRY(<srid>) in "native" mode
    mode = _api.geometry_mode(spark)
    _each(
        spark,
        selected,
        lambda name: spark.dataSource.register(
            _gdal_policy.carrying_source(by_name[name], allowed, cap, mode)
        ),
    )
    _api.mark_mode_sources(
        spark, set(selected) & set(_mode_sources())
    )  # a later mode change registers these again
    return selected


def _mode_sources() -> List[str]:
    """The data sources whose output depends on the geometry mode (the vector readers)."""
    return sorted(
        src.name()
        for src in manifest.datasource_classes()
        if hasattr(src, "_gbx_session_geometry")
    )


def names_at_level(prefixes: Iterable[str], level: str) -> list:
    """The names under ``prefixes`` that have a row at ``level``: the ``only=`` a pinned leg passes to
    ``register_family`` when it wants "every function of these prefixes that has this level" (a bench or parity
    leg over a whole family, where some names exist at L3 only)."""
    man = manifest.load()
    prefixes = (prefixes,) if isinstance(prefixes, str) else tuple(prefixes)
    return [
        n
        for n, f in man.functions.items()
        if n.startswith(prefixes) and level in f.levels
    ]


def register_family(
    spark,
    prefixes: Iterable[str],
    *,
    only: Optional[Iterable[str]] = None,
    level: Optional[str] = None,
    geometry: Optional[str] = None,
) -> Dict[str, Choice]:
    """Register the names under ``prefixes`` (``('gbx_rst_',)``, ``('gbx_bng_', 'gbx_h3_')``), or ``only``, and
    nothing else: the part of a session a test, a bench leg or a self-check needs. ``geometry`` is the geometry mode,
    as in ``register``. ``level`` ('L1' or 'L3')
    forces that level for them, so a test can compare two levels; without it the manager chooses, as in
    ``register(spark)``. With ``level``, a name that has no row at that level raises ``ValueError`` naming the names
    (with ``only`` or without), so a leg pinned to a level can never fall back to another one without saying so.
    """
    man = manifest.load()
    prefixes = (prefixes,) if isinstance(prefixes, str) else tuple(prefixes)
    if only is None:
        names = [n for n in man.functions if n.startswith(prefixes)]
    else:
        names = [n if n.lower().startswith("gbx_") else f"gbx_{n}" for n in only]
        names = [n.lower() for n in names]
    if level is not None:
        missing = sorted(
            n
            for n in names
            if n not in man.functions or level not in man.functions[n].levels
        )
        if missing:
            raise ValueError(
                f"register_family(level={level!r}): {len(missing)} name(s) have no {level} row in the manifest: "
                f"{', '.join(missing)}. Fix: pass only= with names that have {level} rows, or drop level= to let "
                f"the manager choose."
            )
    forced = None if level is None else {n: (level, "-") for n in names}
    if not names:
        return RegisterResult()
    return register(spark, only=names, geometry=geometry, _levels=forced)


@contextlib.contextmanager
def _light_deps(fn):
    """Installing the light level imports its modules. Where a third-party package they need is missing, say which
    function family cannot be served, which package is absent, and what to do, instead of the bare import error.
    """
    try:
        yield
    except ModuleNotFoundError as exc:
        pkg = (exc.name or "").split(".")[0]
        if (
            not pkg or pkg == "databricks"
        ):  # not a missing dependency: a defect in our own import chain
            raise
        try:
            absent = importlib.util.find_spec(pkg) is None
        except (
            ImportError,
            ValueError,
        ):  # a package that cannot even be probed is not "not installed"
            absent = False
        if (
            not absent
        ):  # installed: the error is its own (a missing submodule), so say it as it is
            raise
        raise ImportError(
            f"geobrix: the Python level needs {pkg}, which is not installed ({fn.sql_name}, a "
            f"{fn.family} function, runs at that level here). Fix: install the geobrix env wheel for this runtime, "
            f"or pip install {pkg}."
        ) from exc


def _say_native_kernel(spark, fn, forced: bool, lines) -> None:
    """A native session that runs the SQL kernel of a geometry input as its native default says what the function takes now."""
    if (
        not forced
        and _api.geometry_mode(spark) == "native"
        and levels.native_default(fn, "L0", "native")
    ):
        note = levels.native_default_note(fn, "L0")
        if note:
            lines.append((fn.sql_name, note))


def _install(spark, fn, choice: Choice, caps, forced: bool, lines) -> Choice:
    """Install ``fn`` at ``choice``; each line it has to say goes into ``lines`` as (name, line)."""
    from databricks.labs.gbx.manager import l3

    reasons = list(choice.reasons)
    level = choice.level
    spec = fn.levels.get(level, {})
    if spec.get("engine") and choice.variant not in levels.ENGINE_L3:
        why = levels.engine_unavailable(fn, level, caps)
        if why:
            lines.append(
                (
                    fn.sql_name,
                    f"geobrix: {fn.sql_name} runs without the GDAL spec engine at the {levels.NAMES[level]} level ({why})",
                )
            )
    if level == "L0":
        from databricks.labs.gbx.manager import sqlwrap

        # a kernel marked for native mode only calls the built-in spatial functions on a native GEOMETRY: it is no level
        # of a wkb session, forced or not
        why = levels.l0_mode_skip(fn, _api.geometry_mode(spark))
        if why is None:
            try:
                # a function of this name that an earlier install made as a UDF cannot be replaced by a SQL function
                spark.sql(f"DROP TEMPORARY FUNCTION IF EXISTS {fn.sql_name}")
                if sqlwrap.routes_to_l3(fn):
                    # the arguments the kernel does not serve go to the Python level, under its private name
                    from databricks.labs.gbx.manager import jvm

                    with _light_deps(fn):
                        jvm._install_light_side(spark, fn)
                with zone.creating(
                    spark, fn
                ):  # a row with a `session_zone` is created under it
                    spark.sql(
                        sqlwrap.sql_kernel(fn, native="wkb" not in levels.l0_modes(fn))
                    )
            except (
                Exception
            ) as exc:  # noqa: BLE001 - the engine's refusal is the reason a lower level serves
                why = f"{type(exc).__name__}: {str(exc).splitlines()[0][:160] if str(exc) else ''}"
        if why is None:
            for r in reasons:
                lines.append(
                    (fn.sql_name, f"{r}; using the {levels.NAMES[level]} level")
                )
            _say_native_kernel(spark, fn, forced, lines)
            return choice
        if forced:
            raise RuntimeError(f"{fn.sql_name}: forced {level} failed: {why}")
        if "L3" not in fn.levels:
            raise RuntimeError(
                f"{fn.sql_name}: the SQL expression level failed and there is no other level: {why}"
            )
        reasons.append(f"geobrix: {levels.NAMES[level]} level unavailable: {why}")
        level = "L3"
    if level == "L1":
        from databricks.labs.gbx.manager import jvm

        why = jvm.install_l1(spark, fn, caps)
        if why is None:
            for r in reasons:
                lines.append(
                    (fn.sql_name, f"{r}; using the {levels.NAMES[level]} level")
                )
            return choice
        if forced:
            raise RuntimeError(f"{fn.sql_name}: forced {level} failed: {why}")
        reasons.append(f"geobrix: {levels.NAMES[level]} level unavailable: {why}")
        level = "L3"
    l3_spec = fn.levels["L3"]
    on_engine = (forced and choice.variant in levels.ENGINE_L3) or (
        not forced
        and l3_spec.get("engine")
        and levels.engine_unavailable(fn, "L3", caps) is None
    )
    if on_engine:
        form = choice.variant if choice.variant in levels.ENGINE_L3 else levels.ENGINE
        with _light_deps(fn):
            variant = l3.register_l3_engine(spark, fn, form)
        for r in reasons:
            lines.append((fn.sql_name, f"{r}; using the {levels.NAMES['L3']} level"))
        return Choice("L3", variant, tuple(reasons))
    variant, skip = (
        (choice.variant, None)
        if forced and choice.variant != "-"
        else l3.l3_variant(fn)
    )
    with _light_deps(fn):
        l3.register_l3(spark, fn, variant)
    for r in reasons:
        lines.append((fn.sql_name, f"{r}; using the {levels.NAMES['L3']} level"))
    if skip:
        lines.append((fn.sql_name, skip))
    return Choice("L3", variant, tuple(reasons))
