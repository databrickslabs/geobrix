"""gbx.uc.install / verify: deploy the UC surface from an env 6 notebook.

Importing this package pulls in no pyspark: the handlers module runs inside a UC Python sandbox.
"""

from __future__ import annotations

import os
import re
from typing import Iterable, List, Optional

from databricks.labs.gbx import __version__, manifest
from databricks.labs.gbx.uc import (  # noqa: F401 - genie_surface is public API
    ddl,
    genie_surface,
    sqlbody,
)

ENV = "6"  # the UC functions run on Serverless env 6 (their wheel is the env 6 wheel)
DEPS_MODES = ("per-function", "shared", "volume")
ARCHES = ("x86_64", "aarch64")
# What a sandbox says when pip cannot get a package: no index access (a timeout), or no wheel for the pin.
_PIP_FAILED = re.compile(
    r"NO_MATCHING_DISTRIBUTION|No matching distribution found|Could not find a version that satisfies"
    r"|Connection to \S+ timed out|ConnectTimeout|Failed to establish a new connection",
    re.I,
)


def _public_version() -> str:
    return __version__.split("+", 1)[0]


def _require_env6() -> None:
    env = os.environ.get("DATABRICKS_ENV_VERSION", "")
    rt = os.environ.get("DATABRICKS_RUNTIME_VERSION", "")
    major = rt.split(".")[0]
    if env == ENV or (major.isdigit() and int(major) >= 19):
        return
    raise RuntimeError(
        f"gbx.uc.install runs from an env {ENV} notebook or job (Serverless env {ENV} or DBR 19); "
        f"this runtime is env={env or '-'} runtime={rt or '-'}"
    )


def _env_wheel_name() -> str:
    return f"geobrix-{_public_version()}+env{ENV}-py3-none-any.whl"


def _single_wheel(volume_dir: str) -> str:
    """The one wheel the UC functions install from: the env 6 wheel of this version.

    A plain ``geobrix-<version>-py3-none-any.whl`` is accepted until the per-environment wheels
    (``+env5`` / ``+env6``) are published. A wheel of another environment is refused by name.
    """
    from databricks.labs.gbx.ds._listing import list_files

    pub = _public_version()
    found = list_files(
        volume_dir,
        filter_regex=rf".*/geobrix-{re.escape(pub)}[+-][^/]*\.whl$",
        recursive=False,
        raise_on_empty=False,
    )

    def env_of(path: str) -> Optional[str]:
        m = re.search(r"\+env([0-9]+)-", os.path.basename(path))
        return m.group(1) if m else None

    ok = [p for p in found if env_of(p) in (None, ENV)]
    other = [os.path.basename(p) for p in found if env_of(p) not in (None, ENV)]
    if ok and other:
        raise RuntimeError(
            f"{volume_dir} holds {os.path.basename(ok[0])} and {other[0]}, wheels for different environments. "
            f"Use one folder per environment and never put both environment wheels in one folder; "
            f"keep only {_env_wheel_name()} here"
        )
    if len(ok) == 1:
        return ok[0]
    if other:
        raise RuntimeError(
            f"{volume_dir} holds {other[0]}, a wheel for another environment; the UC functions run on "
            f"env {ENV}: stage {_env_wheel_name()} there (one wheel per environment folder)"
        )
    raise RuntimeError(
        f"{volume_dir} must hold exactly one geobrix-{pub}*.whl for env {ENV} (found {len(ok)}); "
        f"stage {_env_wheel_name()} there (one wheel per environment folder)"
    )


def _jar_name() -> str:
    return f"geobrix-{_public_version()}-jar-with-dependencies.jar"


def _single_jar(volume_dir: str) -> Optional[str]:
    """The geobrix JAR in ``volume_dir`` (the UC Scala handlers load it), or None when the folder holds none.

    Only the JAR with dependencies of THIS wheel's version is a candidate: a thin JAR has no JTS, and a JAR of another
    version answers with other code. The exact JAR is used when it is there, whatever else the folder holds (a sources
    JAR, a rollback copy). A folder with other geobrix JARs and not that one is refused, with the name to stage.
    """
    from databricks.labs.gbx.ds._listing import list_files

    found = list_files(
        volume_dir,
        filter_regex=r".*/geobrix[^/]*\.jar$",
        recursive=False,
        raise_on_empty=False,
    )
    ok = [p for p in found if os.path.basename(p) == _jar_name()]
    if len(ok) > 1:
        raise RuntimeError(
            f"{volume_dir} holds {_jar_name()} more than once ({', '.join(ok)}). Fix: keep one copy in the folder."
        )
    if not ok and found:
        other = sorted(os.path.basename(p) for p in found)
        raise RuntimeError(
            f"{volume_dir} holds {', '.join(other)}, not {_jar_name()} (the JAR with dependencies built with this "
            f"wheel). Fix: stage {_jar_name()} there and remove the others, or keep no geobrix JAR in the folder "
            "to create the functions as Python handlers."
        )
    return ok[0] if ok else None


def _volume_options(wheels_dir: str, arch: Optional[str], dry_run: bool) -> List[str]:
    """The ENVIRONMENT options of ``deps="volume"``: ``--no-index`` and one ``--find-links=<wheels_dir>/<arch>`` per
    architecture (``arch``, else every staged one; pip takes the wheels that fit the sandbox). Unless ``dry_run``, each
    folder must hold every wheel the install needs for its architecture (no folder is read in a dry run).
    """
    from databricks.labs.gbx.ds._listing import list_files

    root = wheels_dir.rstrip("/")
    arches = [arch] if arch else list(ARCHES)
    if not dry_run:
        found = {
            a: (
                list_files(
                    f"{root}/{a}",
                    filter_regex=r".*\.whl$",
                    recursive=False,
                    raise_on_empty=False,
                )
                if os.path.isdir(f"{root}/{a}")
                else []
            )
            for a in arches
        }
        if not arch:
            arches = [a for a in arches if found[a]]
        if not arches:
            raise RuntimeError(
                f"{root} holds no x86_64/ or aarch64/ wheel folder. Fix: download the wheels with "
                "`python -m databricks.labs.gbx.stage deps --uc`, then put them there with gbx.stage_deps."
            )
        for a in arches:
            missing = _missing_wheels(a, found[a])
            if missing:
                raise RuntimeError(
                    f"{root}/{a} lacks {len(missing)} wheel(s) the UC functions need on {a}: {', '.join(missing[:8])}"
                    f"{' ...' if len(missing) > 8 else ''}. Fix: run `python -m databricks.labs.gbx.stage deps --uc "
                    f"--arch {a}` and gbx.stage_deps into {root} again."
                )
    return ["--no-index"] + [f"--find-links={root}/{a}" for a in arches]


def _missing_wheels(arch: str, files: List[str]) -> List[str]:
    """``name==version`` of each wheel ``arch`` needs that ``files`` lack: the UC pins, and the env wheel's own list for
    ``arch`` when this wheel carries it."""
    from databricks.labs.gbx import stage
    from databricks.labs.gbx._native import _deps

    have = set()
    for f in files:
        try:
            have.add(_deps.wheel_name_version(f))
        except ValueError:
            continue
    need = {_deps.canon(n): v for n, v in manifest.load().uc_dependencies.items()}
    try:
        need.update({n: v for n, (v, _) in stage.dep_pins(arch, env=int(ENV)).items()})
    except RuntimeError:
        pass  # a wheel without the lists (a source checkout): the UC pins only
    return sorted(f"{n}=={v}" for n, v in need.items() if (n, v) not in have)


def _install_failed(
    exc: Exception, deps: str, wheels_dir: str
) -> Optional[RuntimeError]:
    """The error to raise when a CREATE failed because the sandbox could not install a package, or None."""
    text = str(exc)
    if not _PIP_FAILED.search(text):
        return None
    first = text.strip().splitlines()[0][:300] if text.strip() else type(exc).__name__
    if deps == "volume":
        return RuntimeError(
            f"the UC sandbox found no wheel for a package in {wheels_dir} ({first}). Fix: run "
            "`python -m databricks.labs.gbx.stage deps --uc` for the sandbox's architecture, then gbx.stage_deps again."
        )
    return RuntimeError(
        f"the UC sandbox could not install the functions' packages from PyPI ({first}). Fix: stage the wheels on a "
        'Volume with gbx.stage_deps and run gbx.uc.install(..., deps="volume"); see "Install without PyPI access" '
        "in the installation docs."
    )


def _check_deps(
    deps: str, wheels_dir: Optional[str], arch: Optional[str], volume_dir: str
) -> Optional[str]:
    """The checked ``deps`` arguments of ``install``: the wheel folder of ``deps="volume"`` (default ``volume_dir``), or
    None."""
    if deps not in DEPS_MODES:
        raise ValueError(
            f"install(deps=...) must be one of {DEPS_MODES} (got {deps!r}). "
            "Fix: pass 'per-function' (each function its own packages), 'shared' (one environment for all) "
            "or 'volume' (one environment, installed from a Volume without PyPI)."
        )
    if deps != "volume" and (wheels_dir is not None or arch is not None):
        raise ValueError(
            "install(wheels_dir=..., arch=...) applies to deps='volume' only. Fix: pass deps='volume' with them."
        )
    if arch is not None and arch not in ARCHES:
        raise ValueError(
            f"install(arch=...) must be one of {ARCHES} (got {arch!r}). Fix: pass the sandbox's architecture."
        )
    return ddl.check_volume_dir(wheels_dir or volume_dir) if deps == "volume" else None


# What Databricks SQL 2026.49 and later say to a CREATE of a catalog object that reads the contents of a FILE.
_FILE_ACCESS_REFUSED = "FILE_ACCESS_IN_CATALOG_OBJECT"
# The functions whose CREATE that refusal skips (and, with them, their helpers): every other error raises.
_FILE_READERS = ("gbx_rst_fromfile",)


def _run(
    spark,
    stmts: List[str],
    deps: str,
    wheels_dir: Optional[str],
    owners: Optional[List[Optional[str]]] = None,
) -> List[str]:
    """Send each statement; a CREATE whose sandbox could not install a package raises with a Fix.

    ``owners`` names, for each statement, the function it creates or helps (None for any other). A CREATE of a function
    in ``_FILE_READERS`` that the warehouse refuses with ``FILE_ACCESS_IN_CATALOG_OBJECT`` skips that function's other
    statements too and prints one warning; any other error raises. Return the functions skipped.
    """
    skipped: List[str] = []
    zone_before: Optional[str] = (
        None  # the session's zone while a fixed-zone CREATE is in flight
    )
    try:
        for i, s in enumerate(stmts):
            owner = owners[i] if owners else None
            if s == sqlbody.ZONE_RESTORE and zone_before is not None:
                # the end of the pair around a function created under a fixed time zone: put back the session's own zone
                s, zone_before = sqlbody.set_zone_statement(zone_before), None
            elif owner in skipped:
                continue
            elif s.startswith(sqlbody.SET_ZONE_PREFIX):
                zone_before = spark.conf.get("spark.sql.session.timeZone")
            try:
                spark.sql(s)
            except (
                Exception
            ) as exc:  # noqa: BLE001 - re-raised, with a Fix when pip failed in the sandbox
                if owner in _FILE_READERS and _FILE_ACCESS_REFUSED in str(exc):
                    skipped.append(owner)
                    print(
                        f"geobrix: {owner} skipped: this Databricks SQL version refuses a catalog object that reads a FILE "
                        f"({_FILE_ACCESS_REFUSED}). Fix: run the statements of gbx.uc.install(..., only=['{owner}'], dry_run=True) on a SQL "
                        f"warehouse pinned to Databricks SQL 2026.48 to get {owner}; see Known limitations in the 0.6.1 release notes."
                    )
                    continue
                better = _install_failed(exc, deps, wheels_dir)
                if better is None:
                    raise
                raise better from exc
    finally:
        if (
            zone_before is not None
        ):  # a statement failed between the pair: the session keeps its own zone
            spark.sql(sqlbody.set_zone_statement(zone_before))
    return skipped


def _full_name(n: str) -> str:
    return n.lower() if n.lower().startswith("gbx_") else f"gbx_{n.lower()}"


def _l4_names(only: Optional[Iterable[str]]) -> List[str]:
    man = manifest.load()
    uc_names = [n for n, f in man.functions.items() if "L4" in f.levels]
    if only is None:
        return uc_names
    want = [_full_name(n) for n in only]
    unknown = [n for n in want if n not in uc_names]
    if unknown:
        stubbed = [n for n in unknown if man.functions.get(n) and man.functions[n].stub]
        scalars = [n for n in stubbed if man.functions[n].kind == "scalar"]
        others = [n for n in stubbed if man.functions[n].kind != "scalar"]
        hint = ""
        if scalars:
            hint += f" ({scalars} run in a session only: install(stubs=True) creates their stubs)"
        if others:
            # an aggregate or a generator gets no stub: its Fix text names the session route
            routes = "; ".join(f"{n}: {man.functions[n].stub}" for n in others)
            hint += f" ({others} run in a session only and have no stub. Fix: {routes})"
        raise ValueError(
            f"install(only=...) got name(s) with no UC function: {unknown}{hint}"
        )
    # A table function is a SQL body over another UC function, which has to exist when it is created.
    chosen = set(want) | {
        man.functions[n].levels["L4"]["tvf_over"]
        for n in want
        if "tvf_over" in man.functions[n].levels["L4"]
    }
    return [n for n in uc_names if n in chosen]


def install(
    catalog: str,
    schema: str,
    volume_dir: str,
    *,
    spark=None,
    only: Optional[Iterable[str]] = None,
    dry_run: bool = False,
    jar: Optional[str] = None,
    procedures: bool = False,
    stubs: bool = False,
    deps: str = "shared",
    wheels_dir: Optional[str] = None,
    arch: Optional[str] = None,
) -> List[str]:
    """Create the UC functions in ``catalog.schema`` from the wheel in ``volume_dir``; return the DDL.

    The JVM-only BNG functions become ``LANGUAGE SCALA`` functions on the geobrix JAR when ``volume_dir`` holds one
    (``jar`` names a Volume JAR instead); without a JAR they are the Python handlers, and answer the same.

    ``dry_run`` only returns the DDL (the wheel name is the env 6 wheel's, not looked up, and no folder is read for a
    JAR: pass ``jar`` to see the Scala form).

    ``procedures=True`` also creates the governed ETL procedures (:mod:`databricks.labs.gbx.uc.procedures`), after
    every function they call, and verifies them with the functions. A procedure whose precondition does not hold is
    skipped, with one line saying why.

    A function with a SQL kernel (its L4 ``sql``) is a ``LANGUAGE SQL`` function, ahead of a Scala handler and a Python
    handler; its helper functions are created once, before the first function that calls them.

    ``stubs=True`` also creates, for each session-only SCALAR with a Fix text, a SQL function with the session
    signature that raises and says where the function runs (an aggregate or a generator gets none: the docs page lists
    them). With ``only``, a stub is created for each name it lists that has one.

    ``deps`` sets the ENVIRONMENT of each Python function and private routine. The default, ``"shared"``, gives every one
    the manifest's whole dependency list, so a statement that calls several GeoBrix functions starts one sandbox and
    installs the packages once (the first create takes longer, once). ``"per-function"`` gives each function only
    the packages it imports: a smaller, faster install, but each distinct list is its own sandbox in a statement.
    ``"volume"`` is ``"shared"`` with no PyPI access: pip installs from the wheel folders that ``gbx.stage_deps`` put in
    ``wheels_dir`` (default ``volume_dir``), ``wheels_dir/<arch>``. ``arch`` (``"x86_64"`` or ``"aarch64"``, the
    sandbox's) names one folder; by default every staged one is listed and pip takes the wheels that fit. Before any
    statement the install checks that each folder holds every wheel it needs, and refuses with a Fix otherwise (a dry
    run checks nothing). In the other modes, a CREATE that fails to reach PyPI raises with a Fix naming ``"volume"``.
    """
    # Everything that reaches a statement is checked before any statement is built or any folder read.
    ddl.quote_ident("catalog", catalog)
    ddl.quote_ident("schema", schema)
    ddl.check_volume_dir(volume_dir)
    wheels_dir = _check_deps(deps, wheels_dir, arch, volume_dir)
    shared = deps in ("shared", "volume")
    man = manifest.load()
    if only is not None:
        only = list(only)  # a generator would be used up by the first pass below
    stub_names: List[str] = []
    if stubs:
        every = [n for n, f in man.functions.items() if f.kind == "scalar" and f.stub]
        if only is None:
            stub_names = every
        else:
            stub_names = [n for n in map(_full_name, only) if n in every]
            only = [n for n in only if _full_name(n) not in stub_names]
    names = _l4_names(only)
    if not dry_run:
        _require_env6()
    opts = _volume_options(wheels_dir, arch, dry_run) if wheels_dir else []
    wheel = (
        f"{volume_dir.rstrip('/')}/{_env_wheel_name()}"
        if dry_run
        else _single_wheel(volume_dir)
    )
    if jar is not None:
        ddl.check_jar_path(jar)
    elif not dry_run and any(ddl.needs_jar(man.functions[n]) for n in names):
        jar = _single_jar(
            volume_dir
        )  # only a selected function with a Scala handler needs a JAR
    stmts: List[str] = []
    owners: List[Optional[str]] = (
        []
    )  # the function each statement belongs to, parallel to stmts
    made_private = set()
    made_helpers = set()
    for n in names:
        over = man.functions[n].levels["L4"].get("tvf_over")
        if over in man.private and over not in made_private:
            made_private.add(
                over
            )  # a table function is created after the private function it reads
            stmts.append(
                ddl.private_ddl(
                    man.private[over],
                    catalog,
                    schema,
                    "file://" + wheel,
                    man.uc_dependencies,
                    _public_version(),
                    shared_deps=shared,
                    pip_options=opts,
                )
            )
        fn = man.functions[n]
        for pname in fn.levels["L4"].get(
            "private", ()
        ):  # the Python routines a SQL body calls, once each, before it
            if pname not in made_private:
                made_private.add(pname)
                stmts.append(
                    ddl.private_ddl(
                        man.private[pname],
                        catalog,
                        schema,
                        "file://" + wheel,
                        man.uc_dependencies,
                        _public_version(),
                        shared_deps=shared,
                        pip_options=opts,
                    )
                )
        src = sqlbody.l4_source(fn)
        for h in (
            src[1] if src else ()
        ):  # a SQL kernel's helpers, once each, before the function that calls them
            if h["name"] not in made_helpers:
                made_helpers.add(h["name"])
                stmts.append(ddl.helper_ddl(h, fn, catalog, schema, _public_version()))
        stmts += ddl.function_ddl(
            fn,
            catalog,
            schema,
            "file://" + wheel,
            man.uc_dependencies,
            _public_version(),
            jar_uri=jar,
            shared_deps=shared,
            helpers=False,
            pip_options=opts,
        )
        owners += [n] * (len(stmts) - len(owners))
    stmts += [
        ddl.stub_ddl(man.functions[n], catalog, schema, _public_version())
        for n in stub_names
    ]
    procedure_names: List[str] = []
    if procedures:
        from databricks.labs.gbx.uc import procedures as _procedures

        # with `only`, a recipe whose functions are not all installed is skipped, not built over a missing function
        built, skipped = _procedures.build_all(
            catalog, schema, available=set(names) if only is not None else None
        )
        for name, why in skipped.items():
            print(f"geobrix: procedure {name} skipped: {why}")
        procedure_names = [name for name, _ in built]
        wanted = {c for n in procedure_names for c in _procedures.CALLS.get(n, ())}
        stmts += _private_for_procedures(
            man, catalog, schema, "file://" + wheel, made_private, wanted, shared, opts
        )
        stmts += [text for _, text in built]
    verified = (
        names
        + sorted(made_helpers)
        + sorted(made_private)
        + stub_names
        + procedure_names
    )
    if not dry_run:
        if spark is None:
            from pyspark.sql import SparkSession

            spark = SparkSession.builder.getOrCreate()
        owners += [None] * (len(stmts) - len(owners))
        skipped = _run(spark, stmts, deps, wheels_dir, owners)
        if skipped:
            # the skipped functions and their helpers were not created: verify the rest
            gone = set(skipped) | {
                h["name"]
                for n in skipped
                for h in (sqlbody.l4_source(man.functions[n]) or (None, ()))[1]
            }
            verified = [n for n in verified if n not in gone]
        verify(spark, catalog, schema, verified)
    return stmts


# the private routines a procedure calls and no table function reads
_PROCEDURE_ONLY = ("gbx__h3_cellfill_cells", "gbx__st_asmvt_features")


def _private_for_procedures(
    man, catalog, schema, wheel_uri, made, wanted, shared: bool = False, opts=()
) -> List[str]:
    """The DDL of the private routines the built procedures call (the ones no table function created), once each."""
    out = []
    for name in _PROCEDURE_ONLY:
        if name in wanted and name not in made:
            made.add(name)
            out.append(
                ddl.private_ddl(
                    man.private[name],
                    catalog,
                    schema,
                    wheel_uri,
                    man.uc_dependencies,
                    _public_version(),
                    shared_deps=shared,
                    pip_options=opts,
                )
            )
    return out


def verify(
    spark, catalog: Optional[str], schema: Optional[str], names: Iterable[str]
) -> None:
    """register(target='uc'): every name exists in the schema, created by this wheel's version; else fail."""
    if not catalog or not schema:
        raise ValueError(
            "register(target='uc') needs catalog= and schema=. "
            "Fix: pass the catalog and schema the UC functions were installed in."
        )
    qc, qs = ddl.quote_ident("catalog", catalog), ddl.quote_ident("schema", schema)
    names = list(names)
    # Unity Catalog stores names lower-case whatever case they were created with: compare lower-case.
    rows = spark.sql(
        f"SELECT routine_name, comment FROM {qc}.information_schema.routines "
        f"WHERE lower(routine_schema) = {ddl.quote_str(schema.lower())}"
    ).collect()
    have = {r["routine_name"].lower(): r["comment"] for r in rows}
    # a function's COMMENT is `geobrix <version>: <summary>`: the text before the first colon is the version
    want = _public_version()
    bad = [n for n in names if ddl.version_of_comment(have.get(n.lower())) != want]
    if bad:
        raise RuntimeError(
            f"UC schema {catalog}.{schema} does not match wheel {__version__} for {bad} "
            f"(found {[have.get(n.lower()) for n in bad]}); run gbx.uc.install from an env {ENV} notebook"
        )
    print(
        f"geobrix: UC functions verified in {catalog}.{schema} ({__version__}); for unqualified names run: "
        f"SET PATH = {qc}.{qs}, system.session, system.builtin, system.ai, CURRENT_SCHEMA"
    )
