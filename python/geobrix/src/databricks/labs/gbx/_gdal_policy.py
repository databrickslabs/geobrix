"""The process-level defence against crafted data: the one choke point for GeoBrix's GDAL.

A table or a Volume another principal wrote can name any file, and a VRT, a tile index or a pipeline in it can name
more. GDAL opens them through the process's driver registry, with no driver list of its own. So the defence is set
where GeoBrix first touches GDAL, not per call:

- ``prepare()`` runs when the package is imported (``databricks/labs/gbx/__init__.py``, right after the native payload
  is served). It imports nothing from GDAL (the light tier's lazy-import contract holds). It puts ``GDAL_SKIP`` (the
  refused list, added to a user's value) and the two VRT settings in the process environment. GDAL reads ``GDAL_SKIP``
  when it registers its drivers, so a rasterio or osgeo that registers them after this import (rasterio does at its
  first open or ``rasterio.Env``, osgeo and pyogrio at their import) never registers a refused one. Where a GDAL is
  loaded already (a libgdal is mapped into the process, or a GDAL binding is imported where ``/proc`` is absent), it
  runs ``activate()`` at once, which imports rasterio and osgeo to compare their libgdal.
- ``activate()`` runs at the first GeoBrix use that needs GDAL (an open made through ``open_data``, the engine's GDAL,
  ``state()``). It is idempotent and thread-safe. Where the payload's osgeo shares rasterio's libgdal ("full"), it
  deregisters any refused driver still registered and sets ``GDAL_VRT_ENABLE_RAWRASTERBAND=NO`` and
  ``GDAL_VRT_ENABLE_PYTHON=NO`` for the process. Without it ("partial": a PyPI rasterio, a dev host), the settings go
  through rasterio's config; a refused driver cannot be deregistered there, so if rasterio registered its drivers
  before GeoBrix was imported, ``activate()`` warns once, names the drivers and the fix.
- ``open_data(fp, mode, **kw)`` is the only way GeoBrix opens a raster by rasterio, and ``open_bytes(data)`` the only
  way it opens raster bytes. Every read is an open with the allowed drivers as GDAL's driver list, never with the
  whole registry. In full mode a named file is first identified with the allowed drivers and opened with the one
  identified, so identify and open cannot disagree. A file no allowed driver reads is refused with the policy's
  reason; a missing file stays the binding's own I/O error.
- ``pyogrio()`` returns pyogrio after ``activate()``: GeoBrix's vector reads take it from there.
- While remote paths are off, each ``open_data`` read (and so every raster read: the reader's planning and partition
  reads, a virtual tile's later reads, the engine's reads of a tile's file) holds GDAL's own network barrier until the
  dataset is closed (``CLOSED``, ``read_scope``): a VRT, found by its content, is walked first (``check_vrt_tree``),
  and GDAL is then allowed no request but to the cloud-store objects the read names. This is what holds for any file
  GDAL opens that GeoBrix did not walk.

One switch turns the whole defence off: ``GBX_GDAL_DRIVER_POLICY=off`` in the environment, which this module reads
(a Python process reads no Spark conf); the JVM's ``GDALManager`` reads the same variable, or
``spark.databricks.labs.gbx.gdal.driver_policy=off`` in the cluster's Spark config.
"""

from __future__ import annotations

import collections.abc
import contextlib
import contextvars
import copy
import ctypes
import functools
import inspect
import json
import logging
import os
import re
import sys
import threading
import time
import types
import uuid
import warnings
import weakref
from typing import Dict, Optional
from urllib.parse import urlsplit

from databricks.labs.gbx import manifest

ENV = "GBX_GDAL_DRIVER_POLICY"
SETTINGS = {"GDAL_VRT_ENABLE_RAWRASTERBAND": "NO", "GDAL_VRT_ENABLE_PYTHON": "NO"}
# The phrase every refusal of this policy ends with (the rows read it).
REFUSED_PHRASE = "which GeoBrix does not open"

# GDAL's messages for a source the policy stopped, and what GeoBrix calls it. Each is GDAL 3.13.3's own text. "not
# recognized" is the message for a driver that is not registered (a nested source), so it is read only where a
# nested source can be the cause (nested=True): a data-named file is judged by its identify, not by a message.
_NESTED_REFUSALS = (
    (
        "not recognized as being in a supported file format",
        "a source GDAL has no driver for here",
        True,
    ),
    ("VRTRawRasterBand support has been disabled", "a VRT raw band", False),
    ("explicitly disabled", "a VRT Python pixel function", False),
    ("uses inline code in the VRT", "a VRT Python pixel function", False),
)

# GDAL's message for a file no driver in the open's list reads, and for a missing one (GDAL 3.13.3's own text).
_NOT_RECOGNIZED = "not recognized as being in a supported file format"
_MISSING = "No such file or directory"

_LOCK = threading.RLock()
_STATE: Optional[Dict] = None
_PREPARED = False
# The connection prefixes of the refused drivers ("GTI:" ...), compared without case: GDAL names the prefix of a driver
# it does not have as a missing file, so the policy's reason is read from that message. Seeded from the refused names
# at prepare() (a skipped driver is never registered, so its own prefix cannot be read); a deregistered driver's own
# prefix is added.
_DEREGISTERED_PREFIXES: set = set()


def gap_warning(by_binding) -> str:
    """The warning of a partial process where a GDAL binding registered refused drivers before GeoBrix was imported:
    ``by_binding`` maps the binding (rasterio, pyogrio) to the refused drivers its GDAL has.
    """
    found = "; ".join(
        f"{b}: {', '.join(names)}" for b, names in sorted(by_binding.items())
    )
    return (
        f"GeoBrix's GDAL driver policy cannot remove these drivers from this process ({found}). They were registered "
        "before databricks.labs.gbx was imported (rasterio registers GDAL's drivers at its first open or "
        "rasterio.Env, pyogrio at its import). GeoBrix opens each raster file and each tile's bytes with the allowed "
        "drivers only, but a source that a VRT, an index or a vector file names is opened through that binding's "
        "whole registry, so a file another principal wrote can still reach them. Fix: import databricks.labs.gbx "
        "before rasterio opens anything and before pyogrio is imported, or install the GeoBrix env wheel for the "
        "runtime (its vendored bindings are the ones the policy fully covers)."
    )


class DriverPolicyError(ValueError):
    """A raster the process-level driver policy refuses. The message names the file, the refused kind, and the
    policy's reason (``REFUSED_PHRASE``)."""


class RemotePathError(DriverPolicyError):
    """A path that comes from data (a tile's path, a tile index's row, a VRT's source, a vector table's path) and
    names a remote location the remote-path gate refuses. The message names the location, the switch and the fix.
    """


# The remote-path gate: what a path that comes from data may name. Local and FUSE paths (no scheme: /Volumes,
# /Workspace, /dbfs, a relative path; the dbfs: and file: spellings), the cloud object stores (and their streaming
# and Azure URI forms), the archive, gzip and /vsisubfile/ (a byte slice) wrappers around an allowed path, and
# GeoBrix's own /vsimem/. Anything else that names a location (/vsicurl/, http(s)://, ftp://, another GDAL virtual
# file system), at any depth of a wrapper, is refused unless the switch (REMOTE_ENV) allows it.
REMOTE_ENV = "GBX_ALLOW_REMOTE_PATHS"
_DATA_SCHEMES = frozenset(
    {
        "s3",
        "s3a",
        "abfss",
        "abfs",
        "az",
        "gs",
        "wasbs",
        "zip",
        "tar",
        "gzip",
        "file",
        "dbfs",
    }
)
_DATA_VSI = frozenset(
    {
        "s3",
        "s3_streaming",
        "az",
        "az_streaming",
        "adls",
        "gs",
        "gs_streaming",
        "mem",
        "zip",
        "tar",
        "gzip",
        "subfile",
    }
)
_SCHEME = re.compile(r"(?<![a-z0-9+.\-])([a-z][a-z0-9+.\-]*)://", re.IGNORECASE)
# The URI schemes rasterio and pyogrio turn into a GDAL file system (their ``SCHEMES``), each read with
# ``urllib.parse``: a scheme needs no ``//`` there (``https:host/a.tif`` opens as ``/vsicurl/https://host/a.tif``), so
# the gate reads a path's scheme by the same parse. A scheme they do not know reaches GDAL as written.
_BINDING_SCHEMES = frozenset(
    {
        "file",
        "zip",
        "tar",
        "gzip",
        "http",
        "https",
        "ftp",
        "s3",
        "gs",
        "az",
        "oss",
        "adls",
        "adl",
        "hdfs",
        "webhdfs",
    }
)
# a GDAL virtual file system prefix: "/vsi<name>" ending at "/", "?" or "{" (or the end), where a file name starts (the
# start, or after a wrapper's / { " ' : , < > or a space), and a "vsi<name>" right after another prefix, with or
# without its own slash: GDAL reads "/vsizip/vsicurl?url=..." as a /vsicurl/ name inside the archive handler. A folder
# whose name starts with "vsi" inside a plain path ("/data/vsi_cache/a.tif") is no prefix.
_VSI_TOKEN = re.compile(r"(?<![a-z0-9_])vsi([a-z0-9_]+)(?=[/?{]|$)", re.IGNORECASE)
_VSI_CHAINED = re.compile(r"/vsi[a-z0-9_]+/*$", re.IGNORECASE)
_NAME_STARTS = "/{\"':,<> \t\r\n"


def _vsi_names(text: str):
    """The lower-case names of the GDAL file system prefixes in ``text`` (``curl`` for ``/vsicurl/``)."""
    for m in _VSI_TOKEN.finditer(text):
        before = text[: m.start()]
        if (
            before == ""
            or before[-1] in _NAME_STARTS[1:]
            or _VSI_CHAINED.search(before)
        ):
            yield m.group(1).lower()
        elif before.endswith("/") and (len(before) == 1 or before[-2] in _NAME_STARTS):
            yield m.group(1).lower()


# The switch as the driver read it, carried into a worker by the UDF, the reader or the closure that runs there (see
# ``carrying``): a worker never reads the switch itself.
_CARRIED: contextvars.ContextVar = contextvars.ContextVar(
    "gbx_remote_paths", default=None
)
# The session's read cap (``ds.file_gbx.session_read_cap``), carried from the registration like the switch: None
# where the driver carried none (each worker then uses its own budget, ``pyrx.core.budget.tile_read_cap``).
_CARRIED_CAP: contextvars.ContextVar = contextvars.ContextVar(
    "gbx_carried_read_cap", default=None
)


def carried_read_cap() -> Optional[int]:
    """The read cap the driver carried into this call, or None."""
    return _CARRIED_CAP.get()


def driver_switch() -> bool:
    """The remote-path switch as this process's environment sets it (``GBX_ALLOW_REMOTE_PATHS``): read on the driver,
    where a call is built (``register()``, a reader's planning, ``rst_fromfile``, ``vector_file_read``), and carried to
    the workers from there."""
    return os.environ.get(REMOTE_ENV, "").strip().lower() in ("1", "true", "yes", "on")


def _in_spark_task() -> bool:
    try:
        from pyspark import TaskContext
    except ImportError:  # no pyspark: no Spark task either
        return False
    return TaskContext.get() is not None


def remote_paths_allowed() -> bool:
    """Whether a remote path from data may be opened here: the value the driver carried in, else off in a Spark task
    (a worker never reads the switch itself), else the driver's own switch (``driver_switch``).
    """
    value = _CARRIED.get()
    if value is not None:
        return value
    if _in_spark_task():
        return False
    return driver_switch()


@contextlib.contextmanager
def carried(allowed: Optional[bool], cap: Optional[int] = None):
    """The block runs with ``allowed`` as the carried switch and ``cap`` as the carried read cap (None: as it was)."""
    token = None if allowed is None else _CARRIED.set(bool(allowed))
    cap_token = None if cap is None else _CARRIED_CAP.set(int(cap))
    try:
        yield
    finally:
        if cap_token is not None:
            _CARRIED_CAP.reset(cap_token)
        if token is not None:
            _CARRIED.reset(token)


def carrying_iter(it, allowed: Optional[bool], cap: Optional[int] = None):
    """``it``'s items, each produced with ``allowed`` carried (None: as it was); nothing is carried across a yield."""
    while True:
        with carried(allowed, cap):
            try:
                item = next(it)
            except StopIteration:
                return
        yield item


def _carrying_function(func, allowed: bool, cap: Optional[int] = None):
    """``func`` run with ``allowed`` (and ``cap``) carried; an iterator it returns (an iterator UDF, a UDTF's rows)
    produces each item with them carried too."""

    @functools.wraps(func)
    def run(*args, **kwargs):
        with carried(allowed, cap):
            result = func(*args, **kwargs)
        if isinstance(result, collections.abc.Iterator):
            return carrying_iter(result, allowed, cap)
        return result

    return run


_HANDLER_METHODS = ("__init__", "eval", "terminate", "cleanup")


def _carrying_class(cls, allowed: bool, cap: Optional[int] = None):
    """A UDTF handler class whose methods run with ``allowed`` carried (a class made here is pickled by value)."""
    own = {
        name: _carrying_function(getattr(cls, name), allowed, cap)
        for name in _HANDLER_METHODS
        if any(name in c.__dict__ for c in cls.__mro__[:-1])
    }
    if "__init__" in own:
        # Spark reads the constructor with ``inspect.getfullargspec``, which does not follow ``functools.wraps``: keep
        # the signature, or a handler that takes the ``analyze`` result is built without it.
        own["__init__"].__signature__ = inspect.signature(cls.__init__)
    return type(
        f"{cls.__name__}Carrying", (cls,), {"__module__": cls.__module__, **own}
    )


def carrying(f, allowed: bool, cap: Optional[int] = None):
    """What a registration takes, for ``f`` with the driver's switch (and read cap, when given) carried into every
    worker call: a UDF object (``spark.udf.register``), a UDTF (``spark.udtf.register``) or a plain function.
    """
    if isinstance(f, CapCarryingCall):  # a Column-API wrapper: the function it wraps
        f = f._f
    func = getattr(f, "func", None)
    if isinstance(
        func, type
    ):  # a UDTF: the same registration over a carrying handler class
        out = copy.copy(f)
        out.func = _carrying_class(func, allowed, cap)
        return out
    if func is not None and hasattr(
        f, "evalType"
    ):  # a UDF: the attributes the registration reads
        return types.SimpleNamespace(
            func=_carrying_function(func, allowed, cap),
            returnType=f.returnType,
            evalType=f.evalType,
            deterministic=getattr(f, "deterministic", True),
            asNondeterministic=getattr(f, "asNondeterministic", None),
        )
    if callable(f):
        return _carrying_function(f, allowed, cap)
    return f


def carrying_udf(f, allowed: Optional[bool], cap: Optional[int] = None):
    """A scalar Python UDF ``f`` (``F.udf``) remade with the switch (and the read cap) carried, for a column a binding
    builds. ``cap`` is the session's read cap now (``ds.file_gbx.session_read_cap``) unless given.
    """
    from pyspark.sql import functions as F

    if cap is None:
        cap = _session_read_cap_now()
    return F.udf(_carrying_function(f.func, allowed, cap), f.returnType)


def _session_read_cap_now() -> Optional[int]:
    """The read cap of the session a Column-API call is built on (None: carry none)."""
    from databricks.labs.gbx.ds.file_gbx import (
        _resolve_session_for_cap,
        session_read_cap,
    )

    return session_read_cap(_resolve_session_for_cap())


def is_light_udf(obj) -> bool:
    """True for a ``udf`` / ``pandas_udf`` / ``udtf`` object (what a registrar hands Spark and a Column call applies)."""
    func = getattr(obj, "func", None)
    return func is not None and (isinstance(func, type) or hasattr(obj, "evalType"))


class CapCarryingCall:
    """A module-level light UDF / UDTF as the Column API calls it: each CALL (on the driver, where the session is)
    remakes the function with the session's read cap carried, as a registration does. Every other use (a
    registrar's ``carrying``, attribute reads) sees the function as it is."""

    def __init__(self, f):
        self._f = f

    def __call__(self, *cols):
        f = self._f
        for_session = getattr(f, "for_session", None)
        if (
            for_session is not None
        ):  # a UDF whose form the session chooses (a capability): the form it runs
            from databricks.labs.gbx.ds.file_gbx import _resolve_session_for_cap

            spark = _resolve_session_for_cap()
            if spark is not None:
                f = for_session(spark)
        cap = _session_read_cap_now()
        return (f if cap is None else _with_cap(f, cap))(*cols)

    def __getattr__(self, name):
        # only reached for a name not found on the instance: `_f` itself is missing on a copy or an unpickled object
        # (built without __init__), where reading it here would recurse
        wrapped = self.__dict__.get("_f")
        if wrapped is None:
            raise AttributeError(name)
        return getattr(wrapped, name)


def carrying_call(f, allowed: Optional[bool] = None):
    """``f`` as a Column-API call builds it: remade with the driver's switch (read now, unless ``allowed`` is given)
    and the session's read cap carried, as a registration carries them (``carrying_session``). For a UDF a binding
    builds and applies at once, such as the force-output form of a row; anything that is not a light UDF is returned as
    it is."""
    if isinstance(f, CapCarryingCall):
        f = f._f
    for_session = getattr(f, "for_session", None)
    if (
        for_session is not None
    ):  # a UDF whose form the session chooses (a capability): the form it runs
        from databricks.labs.gbx.ds.file_gbx import _resolve_session_for_cap

        spark = _resolve_session_for_cap()
        if spark is not None:
            f = for_session(spark)
    if not is_light_udf(f):
        return f
    return _with_cap(
        f,
        _session_read_cap_now(),
        driver_switch() if allowed is None else allowed,
    )


def _with_cap(f, cap: Optional[int], allowed: Optional[bool] = None):
    """``f`` (a UDF, a pandas UDF or a UDTF) remade with ``cap`` (and ``allowed``, when given) carried; its kind,
    return type and determinism stay."""
    if isinstance(
        f.func, type
    ):  # a UDTF: the same function over a carrying handler class
        return carrying(f, allowed, cap)
    from pyspark.sql.utils import is_remote

    if (
        is_remote()
    ):  # Spark Connect (Serverless, standard): the classic class resolves its UDF through SparkContext._jvm
        from pyspark.sql.connect.udf import UserDefinedFunction
    else:
        from pyspark.sql.udf import UserDefinedFunction

    # The class `F.udf` / `F.pandas_udf` build through for this kind of session, with the eval type the original
    # resolved (from its type hints, or a UDF's own): `F.pandas_udf(func, type, evalType)` would raise PySpark's
    # SPARK-28264 deprecation warning, and the carrying wrapper has no hints for it to infer from.
    out = UserDefinedFunction(
        _carrying_function(f.func, allowed, cap), f.returnType, evalType=f.evalType
    )._wrapped()
    return out if getattr(f, "deterministic", True) else out.asNondeterministic()


def carry_read_cap_in_column_api(namespace: dict) -> None:
    """Make every UDF / UDTF object bound in ``namespace`` (a module's ``globals()``) carry the session's read cap when
    the Column API calls it. The module's registries (dicts holding the same objects) hold the wrappers too, so one name
    is one object; a registration unwraps them (``carrying``) and carries the cap through ``carrying_session``.
    """
    swapped = {}
    for name, obj in list(namespace.items()):
        if is_light_udf(obj) and not isinstance(obj, CapCarryingCall):
            swapped.setdefault(id(obj), CapCarryingCall(obj))
            namespace[name] = swapped[id(obj)]
    for value in list(namespace.values()):
        if isinstance(value, dict):
            for key, item in list(value.items()):
                if id(item) in swapped:
                    value[key] = swapped[id(item)]


def carrying_source(
    cls, allowed: bool, cap: Optional[int] = None, geometry: Optional[str] = None
):
    """A DataSource class whose readers carry ``allowed`` (``reader._gbx_remote_allowed``) into their planning, and
    ``cap`` (``reader._gbx_read_cap``): the driver's connect-aware read cap, which a reader built in a planner process
    with no active session could not resolve itself.

    A vector source (a class with ``_gbx_session_geometry``) also carries ``geometry``, the session's geometry mode
    (``"wkb"`` or ``"native"``): a planner process has no session to ask, and the mode decides the type of the geometry
    column. The ``geometry`` read option overrides it per read."""

    def reader(self, schema):
        r = cls.reader(self, schema)
        r._gbx_remote_allowed = allowed
        r._gbx_read_cap = cap
        return r

    attrs = {"__module__": cls.__module__, "reader": reader}
    if geometry is not None and hasattr(cls, "_gbx_session_geometry"):
        attrs["_gbx_session_geometry"] = geometry
    return type(f"{cls.__name__}Carrying", (cls,), attrs)


class _CarryingRegistration:
    """A session's ``udf`` / ``udtf`` as a registrar sees it: ``register`` hands Spark the function with the switch
    carried (``carrying``); everything else is the session's own."""

    def __init__(self, target, allowed: bool, cap: Optional[int] = None):
        self._target, self._allowed, self._cap = target, allowed, cap

    def register(self, name, f, *args, **kwargs):
        return self._target.register(
            name, carrying(f, self._allowed, self._cap), *args, **kwargs
        )

    def __getattr__(self, name):
        return getattr(self._target, name)


class _CarryingSession:
    """A session as a registrar sees it: its ``udf`` / ``udtf`` registrations carry the driver's switch to the
    workers; every other attribute is the session's own. Nothing global changes, so a registration made elsewhere
    (another thread's ``register()``, the user's own UDF) is untouched."""

    def __init__(self, spark, allowed: bool, cap: Optional[int] = None):
        self._spark, self._allowed, self._cap = spark, allowed, cap

    @property
    def udf(self):
        return _CarryingRegistration(self._spark.udf, self._allowed, self._cap)

    @property
    def udtf(self):
        return _CarryingRegistration(self._spark.udtf, self._allowed, self._cap)

    def __getattr__(self, name):
        return getattr(self._spark, name)


def real_session(spark):
    """The session behind a registrar's ``carrying_session`` proxy (any other value as it is): what a check of the
    session's type (Spark Connect or classic) must judge."""
    return spark._spark if isinstance(spark, _CarryingSession) else spark


def carrying_session(spark, allowed: Optional[bool] = None):
    """``spark`` for the registrars: each function they register through its ``udf`` / ``udtf`` carries the
    driver's switch (read now, unless ``allowed`` is given) and the session's read cap
    (``ds.file_gbx.session_read_cap``). The one point where they hand their functions to Spark.

    Both are captured NOW, at registration, and kept by every function registered through the returned session: a
    later change of the session's read-cap key reaches the JVM at its next query but not these functions, which
    need a fresh ``register()``.
    """
    from databricks.labs.gbx.pyrx.core.budget import session_read_cap

    return _CarryingSession(
        spark,
        driver_switch() if allowed is None else allowed,
        session_read_cap(real_session(spark)),
    )


def url_scheme(path) -> str:
    """The scheme rasterio and pyogrio read from a path with `urllib.parse` (no "//" needed): ``zip`` for
    ``zip:/x.zip``, ``gs`` for ``gs:bucket/x``; empty for a plain path."""
    return urlsplit(path if isinstance(path, str) else os.fspath(path)).scheme


def remote_location(path) -> Optional[str]:
    """The location a path names that the remote-path gate refuses (``/vsicurl/``, ``https://`` ...), else None.
    A wrapper is judged by every path it wraps (``/vsizip//vsicurl/...`` names ``/vsicurl/``).
    """
    text = path if isinstance(path, str) else os.fspath(path)
    for name in _vsi_names(text):
        if name not in _DATA_VSI:
            return f"/vsi{name}/"
    for m in _SCHEME.finditer(text):
        scheme = m.group(1).lower()
        if any(part not in _DATA_SCHEMES for part in scheme.split("+")):
            return f"{scheme}://"
    # the path as the binding opens it: rasterio and pyogrio read the scheme with urllib.parse (no "//" needed)
    scheme = url_scheme(text)
    parts = scheme.split("+") if scheme else ()
    if parts and all(p in _BINDING_SCHEMES for p in parts):
        if any(p not in _DATA_SCHEMES for p in parts):
            return f"{scheme}:"
    return None


# The bucket (container) names each allowed cloud store accepts. GDAL puts an S3 bucket in the host name
# (``<bucket>.s3.amazonaws.com``), so a "bucket" such as ``2130706433:8080#`` or ``localhost:22#`` would send it to that
# host and port: a name outside the store's rules is refused, whatever store it names.
_S3_BUCKET = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
_GS_BUCKET = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")
_AZ_CONTAINER = re.compile(
    r"^(?:[a-z0-9](?:[a-z0-9]|-(?=[a-z0-9])){2,62}|\$root|\$web|\$logs)$"
)
_IPV4_FORM = re.compile(r"^\d+(?:\.\d+){3}$")
_BUCKET_RULES = {
    "vsis3": _S3_BUCKET,
    "vsis3_streaming": _S3_BUCKET,
    "s3": _S3_BUCKET,
    "s3a": _S3_BUCKET,
    "vsigs": _GS_BUCKET,
    "vsigs_streaming": _GS_BUCKET,
    "gs": _GS_BUCKET,
    "vsiaz": _AZ_CONTAINER,
    "vsiaz_streaming": _AZ_CONTAINER,
    "vsiadls": _AZ_CONTAINER,
    "az": _AZ_CONTAINER,
    "adls": _AZ_CONTAINER,
}
# The bucket runs to the first "/", as GDAL reads it: any other character in it ("," "{" a space ...) breaks the
# store's rules, so "abc,@host:port#" is judged whole (curl would read "abc,@" as user info and connect to the host).
_CLOUD_NAME = re.compile(
    r"(?<![a-z0-9_])(?:(vsi(?:s3|s3_streaming|gs|gs_streaming|az|az_streaming|adls))/+|(s3a?|gs|az|adls)://)"
    r"([^/]*)",
    re.IGNORECASE,
)


def bad_bucket(text: str) -> Optional[str]:
    """The first cloud-store bucket (or container) ``text`` names that breaks its store's naming rules, else None:
    S3 3-63 characters of ``[a-z0-9.-]``, no IP address; GCS likewise (``_`` allowed, up to 222); Azure 3-63 of
    ``[a-z0-9-]`` with single hyphens. A host and port (``2130706433:8080#``, ``[::1]``, ``localhost:22``) never is.
    The bucket is everything up to the first ``/``, as GDAL takes it.
    """
    for m in _CLOUD_NAME.finditer(text):
        store = (m.group(1) or m.group(2)).lower()
        bucket = m.group(3)
        rule = _BUCKET_RULES.get(store)
        if rule is None:
            continue
        if not rule.match(bucket) or _IPV4_FORM.match(bucket) or ".." in bucket:
            return f"{store} bucket {bucket!r}"
    return None


def data_path(path, what: str = "a path from data"):
    """``path``, when it is one GeoBrix opens for a path that comes from data; ``RemotePathError`` when it names a
    remote location (``remote_location``) and the switch is off. The one gate for those paths, run by every opener:
    ``open_data`` (every raster read), the vector reads of ``pyogrio()``, and the engine's open of a virtual tile's
    file. ``rst_fromfile`` runs it on its path at once, so a refused URL raises at the first evaluation. An opener is
    told ``remote_ok=True`` only where the path is not data: a path the caller passed to a driver-side call
    themselves, or an href ``core._http`` checked."""
    if path is None or remote_paths_allowed():
        return path
    where = remote_location(path)
    if where is None:
        bucket = bad_bucket(path if isinstance(path, str) else os.fspath(path))
        if bucket is None:
            return path
        raise RemotePathError(
            f"{what}: {os.fspath(path)!r} names a cloud-store bucket that is no valid name in its store ({bucket}): "
            "GDAL would read it as a host to connect to. Fix: name the object by its real bucket, or, for data you "
            f"trust, set {REMOTE_ENV}=true in the driver's environment before register()"
        )
    raise RemotePathError(
        f"{what}: {os.fspath(path)!r} names a remote location ({where}), which GeoBrix does not open for a path that "
        "comes from data (a tile's path, a tile index's row, a VRT's source, a vector table's path). Fix: copy the "
        "data to a Volume or a cloud object store (s3://, abfss://, gs://), or, for data you trust, set "
        f"{REMOTE_ENV}=true in the driver's environment before register() (and before the column or the read is "
        "built): the workers get it from there"
    )


# ---------------------------------------------------------------------------------------------------------------------
# The network barrier: GDAL's own control, for every GeoBrix read while remote paths are off
# ---------------------------------------------------------------------------------------------------------------------
# Every GDAL file system that reaches a network through libcurl (/vsicurl/ and its ?url= form, /vsicurl_streaming/, the
# cloud stores /vsis3/, /vsigs/, /vsiaz/, /vsiadls/ and their streaming forms, /vsioss/, /vsiswift/, /vsiwebhdfs/, and
# an archive wrapper around any of them) asks GDAL's CPL_VSIL_CURL_ALLOWED_FILENAME, then CPL_VSIL_CURL_ALLOWED_EXTENSIONS,
# before it sends a request (verified on GDAL 3.12.2 and 3.13.3). Set to a name no file has, the first refuses every
# request, whatever the proxy settings of the environment (NO_PROXY) say. Neither has a per-handler or per-path form (a
# path-specific value is ignored, verified), so GDAL cannot let a cloud store through and refuse every other URL with
# them. The gate therefore decides per read:
#   - every file the read names is local: every request is refused (``CLOSED``);
#   - it names objects of an allowed cloud store: CPL_VSIL_CURL_ALLOWED_EXTENSIONS lists those objects and their
#     sidecars, each as ``<handler>/<bucket>/<key>`` (``vsis3/b/k.tif``: the option matches the end of a name, and GDAL
#     judges ``/vsis3/b/k.tif``), the file systems that are no cloud store refuse every name (the refusing plugin), and
#     an S3 or GCS bucket no open read names gets a closed endpoint (``_pin_buckets``).
# GDAL's own HTTP client (CPLHTTPFetch: the netCDF driver fetches a crs attribute that is a URL, verified) consults none
# of these options. A fetch callback (CPLHTTPPushFetchCallback, on this thread) refuses its requests while the barrier is
# in force, except, in a read that names cloud objects, the cloud credential endpoints GDAL signs its requests with.
# The options are set in the thread's own config (``_config_set``), and, for the GDAL threads that do not get it, a
# process-wide floor (``_process_update``).
_BARRIER_NAME = f"/gbx-no-network-{uuid.uuid4().hex}"
_DEAD_PROXY = "127.0.0.1:9"
CLOSED = {
    "CPL_VSIL_CURL_ALLOWED_FILENAME": _BARRIER_NAME,
    "GDAL_HTTP_PROXY": _DEAD_PROXY,
    "GDAL_HTTPS_PROXY": _DEAD_PROXY,
}
# kept for callers of the earlier name
NO_NETWORK = CLOSED
_ALLOW_KEY = "CPL_VSIL_CURL_ALLOWED_EXTENSIONS"
_MANAGED = (*CLOSED, _ALLOW_KEY, "AWS_HTTPS", "CPL_AZURE_USE_HTTPS")
# The most cloud objects one read may name (each with its sidecars is in one GDAL option value, read at every request).
ALLOW_LIST_MAX = 4096
# The network file systems that are no allowed cloud store, given a closed proxy while a read names cloud objects.
_NON_CLOUD_PREFIXES = (
    "/vsicurl/",
    "/vsicurl?",
    "/vsicurl_streaming/",
    "/vsioss/",
    "/vsioss_streaming/",
    "/vsiswift/",
    "/vsiswift_streaming/",
    "/vsiwebhdfs/",
)
# The sidecars GDAL looks for beside a file it opens: appended to the name, and in place of its extension.
_SIDECARS_AFTER = (".ovr", ".msk", ".aux.xml", ".ovr.aux.xml")
_SIDECARS_STEM = (
    ".aux.xml",
    ".aux",
    ".tfw",
    ".tifw",
    ".wld",
    ".tab",
    ".rpb",
    "_rpc.txt",
    ".imd",
    ".hdr",
    ".prj",
)
# The allowed cloud stores' GDAL prefixes (``_DATA_VSI`` less the local wrappers), and the URI schemes rasterio turns
# into them.
_CLOUD_VSI = re.compile(
    r"(?<![a-z0-9_])(vsi(?:s3|s3_streaming|gs|gs_streaming|az|az_streaming|adls))/+([^\s\"'{}|,<>]+)",
    re.IGNORECASE,
)
_CLOUD_SCHEME = re.compile(
    r"(?<![a-z0-9+.\-])(s3|gs|az|adls)://([^\s\"'{}|,<>]+)", re.IGNORECASE
)
_SCHEME_HANDLER = {"s3": "vsis3", "gs": "vsigs", "az": "vsiaz", "adls": "vsiadls"}
_ARCHIVE_PART = re.compile(r"\.(?:zip|kmz|tar|tgz|tar\.gz|gz|7z)(?=/|$)", re.IGNORECASE)
_PRODUCED: "collections.OrderedDict[str, None]" = collections.OrderedDict()
# The cloud credential requests GDAL's HTTP client makes to sign a cloud store's requests (it does: AWS container and
# instance metadata, GCE metadata and Azure instance metadata go through CPLHTTPFetch, verified on 3.12.2 and 3.13.3).
# Each is matched in full, its host pinned to the metadata address; GDAL's own endpoint overrides (CPL_GCE_CREDENTIALS_URL,
# CPL_AZURE_VM_API_ROOT_URL, AWS_CONTAINER_CREDENTIALS_FULL_URI / _RELATIVE_URI) are matched as they are set. They pass
# only while GeoBrix itself signs a request (``_signing``), never while a driver reads a file.
_CREDENTIAL_URLS = (
    re.compile(r"^http://(?:169\.254\.169\.254|\[fd00:ec2::254\])/latest/api/token$"),
    re.compile(
        r"^http://(?:169\.254\.169\.254|\[fd00:ec2::254\])/latest/meta-data/iam/security-credentials/[A-Za-z0-9_+=,.@-]*$"
    ),
    re.compile(
        r"^http://metadata\.google\.internal/computeMetadata/v1/instance/service-accounts/[A-Za-z0-9_.@-]+/token"
        r"(?:\?[A-Za-z0-9_=&%.,-]*)?$"
    ),
    re.compile(
        r"^http://169\.254\.169\.254/metadata/identity/oauth2/token\?[A-Za-z0-9_=&%.:/-]*$"
    ),
)


def _credential_url(url: str) -> bool:
    """Whether ``url`` is one of the cloud credential requests GDAL signs a cloud store's requests with."""
    if any(rx.match(url) for rx in _CREDENTIAL_URLS):
        return True
    env = os.environ
    exact = [
        env.get("AWS_CONTAINER_CREDENTIALS_FULL_URI"),
        env.get("CPL_GCE_CREDENTIALS_URL"),
    ]
    if env.get("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"):
        exact.append(
            "http://169.254.170.2" + env["AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"]
        )
    if url in [u for u in exact if u]:
        return True
    root = env.get("CPL_AZURE_VM_API_ROOT_URL")
    return bool(root) and url.startswith(
        root.rstrip("/") + "/metadata/identity/oauth2/token?"
    )


def cloud_keys(text: str) -> set:
    """``<handler>/<bucket>/<key>`` of each allowed cloud-store object ``text`` names (``vsis3/b/k`` for ``/vsis3/b/k``
    or ``s3://b/k``, inside a wrapper too), with each archive in it on its own (``vsis3/b/a.zip`` for
    ``/vsizip//vsis3/b/a.zip/x.tif``): the names CPL_VSIL_CURL_ALLOWED_EXTENSIONS lets through.
    """
    keys = set()
    for rx in (_CLOUD_VSI, _CLOUD_SCHEME):
        for m in rx.finditer(text):
            handler = m.group(1).lower()
            path = m.group(2)
            handler = _SCHEME_HANDLER.get(handler, handler)
            keys.add(f"{handler}/{path}")
            for a in _ARCHIVE_PART.finditer(path):
                keys.add(f"{handler}/{path[: a.end()]}")
    return keys


def _anchored(token: str) -> bool:
    """Whether ``token`` names one object in full: a handler, a bucket of at least 3 characters and a key with a name
    (not a bare extension), so the tail match cannot be met by a short or generic suffix.
    """
    parts = token.split("/", 2)
    if len(parts) < 3:
        return False
    _, bucket, key = parts
    base = key.rstrip("/").rsplit("/", 1)[-1]
    return len(bucket) >= 3 and bool(key.strip("/")) and bool(base.split(".", 1)[0])


# The characters a key may hold to go into a GDAL list option (CPL_VSIL_CURL_ALLOWED_EXTENSIONS), which GDAL splits at
# spaces and commas: a key outside this set could split into bare suffixes that match any name. Never escaped.
_SAFE_KEY = re.compile(r"^[A-Za-z0-9._\-/=+@~!*()$&:%]+$")


def _listable(text: str, what: str) -> None:
    """Refuse ``text`` where a cloud-store object it names holds a character GeoBrix cannot list for GDAL in full
    (``cloud_keys`` stops there: GDAL would fetch a name the list does not hold)."""
    for rx in (_CLOUD_VSI, _CLOUD_SCHEME):
        for m in rx.finditer(text):
            tail = text[m.end() :]
            if tail[:1] in (" ", ",", "\t") and tail.strip(" \t\r\n"):
                # the name goes on after a space or a comma (white space at its end is GDAL's to strip)
                raise RemotePathError(
                    f"{what}: {text!r} names a cloud-store object whose name holds a space or a comma, which GeoBrix "
                    "cannot list for GDAL in full. Fix: rename the object without spaces or commas, or, for data you "
                    f"trust, set {REMOTE_ENV}=true in the driver's environment before register()"
                )


# The GDAL virtual file system handlers (``/vsi<name>/``) that GDAL 3.12 and 3.13 register (VSIGetFileSystemsPrefixes),
# plus those an optional library adds (7z, rar, hdfs, pmtiles), and rasterio's own (pythonfilelike), without the ``_streaming`` and ``_redirect`` forms of
# each. This is documentation and a test fixture: ``_HANDLER_FOLDER`` does not read it.
_VSI_HANDLERS = frozenset(
    {
        "7z",
        "adls",
        "az",
        "cached",
        "crypt",
        "curl",
        "gs",
        "gzip",
        "hdfs",
        "kerchunk",
        "kerchunk_json_ref",
        "kerchunk_json_ref_cached",
        "kerchunk_parquet_ref",
        "kerchunk_parquet_ref_cached",
        "mem",
        "oss",
        "pmtiles",
        "pythonfilelike",
        "rar",
        "s3",
        "sparse",
        "stdin",
        "stdout",
        "subfile",
        "swift",
        "tar",
        "webhdfs",
        "zip",
    }
)
# A key with a folder that is a handler could chain to another file system. Any folder where "vsi" is followed by a
# letter or a digit is refused: that covers every handler and form, known or added by a later GDAL (``vsifoo/``,
# ``vsikerchunk_json_ref/``). It fails closed. The cost is a rare false refusal (an object under ``vsidata/``). A
# folder where "vsi" is followed by anything else (``vsi_cache/``, ``vsi-data/``) is no handler.
_HANDLER_FOLDER = re.compile(r"(?:^|/)vsi[a-z0-9][a-z0-9_]*/", re.IGNORECASE)


def _allow_scope(keys) -> frozenset:
    """``keys`` as a read's scope: each must name one object in full (``_anchored``), and there may be at most
    ``ALLOW_LIST_MAX``. Otherwise the read is refused: the barrier never widens."""
    keys = frozenset(keys)
    loose = sorted(
        k
        for k in keys
        if not _anchored(k)
        or not _SAFE_KEY.match(k)
        or _HANDLER_FOLDER.search(k.split("/", 1)[1])
    )
    if loose:
        raise RemotePathError(
            f"a raster read names cloud-store objects that GeoBrix cannot list for GDAL in full ({', '.join(loose[:5])}): "
            "each needs a bucket of at least 3 characters, a key with a file name, and no character outside letters, "
            "digits and ._-/=+@~!*()$&:%. Fix: name each object by its "
            f"full path, or, for data you trust, set {REMOTE_ENV}=true in the driver's environment before register()"
        )
    if len(keys) > ALLOW_LIST_MAX:
        raise RemotePathError(
            f"a raster read names {len(keys)} cloud-store objects, more than the {ALLOW_LIST_MAX} GeoBrix lets GDAL "
            "fetch in one read. Fix: split the mosaic (mint_vrt per region, or fewer files per VRT) so that each read "
            f"names fewer objects, or, for data you trust, set {REMOTE_ENV}=true in the driver's environment before "
            "register()"
        )
    return keys


@functools.lru_cache(maxsize=64)
def _allow_tokens(keys) -> bytes:
    """CPL_VSIL_CURL_ALLOWED_EXTENSIONS for ``keys`` (a frozenset): each and its sidecars (GDAL splits the value at
    spaces and commas, which no key holds: ``cloud_keys`` stops at them)."""
    out = []
    for key in sorted(k for k in keys if _SAFE_KEY.match(k) and _anchored(k)):
        ext = os.path.splitext(key)[1]
        stem = key[: -len(ext)] if ext else key
        out += [
            key,
            *(key + s for s in _SIDECARS_AFTER),
            *(stem + s for s in _SIDECARS_STEM),
        ]
    value = " ".join(dict.fromkeys(out))
    _PRODUCED[value] = None
    while len(_PRODUCED) > 64:
        _PRODUCED.popitem(last=False)
    return value.encode()


def _c_text(value) -> Optional[bytes]:
    """``value`` as GDAL's C API takes it (bytes pass as they are)."""
    if value is None or isinstance(value, bytes):
        return value
    return str(value).encode()


def _config_get(key: str) -> Optional[bytes]:
    """This thread's own value of ``key`` (GDAL's thread-local config), or None."""
    lib = _gdal_lib()
    return lib.CPLGetThreadLocalConfigOption(key.encode(), None)


def _config_set(key: str, value) -> None:
    """Set (or, with None, clear) ``key`` in this thread's own GDAL config. GDAL looks there first, before the
    process's config and the environment, on any thread (the main thread too), and hands it to most of its worker
    threads (not all: ``_process_update`` covers those), so a process-wide value a caller or rasterio.Env sets cannot
    override it. Each other GDAL of the process (a PyPI pyogrio bundles its own) gets the same value.
    """
    raw = _c_text(value)
    for lib in (_gdal_lib(), *_other_gdal_libs()):
        lib.CPLSetThreadLocalConfigOption(key.encode(), raw)
    gdal = sys.modules.get("osgeo.gdal")
    if gdal is not None and state_now_mode() == "partial":
        # an osgeo on a GDAL of its own (the engine never runs there, but a caller's osgeo might): the same option there
        gdal.SetThreadLocalConfigOption(
            key, None if raw is None else raw.decode("utf-8", "replace")
        )


def _bind_config_api(lib) -> None:
    lib.CPLGetThreadLocalConfigOption.restype = ctypes.c_char_p
    lib.CPLGetThreadLocalConfigOption.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
    lib.CPLSetThreadLocalConfigOption.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
    lib.CPLSetConfigOption.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
    lib.CPLGetConfigOption.restype = ctypes.c_char_p
    lib.CPLGetConfigOption.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
    lib.CPLGetGlobalConfigOption.restype = ctypes.c_char_p
    lib.CPLGetGlobalConfigOption.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
    lib.VSISetPathSpecificOption.argtypes = [ctypes.c_char_p] * 3
    lib.VSIGetPathSpecificOption.restype = ctypes.c_char_p
    lib.VSIGetPathSpecificOption.argtypes = [ctypes.c_char_p] * 3
    lib.VSIStatExL.argtypes = [ctypes.c_char_p, ctypes.c_void_p, ctypes.c_int]
    # GDAL's HTTP client, for the fetch callback (``_http_fetch``) set in each GDAL of the process
    lib.CPLHTTPFetch.restype = ctypes.c_void_p
    lib.CPLHTTPFetch.argtypes = [ctypes.c_char_p, ctypes.c_void_p]
    lib.CPLHTTPDestroyResult.argtypes = [ctypes.c_void_p]
    lib.CPLPushErrorHandler.argtypes = [ctypes.c_void_p]
    lib.CPLCalloc.restype = ctypes.c_void_p
    lib.CPLCalloc.argtypes = [ctypes.c_size_t, ctypes.c_size_t]
    lib.CPLStrdup.restype = ctypes.c_void_p
    lib.CPLStrdup.argtypes = [ctypes.c_char_p]
    lib.CPLHTTPPushFetchCallback.argtypes = [_HTTP_CALLBACK_TYPE, ctypes.c_void_p]
    lib.CPLHTTPPushFetchCallback.restype = ctypes.c_int
    lib.CPLHTTPPopFetchCallback.restype = ctypes.c_int
    lib.CPLHTTPFetchEx.restype = ctypes.c_void_p
    lib.CPLHTTPFetchEx.argtypes = [ctypes.c_char_p] + [ctypes.c_void_p] * 5


# The libgdal of each GDAL binding that is not rasterio's (a PyPI pyogrio bundles its own GDAL; the env wheel's
# bindings share one), found once the binding is imported: the barrier's GDAL options are set there too.
_OTHER_LIBS: Dict[str, object] = {}


def _other_gdal_libs() -> list:
    primary = _gdal_lib()
    if primary is None:
        return []
    for module in ("pyogrio._ogr",):
        if module in _OTHER_LIBS or module.split(".")[0] not in sys.modules:
            continue
        try:
            mod = __import__(module, fromlist=["_"])
            lib = ctypes.CDLL(mod.__file__)
            same = ctypes.cast(lib.CPLSetConfigOption, ctypes.c_void_p).value == (
                ctypes.cast(primary.CPLSetConfigOption, ctypes.c_void_p).value
            )
            if not same:
                _bind_config_api(lib)
            _OTHER_LIBS[module] = None if same else lib
        except (
            Exception
        ):  # noqa: BLE001 - a binding GeoBrix cannot reach keeps its own GDAL's settings
            _OTHER_LIBS[module] = None
    return [lib for lib in _OTHER_LIBS.values() if lib is not None]


def state_now_mode() -> Optional[str]:
    return None if _STATE is None else _STATE.get("mode")


@functools.lru_cache(maxsize=1)
def _gdal_lib():
    """rasterio's libgdal through ctypes (its extension module resolves GDAL's C symbols), or None."""
    try:
        import rasterio._base

        lib = ctypes.CDLL(rasterio._base.__file__)
        lib.VSIFOpenL.restype = ctypes.c_void_p
        lib.VSIFOpenL.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
        lib.VSIFReadL.restype = ctypes.c_size_t
        lib.VSIFReadL.argtypes = [
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_size_t,
            ctypes.c_void_p,
        ]
        lib.VSIFCloseL.argtypes = [ctypes.c_void_p]
        _bind_config_api(lib)
        return lib
    except (
        Exception
    ) as exc:  # noqa: BLE001 - no rasterio, or a GDAL without these symbols: reads fail closed
        warnings.warn(
            f"GeoBrix cannot reach GDAL's C API through rasterio ({exc}): with remote paths off, every raster read is "
            f"refused. Fix: install the GeoBrix env wheel for the runtime, or, for data you trust, set {REMOTE_ENV}=true.",
            RuntimeWarning,
            stacklevel=2,
        )
        return None


_HTTP_CALLBACK_TYPE = ctypes.CFUNCTYPE(
    ctypes.c_void_p,
    ctypes.c_char_p,
    ctypes.c_void_p,
    ctypes.c_void_p,
    ctypes.c_void_p,
    ctypes.c_void_p,
    ctypes.c_void_p,
    ctypes.c_void_p,
)


class _HTTPResult(ctypes.Structure):
    """GDAL's CPLHTTPResult (cpl_http.h); a refusal sets ``nStatus`` (non-zero: failed) and ``pszErrBuf``."""

    _fields_ = [
        ("nStatus", ctypes.c_int),
        ("pszContentType", ctypes.c_void_p),
        ("pszErrBuf", ctypes.c_void_p),
        ("nDataLen", ctypes.c_int),
        ("nDataAlloc", ctypes.c_int),
        ("pabyData", ctypes.c_void_p),
        ("papszHeaders", ctypes.c_void_p),
        ("nMimePartCount", ctypes.c_int),
        ("pasMimePart", ctypes.c_void_p),
    ]


# The refused fetches of GDAL's HTTP client in this process, by URL (the tests read it).
REFUSED_FETCHES: list = []


_PROBE_URL = b"gbx-barrier-probe://on-top"


def _http_fetch(
    url, options, progress, progress_arg, write, write_arg, _user, lib=None
):
    """GDAL's HTTP client while the barrier is in force on this thread. A cloud credential request (``_credential_url``)
    made while GeoBrix itself signs a cloud request (``_signing``) is fetched, this callback stepping aside for it; any
    other request is refused with a failed result, which GDAL frees. The callback never returns NULL: GDAL would then
    make the request itself. ``lib`` is the GDAL the callback is pushed in (rasterio's when None).
    """
    lib = lib or _gdal_lib()
    text = ""
    try:
        if url == _PROBE_URL:
            _BARRIER.probed = True
        text = (url or b"").decode("utf-8", "replace")
        if url != _PROBE_URL and _BARRIER.signing and _credential_url(text):
            lib.CPLHTTPPopFetchCallback()
            try:
                result = lib.CPLHTTPFetchEx(
                    url, options, progress, progress_arg, write, write_arg
                )
            finally:
                lib.CPLHTTPPushFetchCallback(_callback_for(lib), None)
            if result:
                return result
    except (
        Exception
    ):  # noqa: BLE001 - a callback must not raise into GDAL: the request is refused below
        pass
    if url != _PROBE_URL and len(REFUSED_FETCHES) < 1000:
        REFUSED_FETCHES.append(text)
    ptr = lib.CPLCalloc(1, max(ctypes.sizeof(_HTTPResult), 256))
    res = _HTTPResult.from_address(ptr)
    res.nStatus = 1
    res.pszErrBuf = lib.CPLStrdup(
        f"GeoBrix refused this request: remote paths are off ({REMOTE_ENV})".encode()
    )
    return ptr


_HTTP_CALLBACK = _HTTP_CALLBACK_TYPE(_http_fetch)
# The callback of each other GDAL of the process (``_other_gdal_libs``): its result is allocated by that GDAL.
_OTHER_CALLBACKS: Dict[int, object] = {}


def _callback_for(lib):
    if lib is _gdal_lib():
        return _HTTP_CALLBACK
    if id(lib) not in _OTHER_CALLBACKS:
        _OTHER_CALLBACKS[id(lib)] = _HTTP_CALLBACK_TYPE(
            lambda *a, _lib=lib: _http_fetch(*a, lib=_lib)
        )
    return _OTHER_CALLBACKS[id(lib)]


class _Barrier(threading.local):
    """The scopes of the reads open on this thread (an id each), the config values the barrier replaced, whether the
    HTTP-client callback is pushed, and whether this thread holds a cloud allow list."""

    def __init__(self):
        self.scopes: Dict[int, Optional[frozenset]] = {}
        self.saved: Optional[Dict[str, Optional[str]]] = None
        self.next = 0
        self.pushed: Dict[int, int] = {}
        self.probed = False
        self.signing = False
        self.allow_list = False
        self.reads: list = []


_BARRIER = _Barrier()
_NON_CLOUD_LOCK = threading.Lock()
_NON_CLOUD_HOLDERS = 0


# The prefixes of the network file systems that are no allowed cloud store. While a cloud allow list is held, each gets
# a VSI plugin handler that refuses every name: GDAL picks the first registered prefix a name starts with, in sorted
# order, and "/vsicurl" sorts before "/vsicurl/" (it catches /vsicurl/, /vsicurl?, /vsicurl_streaming/ and an archive
# around them; verified on 3.12.2 and 3.13.3, NO_PROXY or not). Its callbacks are C functions (getenv of a name no
# variable has: NULL, no file; strcmp against a name no file has: non-zero, failed), so no Python runs in a GDAL
# thread. GDAL removes a plugin without freeing it, so it comes off only after the list has been idle a few seconds.
_REFUSING_PREFIXES = ("/vsicurl", "/vsioss", "/vsiswift", "/vsiwebhdfs", "/vsihdfs")
_REFUSE_IDLE_S = 5.0
_REFUSING = {
    "installed": False,
    "timer": None,
    "name": ctypes.create_string_buffer(b"\x01GBX_REFUSED_NO_SUCH_NAME"),
    "others": set(),
}


def _can_refuse(lib) -> bool:
    """Whether ``lib`` can take the refusing plugin and take it off again (GDAL 3.9 and later)."""
    return lib is not None and all(
        hasattr(lib, f) for f in ("VSIInstallPluginHandler", "VSIRemovePluginHandler")
    )


def _install_refusing(lib=None) -> bool:
    lib = lib or _gdal_lib()
    if not _can_refuse(lib):
        return False
    libc = ctypes.CDLL(None)
    lib.VSIAllocFilesystemPluginCallbacksStruct.restype = ctypes.c_void_p
    lib.VSIInstallPluginHandler.argtypes = [ctypes.c_char_p, ctypes.c_void_p]
    lib.VSIFreeFilesystemPluginCallbacksStruct.argtypes = [ctypes.c_void_p]
    cb = lib.VSIAllocFilesystemPluginCallbacksStruct()
    slots = (ctypes.c_void_p * 21).from_address(cb)
    slots[0] = ctypes.addressof(_REFUSING["name"])  # pUserData
    for k in (
        1,
        2,
        3,
        4,
        5,
    ):  # stat, unlink, rename, mkdir, rmdir: strcmp, non-zero (failed)
        slots[k] = ctypes.cast(libc.strcmp, ctypes.c_void_p).value
    for k in (6, 7, 20):  # read_dir, open, sibling_files: getenv, NULL (none)
        slots[k] = ctypes.cast(libc.getenv, ctypes.c_void_p).value
    for prefix in _REFUSING_PREFIXES:
        lib.VSIInstallPluginHandler(prefix.encode(), cb)  # GDAL copies the struct
    lib.VSIFreeFilesystemPluginCallbacksStruct(cb)
    return True


def _remove_refusing_if_idle() -> None:
    with _NON_CLOUD_LOCK:
        _REFUSING["timer"] = None
        if _NON_CLOUD_HOLDERS > 0 or not _REFUSING["installed"]:
            return
        lib = _gdal_lib()
        for one in [
            lib,
            *[o for o in _other_gdal_libs() if id(o) in _REFUSING["others"]],
        ]:
            one.VSIRemovePluginHandler.argtypes = [ctypes.c_char_p]
            for prefix in _REFUSING_PREFIXES:
                one.VSIRemovePluginHandler(prefix.encode())
        _REFUSING["installed"] = False
        _REFUSING["others"] = set()


def _refuse_in_others_locked() -> None:
    """The refusing plugin, in force in rasterio's GDAL, put in each other GDAL of the process too (a pyogrio on a GDAL
    of its own): ``_NON_CLOUD_LOCK`` held."""
    if not _REFUSING["installed"]:
        return
    for one in _other_gdal_libs():
        if id(one) not in _REFUSING["others"] and _install_refusing(one):
            _REFUSING["others"].add(id(one))


def _refuse_in_others() -> None:
    with _NON_CLOUD_LOCK:
        _refuse_in_others_locked()


def _lift_refusing() -> None:
    """A read that may reach any location (remote paths allowed) takes the refusing plugin off at once when no thread
    holds a cloud allow list: the idle delay is only for reads that would put it back.
    """
    if not _REFUSING["installed"]:
        return
    with _NON_CLOUD_LOCK:
        if _REFUSING["timer"] is not None:
            _REFUSING["timer"].cancel()
            _REFUSING["timer"] = None
    _remove_refusing_if_idle()


def _non_cloud_proxy(on: bool) -> None:
    """One more (or one fewer) thread holding a cloud allow list. While any does, the non-cloud network file systems
    refuse every name (the refusing plugin, process-wide), or, on a GDAL without plugin removal (before 3.9), get a
    closed proxy (path-specific options, which NO_PROXY can exempt)."""
    global _NON_CLOUD_HOLDERS
    lib = _gdal_lib()
    with _NON_CLOUD_LOCK:
        before = _NON_CLOUD_HOLDERS
        _NON_CLOUD_HOLDERS += 1 if on else -1
        if lib is None or (before > 0) == (_NON_CLOUD_HOLDERS > 0):
            return
        if _NON_CLOUD_HOLDERS > 0:
            if _REFUSING["timer"] is not None:
                _REFUSING["timer"].cancel()
                _REFUSING["timer"] = None
            if not _REFUSING["installed"]:
                _REFUSING["installed"] = _install_refusing()
            _refuse_in_others_locked()
        elif _REFUSING["installed"]:
            timer = threading.Timer(_REFUSE_IDLE_S, _remove_refusing_if_idle)
            timer.daemon = True
            _REFUSING["timer"] = timer
            timer.start()
        if not _REFUSING["installed"]:
            value = _DEAD_PROXY.encode() if _NON_CLOUD_HOLDERS > 0 else None
            for prefix in _NON_CLOUD_PREFIXES:
                for key in (b"GDAL_HTTP_PROXY", b"GDAL_HTTPS_PROXY"):
                    lib.VSISetPathSpecificOption(prefix.encode(), key, value)


# ---------------------------------------------------------------------------------------------------------------------
# The process-wide part of the barrier, for the GDAL threads that do not get a thread's config, and the cloud stores'
# endpoints
# ---------------------------------------------------------------------------------------------------------------------
# Every read with remote paths off that is open in the process, by grant: its scope (the cloud keys it names).
_PROC_LOCK = threading.Lock()
_PROC_GRANTS: Dict[int, frozenset] = {}
_PROC_NEXT = [0]
# The floor: GDAL hands a thread's own config to most of its worker threads, not to all (GDAL 3.13's Zarr driver reads
# a kerchunk reference's chunks on threads of its own, verified). While any read with remote paths off is open, the
# process-wide CPL_VSIL_CURL_ALLOWED_EXTENSIONS lists only the objects the open reads name (a token no name ends with
# when they name none), so such a thread is refused too. A thread's own value (every GeoBrix read sets one) comes
# first. ``value`` is what GeoBrix set (None: not set); ``saved`` the process value it replaced, per GDAL.
_FLOOR: Dict = {"value": None, "saved": {}}
# The stores whose host GDAL builds from the bucket (S3 puts it in the host name) or whose bucket any name can pick: an
# object of another bucket is reached only through a bucket an open read names. While any open read names a cloud
# object, an unlisted bucket's endpoint is a port no server can listen on (path style, so the bucket is never part of
# the host), and each listed bucket gets the endpoint it had (path-specific options: GDAL takes the longest prefix).
_DEAD_ENDPOINT = {
    "AWS_S3_ENDPOINT": "127.0.0.1:0",
    "AWS_VIRTUAL_HOSTING": "OFF",
    "CPL_GS_ENDPOINT": "http://127.0.0.1:0/",
}
_STORE_DEFAULT = {
    "AWS_S3_ENDPOINT": "s3.amazonaws.com",
    "AWS_VIRTUAL_HOSTING": "TRUE",
    "CPL_GS_ENDPOINT": "https://storage.googleapis.com/",
}
_STORE_ROOTS = {
    "vsis3": (
        ("/vsis3/", "/vsis3_streaming/"),
        ("AWS_S3_ENDPOINT", "AWS_VIRTUAL_HOSTING"),
    ),
    "vsigs": (("/vsigs/", "/vsigs_streaming/"), ("CPL_GS_ENDPOINT",)),
}
# What GeoBrix set: each root's own value before (None: it had none), and each listed bucket's pinned keys.
_PINS: Dict = {"roots": None, "buckets": {}}


def _proc_add(scope: frozenset) -> int:
    with _PROC_LOCK:
        clash = _pin_clash(scope)
        if clash is not None:
            raise RemotePathError(
                f"GeoBrix does not open a read of the cloud-store bucket {clash} with other GDAL settings than a read "
                "of that bucket open on another thread: GDAL takes a bucket's endpoint from one process-wide setting "
                "while a read names it, so this read's requests would go to the other read's endpoint. Fix: read them "
                "one after the other, or give the threads the same AWS_S3_ENDPOINT, AWS_VIRTUAL_HOSTING and "
                f"CPL_GS_ENDPOINT, or, for data you trust, set {REMOTE_ENV}=true in the driver's environment before "
                "register()"
            )
        _PROC_NEXT[0] += 1
        gid = _PROC_NEXT[0]
        _PROC_GRANTS[gid] = scope
        _process_update()
    return gid


def _proc_remove(gid: Optional[int]) -> None:
    if gid is None:
        return
    with _PROC_LOCK:
        if _PROC_GRANTS.pop(gid, None) is not None:
            _process_update()


def _store_buckets(keys) -> set:
    """``(store, bucket, listed)`` of each S3 or GCS bucket ``keys`` names; ``listed`` when a key is a folder
    (``.../``), which GDAL lists through the bucket's own name, with no ``/`` after it.
    """
    out, listed = set(), set()
    for k in keys:
        parts = k.split("/", 2)
        if len(parts) >= 2 and parts[1]:
            store = parts[0].lower().replace("_streaming", "")
            if store in _STORE_ROOTS:
                out.add((store, parts[1]))
                if k.endswith("/"):
                    listed.add((store, parts[1]))
    return {(st, b, (st, b) in listed) for st, b in out}


def _process_update() -> None:
    """Put the floor and the bucket pins in line with the open reads (``_PROC_LOCK`` held), in every GDAL."""
    lib = _gdal_lib()
    if lib is None:
        return
    libs = [lib, *_other_gdal_libs()]
    union = frozenset().union(*_PROC_GRANTS.values()) if _PROC_GRANTS else frozenset()
    if not _PROC_GRANTS:
        value = None
    elif union:
        value = _allow_tokens(union)
    else:
        value = _BARRIER_NAME.encode()
    key = _ALLOW_KEY.encode()
    for one in libs:
        saved = _FLOOR["saved"]
        if value is not None and id(one) not in saved:
            saved[id(one)] = one.CPLGetGlobalConfigOption(key, None)
        if value is None:
            if id(one) in saved:
                one.CPLSetConfigOption(key, saved.pop(id(one)))
        elif _FLOOR["value"] != value or id(one) not in _FLOOR.get("libs", ()):
            one.CPLSetConfigOption(key, value)
    _FLOOR["value"] = value
    _FLOOR["libs"] = {id(one) for one in libs} if value is not None else set()
    _pin_buckets(libs, _store_buckets(union))


def _set_option(libs, prefix: str, key: str, value) -> None:
    for one in libs:
        one.VSISetPathSpecificOption(prefix.encode(), key.encode(), value)


def _pin_new_libs(libs) -> None:
    """A GDAL found since the pins were set (a pyogrio imported meanwhile) gets them too."""
    pins = _PINS
    for one in [o for o in libs[1:] if id(o) not in pins.get("libs", ())]:
        for root, k in pins["roots"]:
            _set_option([one], root, k, _DEAD_ENDPOINT[k].encode())
        for (root, bucket, listed), keys in pins["buckets"].items():
            prefix = _pin_prefix(root, bucket, listed)
            for k in keys:
                value = libs[0].VSIGetPathSpecificOption(
                    prefix.encode(), k.encode(), None
                )
                _set_option([one], prefix, k, value)
            if listed:
                _set_neighbours([one], root, bucket, True)


def _close_roots(libs) -> dict:
    """Each store root's closed endpoint, and the caller's own path-specific value before it (None: it had none)."""
    roots = {}
    for roots_of, keys in _STORE_ROOTS.values():
        for root in roots_of:
            for k in keys:
                own = libs[0].VSIGetPathSpecificOption(root.encode(), k.encode(), None)
                conf = libs[0].CPLGetConfigOption(k.encode(), None)
                roots[(root, k)] = own if own != conf else None
                _set_option(libs, root, k, _DEAD_ENDPOINT[k].encode())
    return roots


def _pin_value(lib, root: str, key: str) -> bytes:
    """The value ``key`` has for a bucket under ``root`` on this thread, GeoBrix's closed root aside: the caller's own
    root value, else this thread's config, else GDAL's default."""
    return (
        _PINS["roots"][(root, key)]
        or lib.CPLGetConfigOption(key.encode(), None)
        or _STORE_DEFAULT[key].encode()
    )


def _pin_prefix(root: str, bucket: str, listed: bool) -> str:
    """The path-specific prefix of a bucket's pin: ``<root><bucket>/`` for its objects; ``<root><bucket>`` for the
    listing of a folder in it (that prefix also starts other buckets' names, so it is pinned by path, below).
    """
    return f"{root}{bucket}" if listed else f"{root}{bucket}/"


def _pin_clash(scope) -> Optional[str]:
    """The bucket of ``scope`` that is pinned already with a value other than this thread's own, else None (GDAL
    reads a path-specific value before any thread's config, so a second endpoint for one bucket cannot coexist).
    """
    lib = _gdal_lib()
    if lib is None or _PINS["roots"] is None:
        return None
    for store, bucket, _ in sorted(_store_buckets(scope)):
        for root in _STORE_ROOTS[store][0]:
            for k in _PINS["buckets"].get((root, bucket, False), ()):
                pinned = lib.VSIGetPathSpecificOption(
                    f"{root}{bucket}/".encode(), k.encode(), None
                )
                if pinned != _pin_value(lib, root, k):
                    return f"{bucket!r} ({k})"
    return None


def _pin_one(libs, root: str, bucket: str, listed: bool) -> list:
    """Give ``bucket`` under ``root`` the endpoint it had (its keys GeoBrix set); a caller's own value stands. The
    listing pin goes by path, so no bucket whose name starts the same way can put a host in the URL.
    """
    prefix = _pin_prefix(root, bucket, listed)
    mine = []
    store = "vsis3" if root.startswith("/vsis3") else "vsigs"
    for k in _STORE_ROOTS[store][1]:
        got = libs[0].VSIGetPathSpecificOption(prefix.encode(), k.encode(), None)
        if got is not None and got.decode() != _DEAD_ENDPOINT[k]:
            continue  # the caller's own value for this bucket stands
        value = _pin_value(libs[0], root, k)
        if listed and k == "AWS_VIRTUAL_HOSTING":
            value = b"FALSE"
        _set_option(libs, prefix, k, value)
        mine.append(k)
    return mine


# Each byte that can follow a bucket's name in another bucket's (all but "/"): while a folder of the bucket is listed
# through ``<root><bucket>``, each ``<root><bucket><byte>`` gets the closed endpoint, so no other bucket shares the pin.
_NEXT_BYTES = tuple(bytes([c]) for c in range(1, 256) if c != ord("/"))


def _set_neighbours(libs, root: str, bucket: str, on: bool) -> None:
    store = "vsis3" if root.startswith("/vsis3") else "vsigs"
    base = f"{root}{bucket}".encode()
    for nxt in _NEXT_BYTES:
        for k in _STORE_ROOTS[store][1]:
            value = _DEAD_ENDPOINT[k].encode() if on else None
            for one in libs:
                one.VSISetPathSpecificOption(base + nxt, k.encode(), value)


def _pin_buckets(libs, buckets: set) -> None:
    """While ``buckets`` (the S3 and GCS buckets the open reads name) is not empty, every other bucket of those stores
    has a closed endpoint, by path; each of ``buckets`` keeps its own."""
    pins = _PINS
    if pins["roots"] is not None:
        _pin_new_libs(libs)
    pins["libs"] = {id(one) for one in libs}
    if buckets and pins["roots"] is None:
        pins["roots"] = _close_roots(libs)
    if pins["roots"] is None:
        return
    want = set()
    for store, bucket, listed in buckets:
        for root in _STORE_ROOTS[store][0]:
            want.add((root, bucket, False))
            if listed:
                want.add((root, bucket, True))
    for root, bucket, listed in [p for p in pins["buckets"] if p not in want]:
        for k in pins["buckets"].pop((root, bucket, listed)):
            _set_option(libs, _pin_prefix(root, bucket, listed), k, None)
        if listed:
            _set_neighbours(libs, root, bucket, False)
    for root, bucket, listed in [p for p in want if p not in pins["buckets"]]:
        pins["buckets"][(root, bucket, listed)] = _pin_one(libs, root, bucket, listed)
        if listed:
            _set_neighbours(libs, root, bucket, True)
    if not buckets:
        for (root, k), had in pins["roots"].items():
            _set_option(libs, root, k, had)
        pins["roots"] = None


def _callback_on_top(lib) -> bool:
    """Whether this thread's GDAL HTTP client reaches GeoBrix's callback: a fetch of a name no handler has goes to
    the top of the stack (a callback that passes it on lets it fall to the next), and curl refuses its scheme at once.
    """
    b = _BARRIER
    b.probed = False
    lib.CPLPushErrorHandler(ctypes.cast(lib.CPLQuietErrorHandler, ctypes.c_void_p))
    try:
        result = lib.CPLHTTPFetch(_PROBE_URL, None)
        if result:
            lib.CPLHTTPDestroyResult(result)
    finally:
        lib.CPLPopErrorHandler()
    return b.probed


def _place_callback(lib, active: bool) -> None:
    """GeoBrix's HTTP-client callback in ``lib`` (each GDAL of the process): reached first while ``active`` (pushed again
    if a caller's push or pop has hidden it), off once not."""
    b = _BARRIER
    n = b.pushed.get(id(lib), 0)
    if active:
        if not n or not _callback_on_top(lib):
            # two copies: a caller's block that ends with its own pop (LIFO) while a GeoBrix dataset is open takes one
            # of them, and the dataset's later reads still reach the other
            for _ in range(2):
                lib.CPLHTTPPushFetchCallback(_callback_for(lib), None)
                n += 1
    else:
        # GeoBrix's own pushes come off while they are on top; one under a caller's callback stays (it refuses, which
        # fails closed) until a later release finds it on top
        while n and _callback_on_top(lib):
            lib.CPLHTTPPopFetchCallback()
            n -= 1
    b.pushed[id(lib)] = n


def _apply_barrier() -> None:
    """Set GDAL's options for the reads open on this thread: none (as the caller had them) when one of them may reach
    any location; ``CLOSED`` when none names a cloud object; else the allow list of the objects they name. While any
    is in force, GeoBrix's HTTP-client callback is reached first (pushed again if a caller's push or pop has hidden
    it). Without GDAL's C API no read with remote paths off is let open."""
    b = _BARRIER
    scopes = list(b.scopes.values())
    active = bool(scopes) and not any(s is None for s in scopes)
    if any(s is None for s in scopes):
        _lift_refusing()
    keys = frozenset().union(*scopes) if active else frozenset()
    allow_list = active and bool(keys)
    lib = _gdal_lib()
    if lib is None:
        if active:
            raise DriverPolicyError(
                "GeoBrix cannot keep GDAL off the network here: GDAL's C API is not reachable through rasterio, "
                f"{REFUSED_PHRASE} with remote paths off. Fix: install the GeoBrix env wheel for the runtime, or, for "
                f"data you trust, set {REMOTE_ENV}=true in the driver's environment before register()"
            )
        return
    if allow_list != b.allow_list:
        _non_cloud_proxy(allow_list)
        b.allow_list = allow_list
    if allow_list:
        _refuse_in_others()  # a GDAL found since the plugin went in
    for one in (lib, *_other_gdal_libs()):
        _place_callback(one, active)
    if not active:
        if b.saved is not None:
            for key, value in b.saved.items():
                _config_set(key, value)
            b.saved = None
        return
    if b.saved is None:
        b.saved = {}
    if not keys:
        want = dict(CLOSED)
    else:
        from rasterio.env import get_gdal_config

        # (no readdir override: GeoBrix's per-file choice stands; a listing of a non-cloud file system is refused by
        # the refusing plugin, and one of a store's folder by the allow list, which names objects, not folders)
        want = {_ALLOW_KEY: _allow_tokens(keys)}
        # a store's own endpoint (no custom one set) is reached over HTTPS only: credentials never go in clear
        if not get_gdal_config("AWS_S3_ENDPOINT", normalize=False):
            want["AWS_HTTPS"] = "YES"
        if not get_gdal_config("CPL_AZURE_ENDPOINT", normalize=False):
            want["CPL_AZURE_USE_HTTPS"] = "YES"
    # only the keys this state sets are touched: each is saved the first time, and given back when no longer set
    # (a caller's own value of any other key, GeoBrix's readdir choice among them, is left as it is)
    for key in list(b.saved):
        if key not in want:
            _config_set(key, b.saved.pop(key))
    for key, value in want.items():
        if key not in b.saved:
            b.saved[key] = _config_get(key)
        _config_set(key, value)


@contextlib.contextmanager
def _signing():
    """The block is GeoBrix's own request to a cloud store (no driver reads a file in it): GDAL's HTTP client may fetch
    the store's credentials meanwhile (``_http_fetch``)."""
    b = _BARRIER
    was = b.signing
    b.signing = True
    try:
        yield
    finally:
        b.signing = was


# When each cloud store (``<handler>/<bucket>``) last had GeoBrix sign a request: credentials expire, and GDAL fetches
# new ones at its next request, which must be one of GeoBrix's own (``_signing``), not a driver's.
_WARMED: Dict[tuple, float] = {}
_WARM_EVERY_S = 30.0


def _warm_credentials(keys) -> None:
    """Before a read of cloud objects, GeoBrix signs one request to each store the read names, at most every
    ``_WARM_EVERY_S`` seconds: a stat of a name no object has, so it reaches the store (a stat GDAL holds in its cache
    makes no request). GDAL fetches or renews the store's credentials then, and the read's own requests find them.
    Each GDAL of the process (a pyogrio on a GDAL of its own) holds credentials of its own, so each signs.
    """
    lib = _gdal_lib()
    if lib is None or not keys:
        return
    now = time.monotonic()
    for one in (lib, *_other_gdal_libs()):
        for store in sorted({"/".join(k.split("/", 2)[:2]) for k in keys}):
            if now - _WARMED.get((id(one), store), float("-inf")) < _WARM_EVERY_S:
                continue
            _WARMED[(id(one), store)] = now
            probe = f"{store}/gbx-credential-check-{uuid.uuid4().hex}.probe"
            release = _grant(frozenset(keys) | {probe}, inherit=True)
            try:
                with _signing():
                    buf = ctypes.create_string_buffer(1024)  # over any VSIStatBufL
                    one.VSIStatExL(("/" + probe).encode(), buf, 0)
            finally:
                release()


def _inherits(scope: Optional[frozenset]) -> Optional[str]:
    """Why a read with ``scope`` would run under another read's barrier on this thread (the options are the thread's,
    not a dataset's), else None. A read of local files only while one of cloud objects is open would be let reach those
    objects; a read with remote paths off while one with them on is open (or the reverse) would run with no barrier,
    or with one it does not need. Reads of cloud objects open together share their lists (each names only objects of
    an allowed store, and every other network file system refuses all names meanwhile), and so do the files of one
    declared read (``network_scope``)."""
    others = [s for s in _BARRIER.scopes.values()]
    if not others:
        return None
    if scope is None:
        return (
            "a read with remote paths allowed, while one with them off is open on this thread"
            if any(s is not None for s in others)
            else None
        )
    if any(s is None for s in others):
        return "a read with remote paths off, while one with them allowed is open on this thread"
    keys = frozenset().union(*others)
    if keys and not scope:
        return "a read of local files, while a read of cloud-store objects is open on this thread"
    return None


def _grant(scope: Optional[frozenset], inherit: bool = False):
    """Put the barrier for ``scope`` (None: any location; a set of cloud keys, empty for local files only) in force on
    this thread until the returned release is called (once; a second call does nothing). ``inherit``: GeoBrix's own
    open that names no file of data (tile bytes, its own scratch file, its check of a file), which may run under the
    barrier of the read it serves. Otherwise a read that would borrow another read's barrier (``_inherits``) is
    refused."""
    b = _BARRIER
    if not inherit:
        why = _inherits(scope)
        if why is not None:
            raise RemotePathError(
                f"GeoBrix does not open {why}: GDAL's network settings are the thread's, so it would run under the "
                "other read's. Fix: read the local files and the cloud-store objects in separate calls, or, for data "
                f"you trust, set {REMOTE_ENV}=true in the driver's environment before register()"
            )
    b.next += 1
    token = b.next
    # the owner's own table: a release on another thread (a dataset closed there) must change this thread's, not its
    scopes = b.scopes
    scopes[token] = scope
    gid = None
    try:
        if scope is not None and _gdal_lib() is not None:
            gid = _proc_add(scope)
        _apply_barrier()
    except BaseException:
        scopes.pop(token, None)
        _proc_remove(gid)
        raise
    owner = threading.get_ident()

    def release() -> None:
        if scopes.pop(token, "gone") == "gone":
            return
        try:
            if threading.get_ident() == owner:
                _apply_barrier()
            # else: a dataset closed on another thread: only the owner can change its thread's options, so they stay
            # until the owner's next grant or release; the process-wide part follows the release at once
        finally:
            _proc_remove(gid)

    return release


@contextlib.contextmanager
def no_network():
    """The block runs with every GDAL request refused (``CLOSED``) unless remote paths are allowed here
    (``remote_paths_allowed``)."""
    release = _grant(None if remote_paths_allowed() else frozenset())
    try:
        yield
    finally:
        release()


@contextlib.contextmanager
def network_scope(*paths):
    """The block runs under the barrier for a read of ``paths`` (each judged by ``read_scope``: a remote one or a VRT
    the walk refuses raises first)."""
    scopes = [read_scope(p) for p in paths if p is not None]
    if any(s is not None and not s for s in scopes) and any(s for s in scopes):
        raise RemotePathError(
            "GeoBrix does not read local files and cloud-store objects in one call: GDAL's network settings are the "
            "call's, so the local files would be read under the cloud objects' allow list. Fix: read them in separate "
            f"calls, or, for data you trust, set {REMOTE_ENV}=true in the driver's environment before register()"
        )
    scope = _union_scope(scopes)
    release = _grant(scope)
    try:
        _warm_credentials(scope)
        yield
    finally:
        release()


def _union_scope(scopes) -> Optional[frozenset]:
    out: set = set()
    for s in scopes:
        if s is None:
            return None
        out |= s
    return _allow_scope(out)


# Datasets GeoBrix opened (``open_data``): the release of the barrier each holds while open, and its scope.
_DS_GRANTS: Dict[int, object] = {}
_DS_SCOPES: Dict[int, Optional[frozenset]] = {}


def _hold_for(ds, release, scope) -> None:
    env = getattr(ds, "_env", None)
    if env is None:  # no close hook to hang it on: the barrier covered the open only
        release()
        return
    _DS_GRANTS[id(ds)] = release
    _DS_SCOPES[id(ds)] = scope

    def done():
        _DS_GRANTS.pop(id(ds), None)
        _DS_SCOPES.pop(id(ds), None)
        release()

    env.callback(done)


def detach_barrier(ds) -> None:
    """Release now the barrier ``open_data`` holds for ``ds`` while it is open: for a dataset kept open past one read
    (a held source), whose every use runs in ``dataset_barrier`` instead."""
    release = _DS_GRANTS.pop(id(ds), None)
    if release is not None:
        release()


@contextlib.contextmanager
def dataset_barrier(ds):
    """The block runs under the barrier ``ds`` was opened with (its scope, judged at the open); a dataset GeoBrix did
    not open runs with every request refused."""
    scope = _DS_SCOPES.get(id(ds), frozenset())
    release = _grant(scope)
    try:
        _warm_credentials(scope)
        yield
    finally:
        release()


# ---------------------------------------------------------------------------------------------------------------------
# What a read names: a VRT, found by its content, and every file its tree names
# ---------------------------------------------------------------------------------------------------------------------
_VRT_MARK = b"<vrtdataset"
_VRT_MAX_DEPTH = 8
# a VRT file over this size, a tree of more elements, or XML nested deeper is refused (a crafted file costs the check
# time and memory; mint_vrt writes about 500 bytes a member, so the size is over 100 000 members)
VRT_MAX_BYTES = 64 << 20
_VRT_MAX_ELEMENTS = 4_000_000
_VRT_MAX_NESTING = 256
_VRT_DATASETS = {"", "vrtwarpeddataset"}
# a raw band (its file's bytes read as pixels) is left to the driver policy, which refuses it with its own reason
# (GDAL_VRT_ENABLE_RAWRASTERBAND=NO); its SourceFilename is judged like any other
_VRT_BANDS = {
    "",
    "vrtsourcedrasterband",
    "vrtwarpedrasterband",
    "vrtderivedrasterband",
    "vrtrawrasterband",
}
_VRT_REFERENCES = frozenset({"sourcefilename", "sourcedataset"})
_TREE_CACHE: "collections.OrderedDict" = collections.OrderedDict()
_HEAD_CACHE: "collections.OrderedDict" = collections.OrderedDict()
_CACHE_MAX = 512
# heads are a few bytes each (to the first NUL): a mosaic of 11 000 tiles is held whole
_HEAD_CACHE_MAX = 32768


_CACHE_LOCK = threading.Lock()


def _cache_put(cache, key, value) -> None:
    limit = _HEAD_CACHE_MAX if cache is _HEAD_CACHE else _CACHE_MAX
    with _CACHE_LOCK:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > limit:
            cache.popitem(last=False)


def _identity(path: str):
    """A file's size, modification and change times (no inode: a Volume's FUSE numbers them anew once its cache lets a
    name go, so an unchanged file would look replaced; a file written anew still gets a new change time).
    """
    try:
        st = os.stat(path)
    except (OSError, ValueError):
        return None
    return st.st_size, st.st_mtime_ns, st.st_ctime_ns


def head_is_vrt(head: bytes) -> bool:
    """Whether bytes are a VRT's as GDAL's VRT driver tells: its Identify finds ``<VRTDataset`` with ``strstr`` in the
    header GDAL read, so anywhere before the first NUL byte, whatever comes first (``GIF89a<VRTDataset...`` is opened as
    a VRT, verified). Read without case, which finds more, never less."""
    return bool(head) and _VRT_MARK in head.split(b"\0", 1)[0].lower()


# A kerchunk reference (JSON, version 0 or 1) names a file, an offset and a length for each chunk of a Zarr array, and
# GDAL's Zarr driver opens it (``.json`` named, verified on 3.12.2 and 3.13.3). The walk reads one found by its content,
# whatever its name: a JSON object whose text holds one of these keys.
_REFERENCE_MARKS = (b'"refs"', b'.zarray"', b'.zgroup"', b'zarr.json"')


def head_is_reference(head: bytes) -> bool:
    """Whether bytes may be a kerchunk JSON reference: a JSON object holding a Zarr key or ``refs`` (more than GDAL
    finds, never less)."""
    text = head.split(b"\0", 1)[0]
    start = text[3:] if text.startswith(b"\xef\xbb\xbf") else text
    return start.lstrip()[:1] == b"{" and any(m in text for m in _REFERENCE_MARKS)


def _parquet_reference(local: str) -> bool:
    """Whether the folder ``local`` is a kerchunk Parquet reference (its ``.zmetadata`` gives a ``record_size``)."""
    try:
        with open(os.path.join(local, ".zmetadata"), "rb") as fh:
            return b'"record_size"' in fh.read(1 << 20)
    except OSError:
        return False


_ZARR_NAME = re.compile(r'^\s*zarr:"([^"]+)"', re.IGNORECASE)


def _gdal_spelling(text: str) -> str:
    """``text`` as rasterio hands it to GDAL (``s3://b/k`` is ``/vsis3/b/k``)."""
    try:
        from rasterio._path import _parse_path

        return _parse_path(text).as_vsi()
    except (
        Exception
    ):  # noqa: BLE001 - a name rasterio cannot parse goes to GDAL as written
        return text


def _local_name(name: str) -> Optional[str]:
    """The local (or FUSE) path ``name`` is, not checked on disk; None for a /vsi name or a URL."""
    if name.lower().startswith("/vsi") or "://" in name:
        return None
    from databricks.labs.gbx.core._paths import to_local_path

    return to_local_path(name)


def _vsi_bytes(name: str, limit: int, keys: frozenset) -> Optional[bytes]:
    """Up to ``limit`` bytes of the GDAL file ``name`` (an archive member, a cloud object), read through rasterio's GDAL
    with the barrier allowing ``keys`` only; None where GDAL cannot read it."""
    lib = _gdal_lib()
    if lib is None:
        return None
    release = _grant(keys, inherit=True)
    signing = _signing() if cloud_keys(name) else contextlib.nullcontext()
    try:
        signing.__enter__()
        fh = lib.VSIFOpenL(name.encode("utf-8"), b"rb")
        if not fh:
            return None
        try:
            chunks, total = [], 0
            while total < limit:
                want = min(1 << 20, limit - total)
                buf = ctypes.create_string_buffer(want)
                got = lib.VSIFReadL(buf, 1, want, fh)
                if got <= 0:
                    break
                chunks.append(buf.raw[:got])
                total += got
                if got < want:
                    break
            return b"".join(chunks)
        finally:
            lib.VSIFCloseL(fh)
    finally:
        signing.__exit__(None, None, None)
        release()


def _head_of(name: str, keys: frozenset, deps: Optional[list] = None) -> bytes:
    """The first 4096 bytes of ``name`` (b"" when it is no readable file); a local file's is cached per identity, which
    ``deps`` records."""
    local = _local_name(name)
    if local is None:
        return _vsi_bytes(name, 65536, keys) or b""
    ident = _identity(local)
    if deps is not None:
        deps.append((local, ident))
    if ident is None:
        return b""
    key = (local, ident)
    if key in _HEAD_CACHE:
        return _HEAD_CACHE[key]
    head = _read_head(local)
    _cache_put(_HEAD_CACHE, key, head)
    return head


def _read_head(local: str) -> bytes:
    """A local file's bytes up to and with its first NUL byte (all GDAL's VRT and Zarr tests read), b"" for a folder or
    a file gone since its stat."""
    try:
        with open(local, "rb") as fh:
            head = _head_to_nul(fh)
    except OSError:
        return b""
    nul = head.find(b"\0")
    return head if nul < 0 else head[: nul + 1]


# How many local files the walk reads at once (each is a stat and a read of its first bytes: tens of ms on a Volume's
# FUSE, where a mosaic of 11 000 tiles read one by one took minutes).
_HEAD_WORKERS = 32


def _heads(locals_: list) -> dict:
    """``{local: (identity, head)}`` for each local file, read on a bounded pool (one by one below 16 files); a head
    held for the same identity is not read again."""

    def one(local):
        ident = _identity(local)
        if ident is None:
            return local, (None, b"")
        held = _HEAD_CACHE.get((local, ident))
        return local, (ident, held if held is not None else _read_head(local))

    if len(locals_) < 16:
        out = dict(map(one, locals_))
    else:
        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(max_workers=min(_HEAD_WORKERS, len(locals_))) as pool:
            out = dict(pool.map(one, locals_))
    for local, (ident, head) in out.items():
        if ident is not None:
            _cache_put(_HEAD_CACHE, (local, ident), head)
    return out


# How far a file is read for GDAL's VRT test when it has no NUL byte: GDAL's header is 1024 bytes, more where a driver
# asked for more; past this the file is refused as a VRT GeoBrix cannot place (``_Walk.file``).
_HEAD_SCAN_MAX = 1 << 20


def _head_to_nul(fh) -> bytes:
    """The file's bytes up to its first NUL byte (binary formats have one early), up to ``_HEAD_SCAN_MAX``."""
    out = b""
    while len(out) < _HEAD_SCAN_MAX:
        chunk = fh.read(4096 if not out else 65536)
        if not chunk:
            break
        out += chunk
        if b"\0" in chunk:
            break
    return out


def is_vrt(path) -> bool:
    """Whether ``path`` is a VRT by its content (its first bytes), whatever its name: a cloud-store object is read for
    it too."""
    text = _gdal_spelling(os.fspath(path))
    if text.lstrip()[:11].lower() == "<vrtdataset":
        return True
    return head_is_vrt(_head_of(text, frozenset(cloud_keys(text))))


def _walked(path) -> bool:
    """Whether the walk reads ``path`` (``check_vrt_tree``): a VRT or a kerchunk reference by its content, or a
    folder that is a kerchunk Parquet reference."""
    text = _gdal_spelling(os.fspath(path))
    if text.lstrip()[:11].lower() == "<vrtdataset":
        return True
    head = _head_of(text, frozenset(cloud_keys(text)))
    if head_is_vrt(head) or head_is_reference(head):
        return True
    local = None if head else _local_name(text)
    return bool(local) and os.path.isdir(local) and _parquet_reference(local)


class VrtRefused(ValueError):
    """A VRT the walk refuses (its kind, its size, XML it cannot check, nesting): the message has a ``Fix:``."""


def _vrt_refusal(path: str, why: str) -> VrtRefused:
    return VrtRefused(f"raster_gbx: the VRT {path!r} {why}")


def _relative(base: str, ref: str) -> str:
    """``ref`` relative to the folder ``base``, as GDAL joins them (a /vsi folder by its text)."""
    if base.lower().startswith("/vsi"):
        return base.rstrip("/") + "/" + ref
    # the operating system follows a symlinked folder before "..": so does realpath, not a lexical normpath
    return os.path.realpath(os.path.join(base, ref))


def _is_absolute(ref: str) -> bool:
    return ref.startswith(("/", "\\")) or bool(re.match(r"^[A-Za-z]:[\\/]", ref))


# Over this many files named by one VRT (a mosaic of thousands of tiles), the walk does not read the first bytes of the
# ones named like a raster: a stat and a read each is tens of ms on a Volume's FUSE, which serves about 70 a second per
# node (measured), so 11 000 tiles took minutes. Those local files are enforced by the network barrier alone: one that
# is a VRT or a kerchunk reference after all is opened by GDAL unchecked, with no request but what the read's list
# allows. Any other name (a .vrt, a .json, no extension), and every cloud object, is read whatever the count.
LEAF_CHECK_ENV = "GBX_VRT_LEAF_CHECK_MAX"
_LEAF_CHECK_DEFAULT = 512
_RASTER_NAME = re.compile(r"\.(?:tif|tiff|cog|jp2|img)$", re.IGNORECASE)
_LOG = logging.getLogger(__name__)


def leaf_check_max() -> int:
    """How many files one VRT may name before those named like a raster are not read (``GBX_VRT_LEAF_CHECK_MAX``,
    default 512)."""
    raw = os.environ.get(LEAF_CHECK_ENV, "").strip()
    try:
        return max(0, int(raw)) if raw else _LEAF_CHECK_DEFAULT
    except ValueError:
        return _LEAF_CHECK_DEFAULT


class _Walk:
    """One walk of a VRT tree: the cloud keys it names, the files seen, the elements counted, and the identity of each
    local file it read (``deps``: a cached walk is reused only while every one is unchanged); ``remote`` is set when it
    read a file it cannot stat (a cloud object, an archive member), whose walk is not cached.
    """

    def __init__(self, top: str):
        self.top = top
        self.keys: set = set()
        self.seen: set = set()
        self.elements = 0
        self.deps: list = []  # the files parsed (each VRT, a folder)
        self.leaf_deps: list = []  # the files whose first bytes were read only
        self.remote = False
        self._heads: dict = (
            {}
        )  # local -> (identity, head), read ahead for a file's references (``_follow_all``)
        self._real: dict = {}  # folder -> its real path, for this walk
        self._noted: set = set()
        self._folders: set = set()

    def join(self, base: str, ref: str) -> str:
        """``_relative``, with each folder's real path resolved once per walk (a mosaic names thousands of files in a
        few folders: realpath stats every part of the path)."""
        if base.lower().startswith("/vsi"):
            return _relative(base, ref)
        joined = os.path.join(base, ref)
        folder, leaf = os.path.split(joined)
        if leaf in ("", ".", ".."):
            return os.path.realpath(joined)
        if folder not in self._real:
            self._real[folder] = os.path.realpath(folder)
        return os.path.join(self._real[folder], leaf)

    def _bytes(self, name: str) -> Optional[bytes]:
        local = _local_name(name)
        if local is None:
            self.remote = True
            data = _vsi_bytes(name, VRT_MAX_BYTES + 1, frozenset(self.keys))
        else:
            self.deps.append((local, _identity(local)))
            try:
                with open(local, "rb") as fh:
                    data = fh.read(VRT_MAX_BYTES + 1)
            except OSError:
                return None  # gone since its head was read: GDAL finds no file either
        if data is not None and len(data) > VRT_MAX_BYTES:
            raise _vrt_refusal(
                name,
                f"is over {VRT_MAX_BYTES >> 20} MiB, more than GeoBrix checks for a VRT it reads. Fix: split the "
                f"mosaic (mint_vrt per region), or, for data you trust, set {REMOTE_ENV}=true in the driver's "
                "environment before register()",
            )
        return data

    def head(self, name: str) -> bytes:
        local = _local_name(name)
        if local is None:
            self.remote = True
        elif local in self._heads:
            ident, head = self._heads[local]
            if local not in self._noted:  # a file named many times is one dependency
                self._noted.add(local)
                self.leaf_deps.append((local, ident))
            return head
        return _head_of(name, frozenset(self.keys), self.leaf_deps)

    def file(self, name: str, depth: int) -> None:
        if name in self.seen:
            return
        self.seen.add(name)
        if depth > _VRT_MAX_DEPTH:
            raise _vrt_refusal(
                self.top,
                f"nests VRTs over {_VRT_MAX_DEPTH} deep. Fix: flatten the mosaic.",
            )
        local = _local_name(name)
        if local and os.path.isdir(local):
            zmeta = os.path.join(local, ".zmetadata")
            self.deps += [(local, _identity(local)), (zmeta, _identity(zmeta))]
            if _parquet_reference(local):
                raise _vrt_refusal(
                    name,
                    "is a kerchunk Parquet reference, whose references GeoBrix does not check. Fix: write a JSON "
                    f"reference (gbx_zarr_export), or, for data you trust, set {REMOTE_ENV}=true in the driver's "
                    "environment before register()",
                )
            return  # a folder (a Zarr store): GDAL reads its own files in it
        data = self._bytes(name)
        if data is None:
            if cloud_keys(name):
                raise self._unreadable(name)
            return  # a local file or archive member GDAL cannot read either
        if head_is_reference(data[:65536]) and not head_is_vrt(data[:65536]):
            if _local_name(name) is None:
                # GDAL loads a reference stored in a cloud store (or an archive) through a read its own network
                # settings refuse while remote paths are off (verified): refused here, with the way to read it
                raise _vrt_refusal(
                    name,
                    "is a kerchunk reference stored in a cloud store or an archive, which GDAL cannot load with "
                    "remote paths off. Fix: copy the reference to a Volume (its chunks may stay in the cloud store), "
                    f"or, for data you trust, set {REMOTE_ENV}=true in the driver's environment before register()",
                )
            self.reference(data, name)
            return
        if not _xml_root_at_start(data[:65536]).lower().startswith(_VRT_MARK):
            raise _vrt_refusal(
                name,
                "has bytes before its <VRTDataset> element (GDAL still opens it as a VRT), so GeoBrix does not check "
                "it. Fix: write it again with mint_vrt or gdalbuildvrt.",
            )
        local = _local_name(name)
        base = (
            os.path.dirname(os.path.realpath(local))
            if local
            else name.rsplit("/", 1)[0]
        )
        self.text(data, name, base, depth)

    def reference(self, data: bytes, name: str) -> None:
        """A kerchunk JSON reference: every chunk it names (``[path, offset, length]``) is judged as a VRT source is
        (the gate, the bucket rules), and the cloud objects among them join the read's allow list. Templates and
        generated references are refused (their names are not written out)."""
        what = f"raster_gbx: a reference in the kerchunk file {name}"
        try:
            doc = json.loads(data.decode("utf-8-sig"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise _vrt_refusal(
                name,
                f"is not JSON GeoBrix can check ({type(exc).__name__}), so the chunks it names are unknown. Fix: "
                "write it again with gbx_zarr_export.",
            ) from None
        if not isinstance(doc, dict):
            return
        if "templates" in doc or "gen" in doc:
            raise _vrt_refusal(
                name,
                "names its chunks through templates or generated references, which GeoBrix does not check. Fix: "
                f"write each reference in full (gbx_zarr_export), or, for data you trust, set {REMOTE_ENV}=true in "
                "the driver's environment before register()",
            )
        refs = doc.get("refs") if isinstance(doc.get("refs"), dict) else doc
        base = (
            os.path.dirname(os.path.realpath(_local_name(name)))
            if _local_name(name)
            else name.rsplit("/", 1)[0]
        )
        seen: set = set()
        for value in refs.values():
            if not (isinstance(value, list) and value and isinstance(value[0], str)):
                continue  # inline data
            target = value[0]
            if target in seen:
                continue
            seen.add(target)
            data_path(target, what)
            spelled = _gdal_spelling(target)
            _listable(spelled, what)
            self.keys |= cloud_keys(spelled)
            if not _is_absolute(spelled) and "://" not in target:
                self.keys |= cloud_keys(_relative(base, target))

    def _unreadable(self, name: str) -> VrtRefused:
        return _vrt_refusal(
            self.top,
            f"names the cloud-store object {name!r}, which GeoBrix could not read to check it. Fix: check that it "
            "exists and that this compute can read it.",
        )

    def text(self, data: bytes, name: str, base: str, depth: int) -> None:
        try:
            import defusedxml.ElementTree as _DET
        except ImportError as exc:  # a security check fails closed
            raise DriverPolicyError(
                f"raster_gbx: the VRT {name!r} cannot be checked: defusedxml is not installed ({exc}). Fix: install "
                "GeoBrix with its dependencies (defusedxml is one)."
            ) from None
        import io

        what = f"raster_gbx: a reference in the VRT {name}"
        stack: list = []
        pending: list = []
        try:
            for event, el in _DET.iterparse(io.BytesIO(data), events=("start", "end")):
                if event == "start":
                    stack.append(el)
                    self.elements += 1
                    if (
                        len(stack) > _VRT_MAX_NESTING
                        or self.elements > _VRT_MAX_ELEMENTS
                    ):
                        raise _vrt_refusal(
                            name,
                            f"is nested over {_VRT_MAX_NESTING} elements deep or holds over {_VRT_MAX_ELEMENTS} "
                            "elements, more than GeoBrix checks. Fix: split the mosaic (mint_vrt per region).",
                        )
                    continue
                stack.pop()
                pending += self.element(el, name, base, depth, what)
                el.clear()
                if stack:
                    # the element just ended is its parent's last child: memory stays bounded
                    del stack[-1][-1]
        except (VrtRefused, DriverPolicyError):
            raise
        except (
            Exception
        ) as exc:  # noqa: BLE001 - XML that GDAL's lenient parser may still read as a VRT, a DTD
            raise _vrt_refusal(
                name,
                f"is not XML GeoBrix can check ({type(exc).__name__}: {exc}), so its references are unknown. Fix: "
                "write it again with mint_vrt or gdalbuildvrt.",
            ) from None
        self._follow_all(pending, depth)

    def _follow_all(self, pending: list, depth: int) -> None:
        """Read the first bytes of every local file the references name at once (a bounded pool), then follow each in
        order: a VRT or a reference is walked, a cloud object GeoBrix could not read is refused. Over
        ``leaf_check_max()`` files, a file named like a raster (``_RASTER_NAME``) is not read: the network barrier is
        what holds for it (``_skip_raster_named``).
        """
        skip = self._skip_raster_named(pending)
        pending = [(t, i) for t, i in pending if t not in skip]
        todo = dict.fromkeys(
            local
            for target, _ in pending
            if target not in self.seen
            for local in [_local_name(target)]
            if local and local not in self._heads
        )
        # each folder of those files is checked at every use of the walk (a file deleted, renamed or written anew
        # there changes it), taken before the files are read; the files themselves are rechecked once a minute
        for folder in dict.fromkeys(os.path.dirname(local) for local in todo):
            if folder not in self._folders:
                self._folders.add(folder)
                self.deps.append((folder, _identity(folder)))
        self._heads.update(_heads(list(todo)))
        for target, i in pending:
            if target in self.seen:
                continue
            head = self.head(target)
            local = None if head else _local_name(target)
            if (
                head_is_vrt(head)
                or head_is_reference(head)
                or (local and os.path.isdir(local))
            ):
                self.file(target, depth + 1)
            elif not head and i == 0 and cloud_keys(target):
                # the cloud object GDAL opens, which GeoBrix could not read: never passed as an unchecked leaf
                raise self._unreadable(target)

    def _skip_raster_named(self, pending: list) -> set:
        targets = {t for t, _ in pending if t not in self.seen}
        limit = leaf_check_max()
        if len(targets) <= limit:
            return set()
        # local files only: a cloud object's first bytes are read whatever its name, so a cloud VRT named like a raster
        # never adds what the read's list allows by its references (the limit is for a Volume's FUSE, where tiles live)
        skip = {t for t in targets if _RASTER_NAME.search(t) and _local_name(t)}
        if skip:
            _LOG.warning(
                "%d leaves over the %d check limit: leaf contents are enforced by the network barrier, not pre-read "
                "(%s; %s sets the limit)",
                len(skip),
                limit,
                self.top,
                LEAF_CHECK_ENV,
            )
        return skip

    def element(self, el, name: str, base: str, depth: int, what: str) -> list:
        """Judge one element; return the references to follow, as ``(target, index)``."""
        tag = str(el.tag).rsplit("}", 1)[-1].lower()
        attrs = {str(k).lower(): v for k, v in el.attrib.items()}
        if len(attrs) != len(el.attrib):
            # GDAL reads the first of two names that differ only in case, a dict the last: refused, never guessed
            raise _vrt_refusal(
                name,
                f"has an element <{el.tag}> with two attributes of one name in another case ({sorted(el.attrib)}). "
                "Fix: write it again with mint_vrt or gdalbuildvrt.",
            )
        for value in (el.text, *attrs.values()):
            # any text naming a remote location is refused, a reference or not (a CRS given as a URL is fetched); a
            # location needs a ":" (a scheme) or "vsi" (a GDAL file system), so text with neither is skipped fast
            if value and (":" in value or "vsi" in value.lower()):
                data_path(value, what)
                if value.strip() != value:
                    data_path(value.strip(), what)
        kind = (attrs.get("subclass") or "").strip().lower()
        if tag == "vrtdataset" and kind not in _VRT_DATASETS:
            raise _vrt_refusal(
                name,
                f"is a {attrs.get('subclass')}, which GeoBrix does not read as one raster. Fix: read its sources, or "
                "make a plain mosaic with mint_vrt.",
            )
        if tag == "vrtrasterband" and kind not in _VRT_BANDS:
            raise VrtRefused(
                f"raster_gbx: a band of the VRT {name!r} is a {attrs.get('subclass')}, which GeoBrix does not read. "
                "Fix: make a plain mosaic with mint_vrt."
            )
        if tag not in _VRT_REFERENCES:
            return []
        raw = el.text or ""
        # the allow list takes the cloud objects the references name, not any text that mentions one
        _listable(raw, what)
        self.keys |= cloud_keys(raw)
        rel_text = re.match(r"\s*[+-]?\d+", attrs.get("relativetovrt", "0") or "")
        relative = bool(
            rel_text and int(rel_text.group(0)) != 0
        )  # GDAL reads it with atoi
        zarr = _ZARR_NAME.match(raw)
        follow = []
        for ref in dict.fromkeys(
            (raw, raw.strip(), *([zarr.group(1)] if zarr else []))
        ):
            if not ref:
                continue
            if _VRT_MARK in ref.lower().encode("utf-8", "replace"):
                # an inline VRT as the source's name: GDAL parses the text itself
                self.text(ref.encode("utf-8"), name, base, depth + 1)
                continue
            if _is_absolute(ref):
                targets = [ref]
            elif relative:
                targets = [self.join(base, ref)]
            else:
                # GDAL opens a relativeToVRT="0" relative name from the working directory (verified); the VRT's folder
                # is walked too
                targets = [self.join(os.getcwd(), ref), self.join(base, ref)]
            for i, target in enumerate(dict.fromkeys(targets)):
                data_path(target, what)
                _listable(target, what)
                # a cloud object the read could not list in full is refused before the walk reads its first bytes
                self.keys |= _allow_scope(cloud_keys(target))
                if target not in self.seen:
                    follow.append((target, i))
        return follow


def check_vrt_tree(path) -> frozenset:
    """Walk the VRT at ``path`` (found by content: ``is_vrt``) and every VRT it names, at any depth (by content too:
    a nested VRT named ``.dat``, inside a /vsizip/ or /vsitar/ archive, stored in a cloud store under any name, or
    written inline), with tags and attributes read without case, as GDAL reads them. Refused, with a ``Fix:``: any text
    or attribute that names a remote location (``RemotePathError``); a dataset or band subclass GeoBrix does not read; a
    file over ``VRT_MAX_BYTES``, XML nested too deep, too many elements, text GeoBrix cannot parse as XML, or a
    cloud-store object it names that GeoBrix cannot read (``VrtRefused``). A relative ``relativeToVRT="0"`` name is
    resolved from the working directory, as GDAL does, and from the VRT's folder. Returns the
    ``<handler>/<bucket>/<key>`` of every cloud-store object the tree names (the read's allow list). A walk is cached
    while every local file it read keeps its identity (inode, size, modification and change time), under the same
    switch; a walk that read a cloud object or an archive member is not cached."""
    text = os.fspath(path)
    if not isinstance(text, str):
        text = text.decode()
    if text.lstrip()[:11].lower() == "<vrtdataset":
        w = _Walk("an inline VRT")
        w.text(text.encode("utf-8"), "an inline VRT", os.getcwd(), 0)
        return frozenset(w.keys)
    name = _gdal_spelling(text)
    # the switch decides what the walk refuses: a pass under it is no pass without it
    key = (name, remote_paths_allowed())
    cached = _TREE_CACHE.get(key)
    if cached is not None and _walk_still_holds(cached, key):
        if isinstance(cached[0], BaseException):
            raise type(cached[0])(*cached[0].args)
        return cached[0]
    w = _Walk(text)
    w.keys |= cloud_keys(name)
    try:
        w.file(name, 0)
        result = frozenset(w.keys)
    except (VrtRefused, DriverPolicyError) as exc:
        if not w.remote:
            _cache_put(_TREE_CACHE, key, _walk_entry(exc, w))
        raise
    if not w.remote and not w.keys:
        _cache_put(_TREE_CACHE, key, _walk_entry(result, w))
    return result


# How long a cached walk trusts the files it only read the first bytes of (a mosaic's tiles): each VRT the walk parsed,
# and each folder of those files, is checked at every use; the tiles themselves in a thread of their own, at most once
# a minute (a stat each, tens of ms on a Volume's FUSE, 11 000 for one mosaic), so no use waits for them. A tile
# deleted, renamed over or written anew changes its folder (on a local disk; a Volume's folder times do not move) and
# is caught at the next use; one rewritten in place into a VRT is opened by GDAL unchecked until the next recheck has
# run (the minute, plus the time the recheck takes). The network barrier still holds for it (no request on a local
# read; a cloud read reaches only what its list names), as for any file the walk does not read. The same bound as a
# sidecar-free stamp (``pyrx._env``).
_LEAF_RECHECK_S = 60.0


def _identities(paths: list) -> list:
    """``_identity`` of each path, on a bounded pool from 8 paths (a stat is tens of ms on a Volume's FUSE)."""
    if len(paths) < 8:
        return list(map(_identity, paths))
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=min(_HEAD_WORKERS, len(paths))) as pool:
        return list(pool.map(_identity, paths))


def _walk_entry(result, w: "_Walk") -> tuple:
    return (
        result,
        tuple(w.deps),
        tuple(w.leaf_deps),
        {"checked": time.monotonic(), "busy": False},
    )


def _walk_still_holds(entry, key=None) -> bool:
    """Whether a cached walk still holds: every file it parsed, and each folder of the files it read the first bytes
    of, keeps its identity (checked here). Those files themselves are checked again in a thread of their own once
    ``_LEAF_RECHECK_S`` has passed, so no use of the walk waits for them; one found changed drops the cached walk, and
    the next use walks again."""
    _, deps, leaves, state = entry
    now_ids = _identities([p for p, _ in deps])
    if any(a != ident for a, (_, ident) in zip(now_ids, deps)):
        return False
    if (
        leaves
        and not state["busy"]
        and time.monotonic() - state["checked"] >= _LEAF_RECHECK_S
    ):
        state["busy"] = True
        threading.Thread(
            target=_recheck_leaves,
            args=(key, entry),
            daemon=True,
            name="gbx-walk-recheck",
        ).start()
    return True


def _recheck_leaves(key, entry) -> None:
    _, _, leaves, state = entry
    try:
        now_ids = _identities([p for p, _ in leaves])
        if any(a != ident for a, (_, ident) in zip(now_ids, leaves)):
            with _CACHE_LOCK:
                if key is not None and _TREE_CACHE.get(key) is entry:
                    del _TREE_CACHE[key]
        else:
            state["checked"] = time.monotonic()
    finally:
        state["busy"] = False


def read_scope(path, vrt: Optional[bool] = None) -> Optional[frozenset]:
    """What a read of ``path`` may fetch while remote paths are off: None (any location: the switch allows remote paths
    here), else the ``<handler>/<bucket>/<key>`` of each cloud-store object it names (empty for local files only). The
    path is judged by the remote-path gate (``data_path``), a VRT (``vrt``, else ``is_vrt``) by ``check_vrt_tree``,
    and the objects by ``_allow_scope``, which refuses a read the allow list cannot hold.
    """
    if remote_paths_allowed():
        return None
    if path is None:
        return frozenset()
    text = os.fspath(path)
    data_path(text, "a raster")
    name = _gdal_spelling(text)
    _listable(name, "a raster")
    keys = set(cloud_keys(name))
    if vrt is None:
        vrt = _walked(text)
    if vrt:
        keys |= check_vrt_tree(text)
    return _allow_scope(keys)


def enabled() -> bool:
    """False when the one switch is set to off in the environment."""
    return os.environ.get(ENV, "").strip().lower() != "off"


@functools.lru_cache(maxsize=1)
def allowed_names() -> tuple:
    """Every raster driver GeoBrix opens: the manifest's classification, allowed (never refused)."""
    return tuple(manifest.load().gdal.allowed_drivers)


@functools.lru_cache(maxsize=1)
def refused_names() -> tuple:
    """The drivers the policy refuses: deregistered (full) or skipped by the JVM at GDAL's start."""
    return tuple(manifest.load().gdal.refused_drivers)


def chain_text(exc: BaseException) -> str:
    """The messages of an exception and of what it was raised after. rasterio reports a failed read as 'Read failed.
    See previous exception' with GDAL's own message in the exception before it, so the reason is read from both.
    """
    parts, cur = [], exc
    while cur is not None and len(parts) < 8:
        parts.append(str(cur))
        cur = cur.__cause__ or cur.__context__
    return " | ".join(parts)


def policy_reason(message: str, nested: bool = True) -> Optional[str]:
    """What the policy refused, for a GDAL message raised while a raster was opened or read; None when the message is
    not a refusal of the policy (a missing file, a corrupt one)."""
    if nested and _MISSING in message and _names_a_refused_connection(message):
        # a refused driver's connection string (GTI:/path) is no file to GDAL: it reports it as missing
        return "a source GDAL has no driver for here"
    for needle, what, needs_nested in _NESTED_REFUSALS:
        if needle in message and (nested or not needs_nested):
            return what
    return None


def _prefix_pattern(prefixes) -> Optional["re.Pattern"]:
    if not prefixes:
        return None
    alts = "|".join(re.escape(p) for p in sorted(prefixes, key=len, reverse=True))
    # a name starts at the start of the text, or after a space, a quote, a backtick, a bracket or the chain's |;
    # a URL (http://...) is no connection string, whatever its scheme spells (as in the at_start branch)
    return re.compile(rf"(?:^|(?<=[\s'\"`(|]))(?:{alts})(?!//)", re.IGNORECASE)


def _names_a_refused_connection(text: str, at_start: bool = False) -> bool:
    """Whether ``text`` names a refused driver's connection string (``GTI:``, ``WMS:``, ``EEDAI:`` ...) where a file
    name starts (``at_start``: at the start of ``text`` itself). A file whose name merely ends like one
    (``missing.mrf``, ``tiles_wms``, ``a.gti``) does not."""
    if at_start:
        low = text.lower()
        # a URL (http://...) is no connection string, whatever its scheme spells
        return any(
            low.startswith(p.lower()) and low[len(p) : len(p) + 2] != "//"
            for p in _DEREGISTERED_PREFIXES
        )
    rx = _prefix_pattern(frozenset(_DEREGISTERED_PREFIXES))
    return rx is not None and rx.search(text) is not None


# The GDAL bindings that register GDAL's drivers when they load, for a process with no /proc/self/maps.
_GDAL_BINDINGS = ("rasterio", "osgeo", "pyogrio", "fiona")


def _gdal_loaded() -> bool:
    """Whether a GDAL is in the process already: a libgdal mapped (Linux ``/proc/self/maps``, which sees a binding
    whatever its module name), else a GDAL binding imported."""
    from databricks.labs.gbx import _osgeo

    mapped = _osgeo.mapped_libgdal()
    if mapped is not None:
        return bool(mapped)
    return any(m in sys.modules for m in _GDAL_BINDINGS)


def prepare() -> None:
    """The registration-time part of the policy, applied at package import (see the module docstring). Idempotent.
    It imports no GDAL binding itself, and sets the environment their driver registration reads; only where a GDAL is
    loaded already does it run ``activate()``, which imports rasterio and osgeo.
    """
    global _PREPARED
    with _LOCK:
        if _PREPARED:
            return
        _PREPARED = True
        if not enabled():
            return
        _DEREGISTERED_PREFIXES.update(f"{name}:" for name in refused_names())
        _skip_at_registration()
        if _gdal_loaded():
            # a GDAL is loaded already (rasterio, osgeo, pyogrio, fiona ...), and may have registered its drivers: the
            # skip cannot reach those, so the activation (the deregistration, or the partial-mode warning) runs now
            activate()


def activate() -> Dict:
    """The process's defence, applied once (see the module docstring). Returns the state: ``mode`` (off, full,
    partial or none), ``deregistered`` (the names removed) and ``settings`` (the process settings set); a partial
    state also names ``registered_refused``, the refused drivers rasterio had registered before GeoBrix ran.
    """
    global _STATE
    prepare()
    with _LOCK:
        if _STATE is None:
            _STATE = _apply()
        return _STATE


def state() -> Dict:
    """The state ``activate()`` settled on (activating it first if needed)."""
    return activate()


# A pyogrio entry point whose first parameter is one of these takes a path: through ``pyogrio()`` each is judged by
# the remote-path gate first, in every submodule (``core``, ``raw``, ``geopandas`` ...).
_PATH_PARAMS = frozenset({"path_or_buffer", "path", "path_or_fp"})


def _takes_a_path(func) -> bool:
    import inspect

    try:
        params = list(inspect.signature(func).parameters)
    except (
        TypeError,
        ValueError,
    ):  # no signature to read: judged as one that may take a path
        return True
    return bool(params) and params[0] in _PATH_PARAMS


class _GatedPyogrio:
    """pyogrio as GeoBrix's vector reads see it: every entry point that takes a path (``_takes_a_path``), in the
    module and in each of its submodules, judges the path with the remote-path gate first; everything else is
    pyogrio's own."""

    def __init__(self, module):
        self._module = module

    def __getattr__(self, name):
        attr = getattr(self._module, name)
        if isinstance(
            attr, types.ModuleType
        ):  # pyogrio.core, .raw, .geopandas ...: judged the same way
            return _GatedPyogrio(attr)
        if not callable(attr) or isinstance(attr, type) or not _takes_a_path(attr):
            return attr

        @functools.wraps(attr)
        def gated(path_or_buffer, *args, **kwargs):
            scope = frozenset()
            if isinstance(path_or_buffer, (str, os.PathLike)):
                data_path(path_or_buffer, "a vector file")
                scope = vector_scope(path_or_buffer)
            elif remote_paths_allowed():
                scope = None
            with _vector_barrier(scope):
                result = attr(path_or_buffer, *args, **kwargs)
            if hasattr(result, "__enter__") and hasattr(result, "__exit__"):
                # open_arrow: the dataset opens when its block starts, and is read in the block
                return _HeldVectorRead(result, scope)
            return result

        return gated


@contextlib.contextmanager
def _vector_barrier(scope):
    """The block runs under the barrier for a vector read of ``scope``, with the stores' credentials fetched first
    (GeoBrix's own signed request: a driver's own credential fetch is refused)."""
    release = _grant(scope)
    try:
        _warm_credentials(scope)
        yield
    finally:
        release()


class _HeldVectorRead:
    """A pyogrio context manager (``open_arrow``) whose barrier is taken when its block starts and lasts until it
    ends. One that is never entered holds nothing; one left open is released when it is collected.
    """

    def __init__(self, inner, scope):
        self._inner, self._scope, self._done = inner, scope, None

    def __enter__(self):
        held = _vector_barrier(self._scope)
        held.__enter__()
        self._done = weakref.finalize(self, held.__exit__, None, None, None)
        try:
            return self._inner.__enter__()
        except BaseException:
            self._done()
            raise

    def __exit__(self, *exc):
        try:
            return self._inner.__exit__(*exc)
        finally:
            if self._done is not None:
                self._done()


# The files a vector format reads beside the one named (a shapefile's index, table, projection and code page, a
# MapInfo table's parts), in both cases: a cloud vector read lists them by name.
_VECTOR_SIBLINGS = tuple(
    e
    for x in (
        ".shp",
        ".shx",
        ".dbf",
        ".prj",
        ".cpg",
        ".qix",
        ".sbn",
        ".sbx",
        ".shp.xml",
        ".qpj",
        ".tab",
        ".dat",
        ".id",
        ".map",
        ".ind",
    )
    for e in (x, x.upper())
)
_VECTOR_STEMS = (".shp", ".shx", ".dbf", ".tab", ".mif")
# A vector source that is a folder of files (a FileGDB): its objects are listed and each is named.
_VECTOR_FOLDERS = (".gdb",)


class _DirEntry(ctypes.Structure):
    """GDAL's VSIDIREntry (cpl_vsi.h)."""

    _fields_ = [
        ("pszName", ctypes.c_char_p),
        ("nMode", ctypes.c_int),
        ("nSize", ctypes.c_uint64),
        ("nMTime", ctypes.c_int64),
        ("bModeKnown", ctypes.c_char),
        ("bSizeKnown", ctypes.c_char),
        ("bMTimeKnown", ctypes.c_char),
        ("papszExtra", ctypes.c_void_p),
    ]


def _cloud_folder(key: str) -> list:
    """The objects under the cloud folder ``key`` (``<handler>/<bucket>/<path>``), listed by GeoBrix's own signed
    request, entry by entry: over ``ALLOW_LIST_MAX`` the listing stops and the read is refused. An object whose name
    GeoBrix cannot put in GDAL's list in full (``_SAFE_KEY``) is left out: GDAL then reads it as missing.
    """
    lib = _gdal_lib()
    if lib is None:
        return []
    lib.VSIOpenDir.restype = ctypes.c_void_p
    lib.VSIOpenDir.argtypes = [ctypes.c_char_p, ctypes.c_int, ctypes.c_void_p]
    lib.VSIGetNextDirEntry.restype = ctypes.POINTER(_DirEntry)
    lib.VSIGetNextDirEntry.argtypes = [ctypes.c_void_p]
    lib.VSICloseDir.argtypes = [ctypes.c_void_p]
    folder = key.rstrip("/")
    out = []
    release = _grant(frozenset({folder, folder + "/"}), inherit=True)
    try:
        with _signing():
            handle = lib.VSIOpenDir(("/" + folder).encode(), -1, None)
            if not handle:
                return []
            try:
                while True:
                    entry = lib.VSIGetNextDirEntry(handle)
                    if not entry:
                        break
                    name = (entry.contents.pszName or b"").decode("utf-8", "replace")
                    if (
                        not name
                        or name.endswith("/")
                        or (entry.contents.nMode & 0o170000) == 0o040000
                    ):
                        continue
                    child = f"{folder}/{name}"
                    if _SAFE_KEY.match(child):
                        out.append(child)
                    if len(out) > ALLOW_LIST_MAX:
                        raise RemotePathError(
                            f"a vector read names the cloud-store folder {folder!r}, which holds over "
                            f"{ALLOW_LIST_MAX} objects, more than GeoBrix lets GDAL fetch in one read. Fix: name the "
                            "vector file itself, or a folder with fewer objects, or, for data you trust, set "
                            f"{REMOTE_ENV}=true in the driver's environment before register()"
                        )
            finally:
                lib.VSICloseDir(handle)
    finally:
        release()
    return out


def vector_scope(path) -> Optional[frozenset]:
    """What a vector read of ``path`` may fetch while remote paths are off: None (any location: the switch allows
    remote paths here), else each cloud-store object it names with the files its format reads beside it (a
    shapefile's .shx and .dbf), and every object of a folder it names (a FileGDB), each by name as for a raster read
    (``_allow_scope``). Empty for local files only, so GDAL fetches nothing a vector file names in its content (an OGR
    VRT's URL). A cloud read where another GDAL of the process cannot refuse the non-cloud file systems is refused.
    """
    if remote_paths_allowed():
        return None
    name = _gdal_spelling(os.fspath(path))
    _listable(name, "a vector file")
    keys = set()
    for k in cloud_keys(name):
        keys.add(k)
        base = k.rstrip("/").rsplit("/", 1)[-1]
        ext = os.path.splitext(base)[1].lower()
        if ext in _VECTOR_STEMS:
            stem = k[: -len(ext)]
            keys |= {stem + s for s in _VECTOR_SIBLINGS}
        elif k.endswith("/") or not ext or ext in _VECTOR_FOLDERS:
            _allow_scope(
                {k.rstrip("/")}
            )  # a bucket root is refused before it is listed
            # the folder itself, by both spellings (GDAL lists it as "<folder>/"), and each object in it
            keys |= {k.rstrip("/"), k.rstrip("/") + "/", *_cloud_folder(k)}
    if keys:
        blind = [o for o in _other_gdal_libs() if not _can_refuse(o)]
        if blind:
            raise RemotePathError(
                f"a vector read of {os.fspath(path)!r} names cloud-store objects, and this process's pyogrio runs a "
                "GDAL of its own that cannot refuse other network names meanwhile. Fix: install the GeoBrix env wheel "
                f"for the runtime (its bindings share one GDAL), or, for data you trust, set {REMOTE_ENV}=true in the "
                "driver's environment before register()"
            )
    return _allow_scope(keys)


def pyogrio(remote_ok: bool = False):
    """pyogrio, with the policy active first: GeoBrix's vector reads take the module from here, so the refused drivers
    are gone before their first open. Each read of a path is judged by the remote-path gate (``data_path``) first,
    unless ``remote_ok``: a path that is not data (no vector read needs it today: the readers list local and Volume
    files; a site that would is listed in ``test_open_sites.py``)."""
    activate()
    import pyogrio as module

    return module if remote_ok else _GatedPyogrio(module)


def _skip_at_registration() -> None:
    """GDAL_SKIP names the refused drivers, added to a user's value (a user's value cannot remove one), and the two VRT
    settings go in the environment, where GDAL's driver registration and its config lookups read them.
    """
    names = {t for t in re.split(r"[,\s]+", os.environ.get("GDAL_SKIP", "")) if t}
    os.environ["GDAL_SKIP"] = ",".join(sorted(names | set(refused_names())))
    os.environ.update(SETTINGS)


def _registered_refused() -> Dict[str, list]:
    """The refused drivers each GDAL binding of this process has registered, by binding: rasterio's registry, and
    pyogrio's when pyogrio is imported (a PyPI pyogrio bundles a GDAL of its own, and registers every driver at its
    import). Empty unless a binding registered before ``prepare()`` ran."""
    import rasterio

    refused = set(refused_names())
    with rasterio.Env() as env:
        found = {"rasterio": sorted(refused & set(env.drivers()))}
    ogr = sys.modules.get("pyogrio")
    if ogr is not None:
        try:
            found["pyogrio"] = sorted(refused & set(ogr.list_drivers()))
        except (
            Exception
        ):  # noqa: BLE001 - a pyogrio that cannot list its drivers names none
            pass
    return {b: names for b, names in found.items() if names}


def _deregister_mapped(refused) -> Dict[str, list]:
    """The refused drivers removed, by ``GDALDeregisterDriver(GDALGetDriverByName(name))`` through ctypes, from each
    libgdal this process maps (Linux ``/proc/self/maps``): a binding that bundles a GDAL of its own (a PyPI pyogrio,
    rasterio or fiona) and registered its drivers before GeoBrix was imported loses the refused ones too. Each library
    is reached with ``RTLD_NOLOAD`` (nothing new is loaded); one that is not loaded, or has no such symbols, is skipped.
    Off Linux (no maps) nothing is removed here, and the partial-mode warning names what stays.
    """
    import ctypes

    from databricks.labs.gbx import _osgeo

    removed: Dict[str, list] = {}
    for path in _osgeo.mapped_libgdal() or ():
        try:
            lib = ctypes.CDLL(path, mode=os.RTLD_NOLOAD | os.RTLD_LAZY)
            get, deregister = lib.GDALGetDriverByName, lib.GDALDeregisterDriver
        except (OSError, AttributeError):
            continue
        get.restype, get.argtypes = ctypes.c_void_p, [ctypes.c_char_p]
        deregister.restype, deregister.argtypes = None, [ctypes.c_void_p]
        gone = []
        for name in refused:
            handle = get(name.encode())
            if handle:
                deregister(handle)
                gone.append(name)
        if gone:
            removed[path] = gone
    return removed


def _apply() -> Dict:
    if not enabled():
        return {"mode": "off", "deregistered": [], "settings": []}
    try:
        from databricks.labs.gbx import _osgeo

        report = _osgeo._same_libgdal_report()
    except (
        Exception
    ) as exc:  # noqa: BLE001 - no rasterio at all: nothing to defend (the UC sandbox, a manifest user)
        return {
            "mode": "none",
            "deregistered": [],
            "settings": [],
            "reason": f"no rasterio: {exc}",
        }
    if report.get("shared"):
        from osgeo import gdal

        deregistered = []
        for name in refused_names():
            drv = gdal.GetDriverByName(name)
            if drv is not None:
                prefix = drv.GetMetadataItem("DMD_CONNECTION_PREFIX")
                if prefix:
                    _DEREGISTERED_PREFIXES.add(prefix)
                drv.Deregister()
                deregistered.append(name)
        for key, value in SETTINGS.items():
            gdal.SetConfigOption(key, value)
        # another GDAL in the process (a PyPI pyogrio beside the env wheel's bindings) loses them too
        foreign = _deregister_mapped(refused_names())
        return {
            "mode": "full",
            "deregistered": deregistered,
            "deregistered_by": foreign,
            "settings": sorted(SETTINGS),
        }
    import rasterio.env as rio_env

    for key, value in SETTINGS.items():
        rio_env.set_gdal_config(key, value)
    foreign = _deregister_mapped(refused_names())
    by_binding = _registered_refused()
    if by_binding:
        # the warning points at the caller's code: frames in this package (and the import machinery) are skipped
        warnings.warn(
            gap_warning(by_binding),
            RuntimeWarning,
            stacklevel=2,
            skip_file_prefixes=(os.path.dirname(os.path.abspath(__file__)),),
        )
    return {
        "mode": "partial",
        "deregistered": sorted(set().union(*foreign.values())),
        "deregistered_by": foreign,
        "settings": sorted(SETTINGS),
        "registered_refused": sorted(set().union(*by_binding.values())),
        "registered_refused_by": by_binding,
        "reason": report.get("vsimem_error")
        or report.get("error")
        or "osgeo is another GDAL",
    }


def _identify(path: str) -> Optional[str]:
    """The name of the allowed driver that identifies ``path``, or None (header read only; nothing is opened)."""
    from osgeo import gdal

    with gdal.ExceptionMgr(useExceptions=False):
        drv = gdal.IdentifyDriverEx(
            path, gdal.OF_RASTER, allowed_drivers=list(allowed_names())
        )
    return None if drv is None else drv.ShortName


def _exists(path: str) -> bool:
    return os.path.exists(path)


def _not_a_raster(what: str, driver: str) -> str:
    return (
        f"{what}: is not a raster any driver GeoBrix opens reads (it is a {driver} raster, a driver the policy "
        f"refuses), {REFUSED_PHRASE}"
    )


# How a refused driver's own file starts, for the refusal's message: an open the policy restricted fails with GDAL's
# "not recognized" whatever stopped it, so a refusal names a refused driver only when the bytes are that driver's; any
# other unreadable file or tile (a corrupt one, a format GDAL does not read) keeps the binding's own I/O error.
_REFUSED_SIGNATURES = (
    (b"gdal_streamed_alg", "GDALG"),
    (b"<gdaltileindexdataset", "GTI"),
    (b"<kml", "KMLSUPEROVERLAY"),
    (b"<mrf_meta>", "MRF"),
    (b"<gdal_wms>", "WMS"),
    (b"<gdal_wmts>", "WMTS"),
    (b"<wcs_gdal>", "WCS"),
    (b"<cacheinfo", "ESRIC"),
    (b'"stac_version"', "STACTA"),
)


def _head(fp, path: Optional[str]) -> bytes:
    """The first bytes of what an open was given (a named local file, a MemoryFile, a file-like), else b''."""
    try:
        if path is not None:
            if not _exists(path):
                return b""
            with open(path, "rb") as fh:
                return fh.read(4096)
        if hasattr(fp, "getbuffer"):  # a MemoryFile
            return bytes(fp.getbuffer()[:4096])
        if hasattr(fp, "read") and hasattr(fp, "seek") and hasattr(fp, "tell"):
            pos = fp.tell()
            try:
                return fp.read(4096)
            finally:
                fp.seek(pos)
    except Exception:  # noqa: BLE001 - an unreadable head names no refused driver
        return b""
    return b""


def _refused_format(head: bytes) -> Optional[str]:
    """The refused driver whose file ``head`` starts like, else None."""
    low = head.lower()
    for marker, driver in _REFUSED_SIGNATURES:
        if marker in low:
            return driver
    return None


def _refusal(
    what: str, path: Optional[str], exc: BaseException, fp=None
) -> Optional[DriverPolicyError]:
    """The policy's refusal for an error of an open restricted to the allowed drivers, or None (the binding's own
    error stays: a missing file, a corrupt one, a format GDAL does not read)."""
    text = chain_text(exc)
    if _NOT_RECOGNIZED in text and (path is None or path in text):
        # no allowed driver reads it: the policy's refusal only when the bytes are a refused driver's own
        driver = _refused_format(_head(fp, path))
        if driver is None:
            return None
        return DriverPolicyError(f"{_not_a_raster(what, driver)} (GDAL: {text})")
    if _MISSING in text and path is not None and not _exists(path):
        if _names_a_refused_connection(path, at_start=True):
            # GTI:/x, WMS:http://..., EEDAI:...: a refused driver's connection string is no file to GDAL
            return DriverPolicyError(
                f"{what}: names a source GDAL has no driver for here (a refused driver's connection), "
                f"{REFUSED_PHRASE} (GDAL: {text})"
            )
        # a missing file stays the binding's own I/O error (an OSError, which the read retries catch), even when its
        # name ends like a refused driver's prefix (missing.mrf, tiles_wms, a.gti)
        return None
    reason = policy_reason(text, nested=True)
    if reason is None:
        return None
    return DriverPolicyError(f"{what}: reads {reason}, {REFUSED_PHRASE} (GDAL: {text})")


def _requested_drivers(driver, what: str) -> list:
    """The drivers an open may use: the caller's (each must be allowed), else every allowed driver."""
    allowed = allowed_names()
    if driver is None:
        return list(allowed)
    names = [driver] if isinstance(driver, str) else list(driver)
    refused = [n for n in names if n not in allowed]
    if refused or not names:
        named = ", ".join(map(str, refused)) or repr(driver)
        raise DriverPolicyError(
            f"{what}: driver {named} is one GeoBrix does not open, {REFUSED_PHRASE}"
        )
    return names


def _read_with(fp, drivers: list, kwargs: dict):
    """rasterio's read open of ``fp`` with ``drivers`` as GDAL's driver list. ``rasterio.open`` takes one driver name
    only; every read form of it ends in ``DatasetReader`` (directly, or through ``MemoryFile.open``), which takes the
    list, so this is that same open with the list passed through."""
    import rasterio.io as rio_io
    from rasterio.env import ensure_env_with_credentials

    file_types = tuple(
        t for t in (rio_io.MemoryFile, getattr(rio_io, "FilePath", None)) if t
    )
    if isinstance(fp, file_types):
        return fp.open(driver=drivers, **kwargs)
    if hasattr(fp, "read"):
        # a file-like: as rasterio 1.4+'s open, its bytes go in a MemoryFile that the dataset owns (closed with it).
        # rasterio 1.3's open streamed a file-like through FilePath instead; this reads it whole and seeks back, so a
        # non-seekable stream is not supported here (no GeoBrix caller passes one).
        memfile = rio_io.MemoryFile(fp.read())
        fp.seek(0)
        ds = memfile.open(driver=drivers, **kwargs)
        ds._env.enter_context(memfile)
        return ds
    from rasterio._path import _parse_path

    def _reader(name, **kw):
        return rio_io.DatasetReader(_parse_path(name), driver=drivers, **kw)

    return ensure_env_with_credentials(_reader)(os.fspath(fp), **kwargs)


def _open_restricted(fp, mode: str, drivers: list, kwargs: dict):
    """An open of ``fp`` that can use ``drivers`` only (``mode`` is ``r`` or ``r+``)."""
    import rasterio

    if len(drivers) == 1:
        return rasterio.open(fp, mode, driver=drivers[0], **kwargs)
    if mode == "r":
        return _read_with(fp, drivers, kwargs)
    # an update takes one driver: the one a read restricted to the allowed drivers opens it with
    with _read_with(fp, drivers, {}) as probe:
        name = probe.driver
    return rasterio.open(fp, mode, driver=name, **kwargs)


def open_data(fp, mode: str = "r", *, remote_ok: bool = False, **kwargs):
    """``rasterio.open`` for GeoBrix, under the process's driver policy. A read (``r``, ``r+``) of a named path is
    judged by the remote-path gate first (``data_path``), unless ``remote_ok``: the caller's own path to a
    driver-side call, or an href ``core._http`` checked (the sites are listed in ``test_open_sites.py``). Every read
    opens with the allowed drivers as GDAL's driver list: the identified one in full mode, for a named file; the
    whole allowed list otherwise (a remote or ``/vsi`` name, a ``MemoryFile``, a file-like, a partial process). A
    ``driver=`` the policy refuses, and a file no allowed driver reads, raise ``DriverPolicyError``. A write (``w``)
    is ``rasterio.open`` after the activation, as is every open with the policy switched off.
    """
    import rasterio

    path = os.fspath(fp) if isinstance(fp, (str, os.PathLike)) else None
    if mode.startswith("r") and path is not None and not remote_ok:
        data_path(path, "a raster")
    state_now = activate()
    if not mode.startswith("r"):
        return rasterio.open(fp, mode, **kwargs)
    if state_now["mode"] == "off":
        return _with_barrier(
            _open_scope(path, remote_ok, None),
            lambda: rasterio.open(fp, mode, **kwargs),
        )
    what = path or "the raster bytes"
    explicit = kwargs.pop("driver", None)
    drivers = _requested_drivers(explicit, what)
    identified = None
    if explicit is None and path is not None and state_now["mode"] == "full":
        name = _identify(path)
        if name is not None:
            drivers = [name]
            # a VRT and a Zarr dataset (a kerchunk reference, a Zarr store) name other files: both are walked
            identified = name in ("VRT", "Zarr")
        elif _exists(path):
            driver = _refused_format(_head(None, path))
            if driver is not None:
                raise DriverPolicyError(_not_a_raster(what, driver))
            # no allowed driver identifies it, and it is no refused driver's: the open below gives GDAL's own error
    if explicit is not None and path is not None:
        identified = None if {"VRT", "Zarr"} & set(drivers) else False

    def opened():
        try:
            ds = _open_restricted(fp, mode, drivers, kwargs)
        except DriverPolicyError:
            raise
        except Exception as exc:
            refusal = _refusal(what, path, exc, fp)
            if refusal is not None:
                raise refusal from None
            raise
        if ds.driver not in allowed_names():
            # defence in depth: an open restricted to the allowed drivers reports one of them
            ds.close()
            raise DriverPolicyError(
                f"{what}: opened by driver {ds.driver}, {REFUSED_PHRASE}"
            )
        return ds

    return _with_barrier(_open_scope(path, remote_ok, identified), opened)


def _scratch(path: str) -> bool:
    """Whether ``path`` is GeoBrix's own in-memory scratch (``/vsimem/``): bytes GeoBrix wrote, not a file data names.
    A local temp file is judged as data: a staged copy of a data file is one."""
    return path.startswith("/vsimem/")


def _open_scope(path: Optional[str], remote_ok: bool, vrt: Optional[bool]):
    """``(scope, inherit)`` of a read open: its barrier (``read_scope``), and whether it may run under the barrier of a
    read open on the thread. Bytes, file-likes and GeoBrix's /vsimem/ scratch name no file of data: they inherit. A
    path the caller vouched for (``remote_ok``) that names a remote location may reach it.
    """
    if path is None:
        return (None if remote_paths_allowed() else frozenset()), True
    if remote_ok and remote_location(path) is not None:
        return None, False
    return read_scope(path, vrt), _scratch(path)


def _with_barrier(scoped, open_fn):
    """``open_fn()`` under the barrier for ``scoped`` (``_open_scope``), which the dataset holds until it is closed
    (``detach_barrier`` ends it sooner): GDAL opens what a VRT names, its overviews and masks, when the pixels are
    read, not at the open."""
    scope, inherit = scoped
    release = _grant(scope, inherit=inherit)
    try:
        _warm_credentials(scope)
        ds = open_fn()
    except BaseException:
        release()
        raise
    _hold_for(ds, release, scope)
    return ds


# The bytes of a TIFF start with one of these: the common tile, never a driver of the refused class.
_TIFF_MAGICS = (b"II*\x00", b"MM\x00*", b"II+\x00", b"MM\x00+")
# Other binary formats a tile can be (PNG, JPEG, GIF, netCDF classic and 64-bit, HDF5): none is a driver of the refused
# class, and each can hold XML text (an XMP packet, an attribute), so their bytes are not scanned for a marker.
_BINARY_MAGICS = _TIFF_MAGICS + (
    b"\x89PNG\r\n\x1a\n",
    b"\xff\xd8\xff",
    b"GIF8",
    b"CDF\x01",
    b"CDF\x02",
    b"CDF\x05",
    b"\x89HDF\r\n\x1a\n",
)
_XML_SKIP = re.compile(rb"\s+|<\?.*?\?>|<!--.*?-->", re.S)


def _xml_root_at_start(head: bytes) -> bytes:
    """``head`` from its first XML element: after a BOM, white space, processing instructions (the <?xml ?> prolog,
    PDS4's <?xml-model ?>) and comments; the rest when there is no element."""
    pos = 3 if head.startswith(b"\xef\xbb\xbf") else 0
    while True:
        m = _XML_SKIP.match(head, pos)
        if m is None or m.end() == pos:
            return head[pos:]
        pos = m.end()


# How the bytes of a driver in the refused class start, for a process whose osgeo is not the rasterio's GDAL (the
# identify below needs it). An XML format's root element is read from the start of the document (after a BOM, white
# space, the <?xml ?> prolog and any comments), not searched for: a PNG or a netCDF can carry the string in a text
# chunk or an attribute. A label's first words are read from the start too. The bytes of a known binary format are
# never scanned. Anything here that is not in the manifest's class is ignored.
_BYTES_XML = (
    (b"<VRTDataset", "VRT"),
    (b"<Dimap_Document", "DIMAP"),
    (b"<Product_Observational", "PDS4"),
    (b"<Product_Ancillary", "PDS4"),
)
_BYTES_AT_START = (
    (b"PDS_VERSION_ID", "PDS"),
    (b"CCSD3ZF", "ISIS2"),
    (b"LBLSIZE=", "VICAR"),
    (b"Object = IsisCube", "ISIS3"),
    (b"DatasetHeader Begin", "ERS"),
)
BYTES_FIX = (
    "Fix: store the tile as a GeoTIFF, or pass a VRT as a virtual tile (a path), which the virtual-tile policy "
    "judges"
)


@functools.lru_cache(maxsize=1)
def bytes_refused_light_names() -> tuple:
    """The drivers the lightweight tier refuses for a tile's bytes: the manifest's ``bytes_refused_light`` class."""
    return tuple(manifest.load().gdal.bytes_refused_light_drivers)


# Why each refused driver is off by default: (reason class, one sentence). The set of drivers is the manifest's
# `refused` class (`refused_names()`); this map only says why, and `test_drivers.py` holds its keys to that set. The
# classes and the facts follow docs/docs/security.mdx, section 7.
REFUSED_WHY = {
    "GDALG": ("stored pipeline", "Runs a pipeline that the file stores."),
    "GTI": ("tile index or catalog", "Opens the rasters that a tile index names."),
    "STACTA": (
        "tile index or catalog",
        "Opens the tiled assets that a STAC document names.",
    ),
    "STACIT": ("tile index or catalog", "Opens the items that a STAC document names."),
    "WMS": ("network service", "Fetches from an OGC web map service."),
    "WMTS": ("network service", "Fetches from an OGC web map tile service."),
    "WCS": ("network service", "Fetches from an OGC web coverage service."),
    "OGCAPI": ("network service", "Fetches from an OGC API server."),
    "HTTP": ("network service", "Fetches a file over HTTP."),
    "PLMOSAIC": ("remote API", "Calls the Planet Labs mosaics API."),
    "PLSCENES": ("remote API", "Calls the Planet Labs scenes API."),
    "EEDAI": ("remote API", "Calls the Earth Engine image API."),
    "EEDA": ("remote API", "Calls the Earth Engine data API."),
    "DAAS": ("remote API", "Calls the Airbus Data As A Service API."),
    "NGW": ("remote API", "Calls a NextGIS Web server."),
    "WFS": ("remote API", "Fetches from an OGC web feature service."),
    "CSW": ("remote API", "Fetches from an OGC catalog service."),
    "KMLSUPEROVERLAY": (
        "acts on what a file names",
        "Fetches the NetworkLink or Icon href of a file over HTTP.",
    ),
    "ESRIC": (
        "acts on what a file names",
        "Fetches a coordinate reference system that the conf.xml gives as a URL.",
    ),
    "MRF": (
        "acts on what a file names",
        "Opens a source its file names, and writes cache files at paths its file names.",
    ),
}


# Raster drivers whose bytes cannot be held as a tile, each for a reason of its own (not the other-files class): GDAL
# identifies the file by its name, which a tile's bytes do not have, or the Python binding opens it with no band. A
# raster of one of them is read by path (``raster_gbx``, ``gbx_rst_fromfile``).
BYTES_UNSUPPORTED = {
    "BAG": "its bytes open as a dataset with no band",
    "GTX": "GDAL identifies its file by the .gtx extension, which tile bytes do not have",
    "SRTMHGT": "GDAL identifies its file by the tile name, such as N50E010.hgt, which tile bytes do not have",
    "MBTiles": "GDAL identifies its file by the .mbtiles extension, which tile bytes do not have",
}


def driver_verdict(name: str, raster: bool) -> tuple:
    """``(allowed, tile_bytes)`` of a GDAL driver that is registered here, under this process's policy.

    ``allowed``: GeoBrix lets the driver open data. A raster driver must be in the manifest's allowed class; no driver
    may be in the refused one. ``tile_bytes``: a raster of that driver can be held as a tile's bytes (an allowed
    raster driver outside the ``bytes_refused_light`` class). With the policy off nothing is refused, so every
    driver is allowed and every raster driver holds tile bytes. This is the one place ``gbx_drivers`` reads the
    policy, so the listing cannot drift from what opens.
    """
    if not enabled():
        return True, bool(raster)
    allowed = name not in refused_names() and (not raster or name in allowed_names())
    tile_bytes = (
        bool(raster)
        and allowed
        and name not in bytes_refused_light_names()
        and name not in BYTES_UNSUPPORTED
    )
    return allowed, tile_bytes


# What a driver in the ``bytes_refused_light`` class needs beside the data (it can name other files).
BYTES_CLASS_REQUIRES = (
    "other files beside the data, such as a header, a sidecar or a referenced file: "
    "its bytes alone are not a tile"
)

# Raster drivers whose dataset lives in the process, not in bytes or in files (MEM is a pointer to memory, NUMPY wraps an
# array): they can be neither held as tile bytes nor named by a file, so the other-files note does not describe them.
IN_PROCESS_RASTER = ("MEM", "NUMPY")
IN_PROCESS_REQUIRES = (
    "an in-process dataset that lives in memory: it cannot be held as tile bytes"
)

# Vector drivers that read a set of files or a folder. GDAL's driver metadata does not say so, so this small map is
# the one hand-kept list (a test holds every name to a driver of the build). The raster side needs none: its class
# is the manifest's ``bytes_refused_light``.
VECTOR_MULTI_FILE = {
    "ESRI Shapefile": "the .shx and .dbf files beside the .shp file, and the .prj file for the CRS",
    "MapInfo File": "the .dat, .id and .map files beside the .tab file",
    "OpenFileGDB": "the whole .gdb folder",
    "AVCBin": "the whole coverage folder",
}


def driver_requires(name: str, md) -> tuple:
    """``(requires, usable)`` of a GDAL driver, from its metadata ``md`` (a mapping of GDAL metadata items) and the
    policy. ``requires`` is the text of what the driver needs that this runtime or the data must supply, or None;
    ``usable`` is False when the driver cannot work as shipped.

    - A plugin GDAL knows but has not loaded carries ``DMD_PLUGIN_INSTALLATION_MESSAGE``: unusable, and the message
      is the text.
    - A driver opened by a connection string (``DMD_CONNECTION_PREFIX``) talks to a service or runs a program that
      the runtime does not provide: unusable.
    - A raster driver that lives in the process (``IN_PROCESS_RASTER``) is usable, with the note that it cannot be held
      as tile bytes.
    - A raster driver of the ``bytes_refused_light`` class reads other files beside the data: usable, with the note.
    - A raster driver in ``BYTES_UNSUPPORTED`` cannot be held as tile bytes for a reason of its own: usable by path,
      with the note.
    - A vector driver in ``VECTOR_MULTI_FILE`` reads a set of files: usable, with the note.
    """
    # Conservative reading (accepted): the presence of the key means the plugin is not loaded. Whether GDAL keeps the
    # key on a plugin that loaded is unchecked, because the env wheel's build has no deferred plugin to test it on.
    plugin = md.get("DMD_PLUGIN_INSTALLATION_MESSAGE")
    if plugin:
        return str(plugin), False
    prefix = md.get("DMD_CONNECTION_PREFIX")
    if prefix:
        return (
            f"a service or program this runtime does not provide (it opens a connection string "
            f"that starts with '{prefix}')",
            False,
        )
    if enabled() and "DCAP_RASTER" in md and name in IN_PROCESS_RASTER:
        return IN_PROCESS_REQUIRES, True
    if enabled() and "DCAP_RASTER" in md and name in bytes_refused_light_names():
        return BYTES_CLASS_REQUIRES, True
    if enabled() and "DCAP_RASTER" in md and name in BYTES_UNSUPPORTED:
        return f"as a raster, it is read by path: {BYTES_UNSUPPORTED[name]}", True
    if name in VECTOR_MULTI_FILE:
        return VECTOR_MULTI_FILE[name], True
    return None, True


def _bytes_refusal(what: str, driver: str) -> DriverPolicyError:
    return DriverPolicyError(
        f"{what}: is a {driver} raster, a format that can name other files, {REFUSED_PHRASE} from tile bytes. "
        f"{BYTES_FIX}"
    )


# The most bytes the second identify (`_unrecognized_bytes_refusal`) is given. Identify reads a driver's signature, not
# its pixels, so a tile of any size costs one copy of at most this many bytes when the error is built.
_IDENTIFY_MAX_BYTES = 1 << 20


def _identify_in_class(head, names: tuple) -> Optional[str]:
    """The driver of ``names`` that identifies ``head`` (a tile's first bytes: bytes or a memoryview) through GDAL, or
    None. Header only: nothing is opened. Needs the osgeo on rasterio's libgdal (the full mode); any failure is None.
    """
    try:
        from osgeo import gdal

        path = f"/vsimem/gbx_bytes_{uuid.uuid4().hex}"
        gdal.FileFromMemBuffer(path, head)
        try:
            with gdal.ExceptionMgr(useExceptions=False):
                drv = gdal.IdentifyDriverEx(
                    path, gdal.OF_RASTER, allowed_drivers=list(names)
                )
        finally:
            gdal.Unlink(path)
        return None if drv is None else drv.ShortName
    except (
        Exception
    ):  # noqa: BLE001 - no usable osgeo here: the signatures and the driver list decide
        return None


def _class_of_bytes(head: bytes, mode: str) -> Optional[str]:
    """The refused-class driver the bytes ``head`` are, else None: GDAL's identify where the process has the
    matching osgeo, then how each driver's bytes start."""
    names = bytes_refused_light_names()
    if not names or head.startswith(_BINARY_MAGICS):
        return None
    if mode == "full":
        found = _identify_in_class(head[:4096], names)
        if found is not None:
            return found
    root = _xml_root_at_start(head)
    for marker, driver in _BYTES_XML:
        if root.startswith(marker) and driver in names:
            return driver
    start = head.lstrip()
    for marker, driver in _BYTES_AT_START:
        if start.startswith(marker) and driver in names:
            return driver
    return None


def _unrecognized_bytes_refusal(memfile, mode: str) -> Optional[DriverPolicyError]:
    """The refusal for tile bytes the open (restricted to the drivers outside the refused class) did not recognize,
    when they are a refused driver's: the head-only checks look at the first 4096 bytes, so the bytes (a view of the
    first ``_IDENTIFY_MAX_BYTES``, not a copy of the tile) go to GDAL's identify once more with the class drivers, and a
    match names the format. A driver that identifies through a sibling header (ENVI, EHdr: tested on real GDAL) cannot
    be named from one file's bytes; those and bytes nothing identifies (corrupt, truncated, not a raster) are None and
    keep the binding's own I/O error. The open already excludes the class, so none of them is read either way.
    """
    if mode != "full":
        return None
    try:
        data = memfile.getbuffer()[:_IDENTIFY_MAX_BYTES]
    except (
        Exception
    ):  # noqa: BLE001 - no buffer to hand over: the binding's error stands
        return None
    found = _identify_in_class(data, bytes_refused_light_names()) if len(data) else None
    return None if found is None else _bytes_refusal("the raster bytes", found)


def _bytes_drivers(memfile, explicit, mode: str):
    """The drivers an open of tile bytes may use: the allowed ones less the refused class. A driver the caller named
    that is in the class, and bytes that are a driver of the class, raise the policy's refusal first.
    """
    refused = set(bytes_refused_light_names())
    what = "the raster bytes"
    if explicit is not None:
        named = [explicit] if isinstance(explicit, str) else list(explicit)
        for name in named:
            if name in refused:
                raise _bytes_refusal(what, name)
        return named
    driver = _class_of_bytes(_head(memfile, None), mode)
    if driver is not None:
        raise _bytes_refusal(what, driver)
    return [name for name in allowed_names() if name not in refused]


# How an HDF5 file (so a NetCDF-4 file) starts, and the name of the root group of a BAG file (HDF5 too).
_HDF5_SIGNATURE = b"\x89HDF\r\n\x1a\n"
_BAG_ROOT = b"BAG_root"


def _bytes_unsupported(name: str) -> DriverPolicyError:
    """The refusal of the bytes of a raster driver in ``BYTES_UNSUPPORTED``."""
    return DriverPolicyError(
        f"the raster bytes: are a {name} raster, and {BYTES_UNSUPPORTED[name]}, "
        "so they are not held as a tile. Fix: read the file by path with raster_gbx or gbx_rst_fromfile."
    )


def open_bytes(data, **kwargs):
    """A read of raster bytes under the driver policy: ``data`` is bytes (a tile's raster, an intermediate GeoBrix
    wrote) or a ``MemoryFile``. The open uses the allowed drivers as GDAL's driver list and checks the driver it
    reports, as ``open_data`` does. Bytes are held in a ``MemoryFile`` that the returned dataset owns (closed with
    it); a ``MemoryFile`` passed in stays the caller's. Use it as ``with open_bytes(raw) as ds:``.

    A tile's bytes are data, and the remote-path gate never sees what a VRT or another indirection format names, so
    the manifest's ``bytes_refused_light`` class is refused: the driver is identified from the bytes first and a
    driver of the class raises ``DriverPolicyError`` (with a Fix) before anything is opened; the open itself lists
    the allowed drivers less that class. netCDF, HDF5, HFA, JP2OpenJPEG and GPKG bytes open as before.
    """
    import rasterio.io as rio_io

    owned = not isinstance(data, rio_io.MemoryFile)
    memfile = rio_io.MemoryFile(data) if owned else data
    try:
        head = _head(memfile, None)
        if (
            kwargs.get("driver") is None
            and head.startswith(_HDF5_SIGNATURE)
            and _BAG_ROOT in head
            and activate()["mode"] != "off"
        ):
            # a BAG file is HDF5: from memory the netCDF driver would open it with no band, so it is refused by name
            raise _bytes_unsupported("BAG")
        if (
            kwargs.get("driver") is None
            and "netCDF" in allowed_names()
            and _head(memfile, None).startswith(_HDF5_SIGNATURE)
        ):
            # NetCDF-4 is an HDF5 file, and from memory (no file name to tell them apart) GDAL can hand it to the
            # HDF5Image driver, which reads it with an identity geotransform. Try netCDF first, as the same file
            # opened by path is; bytes it declines (plain HDF5, not a raster) go the way any other bytes go.
            try:
                ds = open_bytes(
                    memfile,
                    driver="netCDF",
                    **{k: v for k, v in kwargs.items() if k != "driver"},
                )
            except (
                Exception
            ):  # noqa: BLE001 - not a netCDF-4 raster: the allowed list decides below
                ds = None
            if ds is not None:
                if owned:
                    ds._env.enter_context(memfile)
                return ds
        mode = activate()["mode"]
        if mode == "off":
            # GDAL as GDAL has it, through the MemoryFile's own open (rasterio 1.3's open would take the file-like path);
            # the network barrier is the remote-path switch's, not the driver policy's, so it holds here too
            ds = _with_barrier(
                _open_scope(None, False, None), lambda: memfile.open(**kwargs)
            )
        else:
            driver = _bytes_drivers(memfile, kwargs.pop("driver", None), mode)
            try:
                ds = open_data(memfile, "r", driver=driver, **kwargs)
            except DriverPolicyError:
                raise
            except Exception as exc:
                if _NOT_RECOGNIZED not in chain_text(exc):
                    raise
                refusal = _unrecognized_bytes_refusal(memfile, mode)
                if refusal is None:
                    raise
                raise refusal from None
            if ds.driver in bytes_refused_light_names():
                # defence in depth: an open restricted to the drivers outside the class reports one of them
                name = ds.driver
                ds.close()
                raise _bytes_refusal("the raster bytes", name)
            if ds.driver in BYTES_UNSUPPORTED:
                name = ds.driver
                ds.close()
                raise _bytes_unsupported(name)
    except BaseException:
        if owned:
            memfile.close()
        raise
    if owned:
        ds._env.enter_context(memfile)
    return ds


@contextlib.contextmanager
def refusals_named(what: str):
    """Around the reads of a raster GeoBrix opened: a GDAL failure that is the policy's (a nested source it stopped, a
    raw band, a Python pixel function) raises ``DriverPolicyError`` with the reason; any other error passes through.
    """
    try:
        yield
    except DriverPolicyError:
        raise
    except Exception as exc:
        text = chain_text(exc)
        reason = policy_reason(text, nested=True)
        if reason is None:
            raise
        raise DriverPolicyError(
            f"{what}: reads {reason}, {REFUSED_PHRASE} (GDAL: {text})"
        ) from None
