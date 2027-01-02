"""``gbx_zarr_export``: a store version as a plain Zarr copy, a reference file, a zip snapshot or a publish.

**copy** writes the version at canonical keys, in the store's own format (a copy of a Zarr v2
store is v2, of a v3 store is v3), so any tool that reads that format opens it with no GeoBrix
and no Delta. A store ``gbx_zarr_write`` made is v3, sharded, with ``crc32c`` by default, which a
GDAL before 3.13 cannot read. Each object is one shard (or one chunk of an
unsharded array). A shard whose rows are one standard shard is copied byte for byte; a
shard with chunk rows laid over it (appends and updates not yet folded by
``gbx_zarr_optimize``), or made of chunk rows alone, is assembled from them without
decoding. A tombstone (a chunk or shard that was deleted) writes no object, so readers see
the fill value. The work is distributed with ``mapInArrow``, one batch of shards per task,
by bytes. The metadata documents are written last, the root group's document the very last,
and the consolidated metadata is made again from the documents it is exported with (the
store's own consolidated copy, which a later write leaves stale, is never copied).

The copy is written in place: into ``to`` when it is an empty directory, into a new
directory when it does not exist. If anything fails the objects already written are removed
(a directory made for the copy is removed with them), and the version is checked before any
byte is written (``ZarrVersionUnavailable``). It does not stage in a sibling directory and
rename it: renaming a directory is not reliable on a Volume mount. A plain reader only
opens a store once its root document exists, which is written after every object.

**reference** writes one kerchunk (version 1) JSON file: the metadata documents as strings
and one ``[absolute_path, offset, length]`` per shard or chunk, pointing into the pack files
and base objects in place, so nothing is copied. A reference names one range per key, so a
sharded array must hold each shard as one region (``gbx_zarr_optimize`` folds the rest). It
pins the version, but vacuum can delete the pack files it points at: tag the version
(``gbx_zarr_tag``) to keep them. The reference is JSON only (Parquet references do not
support Zarr v3, measured), at about 100 bytes per object: a million shards make a file of
about 100 MB. A reader needs fsspec 2024.12.0 or later (see ``gbx_zarr_export``).

**zip** (since 0.6.2) writes the version, or a plain store such as a pyramid, as one ``.zip`` file: the
objects at canonical keys, stored (Zarr chunks are compressed already), the documents with the consolidated
metadata in the root ``zarr.json``, which is the last entry. It is written by the driver as one sequential
stream with no seek (data descriptors, Zip64 where an entry is near 4 GiB) while a thread pool reads the
objects ahead, and a failure removes the partial file. ``zarr`` (``ZipStore``) and GDAL (``/vsizip/``) open it
in place.

**publish** is ``gbx_zarr_sync.publish``.
"""

from __future__ import annotations

import contextlib
import heapq
import json
import logging
import math
import os
import shutil
import time
import uuid
import warnings
from dataclasses import dataclass
from typing import Literal, overload

import pyarrow as pa
import pyarrow.compute as pc

from databricks.labs.gbx.core._retry import _retry_transient
from databricks.labs.gbx.ds._listing import list_files, to_local_path
from databricks.labs.gbx.zarr import _manifest as M
from databricks.labs.gbx.zarr._access import (
    FUSE,
    FuseRangeReader,
    _within,
    resolve_access,
)
from databricks.labs.gbx.zarr._filemode import require_geobrix_files
from databricks.labs.gbx.zarr._geozarr import (
    check_geozarr_arg,
    coordinate_paths,
    geo_for,
    require_all,
)
from databricks.labs.gbx.zarr._maint import _STREAM_WINDOW, _require_files, _stream
from databricks.labs.gbx.zarr._meta import xarray_fill_form
from databricks.labs.gbx.zarr._read import (
    _open_table,
    _read_coordinates,
    _work_frame,
    check_access,
    classify_source,
)
from databricks.labs.gbx.zarr._shard import Region
from databricks.labs.gbx.zarr._store import ManifestStore
from databricks.labs.gbx.zarr._sync import _atomic_write, publish
from databricks.labs.gbx.zarr.errors import ZarrError, ZarrStoreDrift, ZarrUnsupported

__all__ = ["gbx_zarr_export"]

_METHODS = ("copy", "reference", "publish", "zip")
_TASK_BYTES = 512 << 20  # bytes of shards one task copies (parallelism, not memory)
_MAX_TASKS = 512  # the same ceiling as the sampler's stage
_COLUMNS = [
    "kind",
    "key",
    "shard_key",
    "file",
    "offset",
    "length",
    "origin",
    "identity",
]
_REPORT = pa.schema(
    [("array", pa.string()), ("key", pa.string()), ("nbytes", pa.int64())]
)
_REPORT_DDL = "array STRING, key STRING, nbytes BIGINT"
_OPTIMIZE_FIX = 'run gbx_zarr_optimize first, or use method="copy"'

# --- arguments --------------------------------------------------------------------------


def _check_arguments(source, to, method, version_as_of, access, geozarr=None) -> None:
    check_geozarr_arg(geozarr)
    if method not in _METHODS:
        raise ValueError(
            f"method must be one of {_METHODS}, got {method!r}. "
            "Fix: pass 'copy', 'reference', 'publish' or 'zip'."
        )
    if classify_source(source) != "table" and method != "zip":
        raise ValueError(
            f"source must be the manifest table of a store, not the path {source!r} (only "
            "method='zip' takes a path; a copy of a path is not offered). "
            "Fix: register the store with gbx_zarr_register and export its table, or use "
            "method='zip' to snapshot the path."
        )
    if geozarr is True and method in ("reference", "publish"):
        raise ValueError(
            "geozarr=True applies to copies. Fix: use method='copy' or method='zip' for a "
            "GeoZarr store; a reference and a publish keep the store's own documents."
        )
    check_access(access)
    if method != "reference" and access != "auto":
        raise ValueError(
            f"access applies to method='reference', which writes the location of each "
            f"file; method={method!r} does not take it. Fix: leave access out."
        )
    if method == "publish":
        if to is not None or version_as_of is not None:
            raise ValueError(
                "method='publish' writes the live overlay into the base store, so it "
                "takes no target and no version_as_of. "
                "Fix: call gbx_zarr_export(spark, table, method='publish')."
            )
        return
    if not isinstance(to, str) or not to.strip():
        raise ValueError(
            f"method={method!r} needs a target: a directory for 'copy', a .json path "
            "for 'reference', a .zip path for 'zip'. Fix: pass to=<path>."
        )
    if method == "reference":
        if not to.lower().endswith(".json"):
            raise ValueError(
                f"a reference file is JSON (kerchunk version 1), so to must end in "
                f".json, got {to!r}; Parquet references do not support Zarr v3. "
                "Fix: pass a path ending in .json."
            )
    if method == "zip" and not to.lower().endswith(".zip"):
        raise ValueError(
            "to must end in .zip for method='zip'. "
            "Fix: pass a path such as /Volumes/.../snapshot.zip."
        )


# Paths every node of a cluster mounts: a Unity Catalog Volume, and DBFS through its mount.
_SHARED_ROOTS = ("/Volumes/", "/dbfs/")


def _single_node(spark) -> bool:
    """Whether every task of ``spark`` runs on this machine: a ``local[...]`` master (a test,
    a single-node cluster). A session that will not say counts as a cluster."""
    try:
        return str(spark.conf.get("spark.master", "")).startswith("local")
    except Exception:
        return False


def _check_shared_target(spark, path: str, to: str) -> None:
    """Refuse a copy ``to`` that only the machine it names can see, before any task runs.

    The tasks write the objects, so on a cluster a driver-local directory would receive
    some of them on each executor (where the driver cannot find them) and the copy would
    fail after the work was done, leaving the strays behind."""
    shared = os.path.normpath(os.path.abspath(path)).startswith(_SHARED_ROOTS)
    if shared or _single_node(spark):
        return
    raise ValueError(
        f"{to} is not a path every node of the cluster sees, and the copy is written by "
        "the tasks: the objects would land on the executors' own disks. "
        "Fix: export to a /Volumes path, for example "
        "/Volumes/<catalog>/<schema>/<volume>/<dir>."
    )


def _check_copy_target(path: str, to: str) -> None:
    if not os.path.exists(path):
        return
    if not os.path.isdir(path):
        raise ValueError(
            f"{to} is not a directory. "
            "Fix: pass a directory that does not exist yet, or an empty one."
        )
    if os.listdir(path):
        raise ValueError(
            f"{to} is not empty, and a copy must not mix into other files. "
            "Fix: pass a directory that does not exist yet, or an empty one."
        )


def _zip_path(to: str) -> str:
    """The local path of a zip target, normalised as a source is (``/dbfs/Volumes/x`` is ``/Volumes/x``, so the
    check that the zip does not lie inside its own store sees it). A DBFS path outside Volumes and a remote
    URI are refused here, with where a snapshot goes."""
    from databricks.labs.gbx.zarr._register import _local_root

    try:
        return _local_root(to)
    except ZarrUnsupported as exc:
        raise ValueError(
            f"{to} is not a place a zip snapshot is written: a DBFS path outside Volumes, or a remote URI. "
            "Fix: pass a Unity Catalog Volume path such as /Volumes/<catalog>/<schema>/<volume>/snapshot.zip, "
            "or a local path."
        ) from exc


def _check_zip_target(path: str, to: str) -> None:
    if os.path.exists(path):
        raise ValueError(
            f"{to} exists. Fix: pass a new path; a snapshot is never overwritten."
        )


def _check_reference_target(path: str, to: str) -> None:
    if os.path.exists(path):
        raise ValueError(
            f"{to} already exists. Fix: pass a path that does not exist, or remove it."
        )


# --- the objects of a version -----------------------------------------------------------


def _is_dead(row: dict) -> bool:
    """A tombstone: a deleted chunk or shard has no file and no bytes."""
    return row["file"] is None and not row["length"]


def _units(rows: pa.Table) -> list[dict]:
    """The objects a version has, one dict each: ``array``, ``key`` (the store key under the
    array), ``how`` (``"copy"``: its one row is the whole object; ``"assemble"``: a shard
    made of a shard row and chunk rows), ``rows`` and ``size`` (bytes it reads).

    A unit that is deleted (only tombstones, or nothing left in the shard) is not listed.
    """
    groups: dict[tuple, dict] = {}
    for array, row in zip(
        rows.column("array").to_pylist(), rows.select(_COLUMNS).to_pylist()
    ):
        shard_key = row["shard_key"]
        unit = row["key"] if row["kind"] == "shard" or shard_key is None else shard_key
        g = groups.setdefault((array, unit), {"shard": None, "chunks": []})
        if row["kind"] == "shard":
            g["shard"] = row
        else:
            g["chunks"].append(row)
    out = []
    for (array, key), g in sorted(groups.items()):
        shard, chunks = g["shard"], g["chunks"]
        sharded = shard is not None or any(c["shard_key"] is not None for c in chunks)
        if not sharded:  # one chunk, one object
            how, held = "copy", [c for c in chunks if not _is_dead(c)][-1:]
        elif not chunks:  # one standard shard, or a deleted one
            how, held = "copy", [shard] if not _is_dead(shard) else []
        else:  # a shard row and chunk rows over it, or chunk rows alone
            how = "assemble"
            alive = any(not _is_dead(r) for r in [shard, *chunks] if r is not None)
            # the tombstones go along: they hide what lies beneath them
            held = ([shard] if shard is not None else []) + chunks if alive else []
        if not held:
            continue
        out.append(
            {
                "array": array,
                "key": key,
                "how": how,
                "rows": held,
                "size": sum(r["length"] or 0 for r in held),
            }
        )
    return out


@dataclass
class _Batch:
    """The units one task copies; ``_work_frame`` ships it as one row."""

    units: list

    def to_json(self) -> str:
        return json.dumps(self.units)


def _batches(units: list[dict]) -> list[_Batch]:
    """``units`` in as many batches as the bytes call for (at most ``_MAX_TASKS``), the
    biggest units first into the lightest batch, so every task has about the same to copy.
    """
    total = sum(u["size"] for u in units)
    n = max(1, min(len(units), _MAX_TASKS, math.ceil(total / _TASK_BYTES)))
    heap = [(0, i) for i in range(n)]
    bins: list[list] = [[] for _ in range(n)]
    for u in sorted(units, key=lambda u: -u["size"]):
        load, i = heapq.heappop(heap)
        bins[i].append(u)
        heapq.heappush(heap, (load + u["size"], i))
    return [_Batch(b) for b in bins if b]


# --- the copy's tasks -------------------------------------------------------------------


@dataclass
class _CopyConfig:
    """What a task needs besides its batch; travels in the ``mapInArrow`` closure."""

    root: str
    base_root: str | None
    to: str
    arrays: dict  # array -> ArrayMeta, for the arrays with shards to assemble


def _object_path(to: str, array: str, key: str) -> str:
    parts = [p for p in (*array.split("/"), *key.split("/")) if p]
    if ".." in parts or "." in parts:
        raise ZarrStoreDrift(
            f"the manifest key {array}/{key} leaves the target directory",
            fix="run gbx_zarr_sync if the store changed outside GeoBrix; otherwise "
            "correct the row",
        )
    return os.path.join(to, *parts)


def _region_of(row: dict) -> Region:
    origin = row["origin"] or "gbx"
    identity = row["identity"] if origin == "external" else None
    return Region(row["file"], int(row["offset"]), int(row["length"]), origin, identity)


def _windows(reader, row: dict):
    """The bytes of a row's region, ``_STREAM_WINDOW`` at a time."""
    region = _region_of(row)
    at, end = region.offset, region.offset + region.length
    while at < end:
        n = min(_STREAM_WINDOW, end - at)
        yield reader.read([region.part(at, n)])[0]
        at += n


def _write_object(path: str, make_parts) -> int:
    """The parts of ``make_parts()`` as the file ``path``; the bytes written. The whole
    object is retried on the I/O errors a Volume mount raises now and then."""

    def write() -> int:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        n = 0
        with open(path, "wb") as f:
            for part in make_parts():
                f.write(part)
                n += len(part)
        return n

    return _retry_transient(write, attempts=3, backoff=0.2)


def _copy_units(cfg: _CopyConfig, reader, units: list[dict]) -> list[dict]:
    stores: dict[str, ManifestStore] = {}
    try:
        for array in sorted({u["array"] for u in units if u["how"] == "assemble"}):
            rows = [
                {**r, "array": array}
                for u in units
                if u["how"] == "assemble" and u["array"] == array
                for r in u["rows"]
            ]
            stores[array] = ManifestStore({}, rows, reader, {array: cfg.arrays[array]})
        out = []
        for u in units:
            array, key = u["array"], u["key"]
            target = _object_path(cfg.to, array, key)
            if u["how"] == "copy":
                row = u["rows"][0]
                n = _write_object(target, lambda row=row: _windows(reader, row))
            else:
                store, name = stores[array], f"{array}/{key}"
                shard = store._virtual_shard(name) if name in store._shards else None
                if shard is None or not any(r for r in shard.chunks.values()):
                    n = 0  # nothing is left of the shard: no object
                else:
                    n = _write_object(target, lambda s=shard: _stream(s, reader))
            out.append({"array": array, "key": key, "nbytes": n})
        return out
    finally:
        for store in stores.values():
            store.close()


def _copy_task(cfg: _CopyConfig):
    """The function ``mapInArrow`` runs: batches of units in, one report row per object."""

    def run(batches):
        reader = FuseRangeReader(cfg.root, base_root=cfg.base_root)
        for batch in batches:
            for text in batch.column("unit").to_pylist():
                report = _copy_units(cfg, reader, json.loads(text))
                yield pa.RecordBatch.from_pylist(report, schema=_REPORT)

    return run


# --- the copy's driver ------------------------------------------------------------------


def _sizes(root: str) -> dict[str, int]:
    out = {}
    for folder, _, names in os.walk(root):
        for name in names:
            path = os.path.join(folder, name)
            out[os.path.relpath(path, root).replace(os.sep, "/")] = os.path.getsize(
                path
            )
    return out


def _verify(to_path: str, units: list[dict], report: pa.Table) -> None:
    """The deliverable, not the tasks' say-so: every object the plan names was reported once,
    a whole shard has the bytes its row has, and the file system holds what was reported (a
    Volume listing can lag the writes by a moment, so a mismatch is looked at again)."""
    planned = {(u["array"], u["key"]): u for u in units}
    rows = report.to_pylist()
    got = {(r["array"], r["key"]): r["nbytes"] for r in rows}
    if len(rows) != len(planned) or set(got) != set(planned):
        raise ZarrError(
            f"the export tasks reported {len(rows)} objects for {len(planned)} planned",
            fix="export again to an empty target",
        )
    for k, u in planned.items():
        if u["how"] == "copy" and got[k] != u["rows"][0]["length"]:
            raise ZarrError(
                f"the copy of {k[0]}/{k[1]} wrote {got[k]} bytes of "
                f"{u['rows'][0]['length']}",
                fix="export again to an empty target",
            )

    def look() -> None:
        sizes = _sizes(to_path)
        bad = [
            f"{a}/{k}"
            for (a, k), n in got.items()
            if sizes.get(f"{a}/{k}", 0) != n or ((a + "/" + k) in sizes) != (n > 0)
        ]
        if bad:
            raise FileNotFoundError(
                f"{len(bad)} object(s) differ on disk, e.g. {bad[0]}"
            )

    try:
        _retry_transient(look, attempts=5, backoff=0.5)
    except OSError as e:
        raise ZarrError(
            f"the copy in {to_path} is not what the tasks wrote ({e})",
            fix="export again to an empty target",
        ) from e


def _discard(path: str, remove_dir: bool) -> None:
    """Take back what a failed copy wrote: the directory it made, or the contents of the
    empty directory it was given. Best effort: the error being raised is the one to read.
    """
    if remove_dir:
        shutil.rmtree(path, ignore_errors=True)
        return
    with contextlib.suppress(OSError):
        names = os.listdir(path)
        for name in names:
            entry = os.path.join(path, name)
            if os.path.isdir(entry) and not os.path.islink(entry):
                shutil.rmtree(entry, ignore_errors=True)
            else:
                with contextlib.suppress(OSError):
                    os.unlink(entry)


# --- the documents ----------------------------------------------------------------------


def _fill_form(raw: bytes) -> bytes:
    """A ``zarr.json`` with its float ``_FillValue`` attribute in xarray's form
    (``_meta.xarray_fill_form``). Documents GeoBrix wrote already are; this is for the ones
    an older write left, and for a registered store's own."""
    try:
        doc = json.loads(raw)
    except ValueError:
        return raw
    fixed = xarray_fill_form(doc)
    return raw if fixed is doc else json.dumps(fixed).encode()


def _consolidated(docs: dict[str, bytes]) -> dict[str, bytes]:
    """The root's consolidated metadata, made by ``zarr`` itself from ``docs``: the root
    ``zarr.json`` with a ``consolidated_metadata`` block (v3), or ``.zmetadata`` (v2). Empty
    when the store has no root group document."""
    import zarr

    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    if ".zgroup" in docs:
        fmt, name = 2, ".zmetadata"
    elif "zarr.json" in docs and (
        json.loads(docs["zarr.json"]).get("node_type") == "group"
    ):
        fmt, name = 3, "zarr.json"
    else:
        return {}
    scratch = new_local_temp_dir("gbx_zarr_export_")
    try:
        for key, raw in docs.items():
            path = os.path.join(scratch, *key.split("/"))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(raw)
        with (
            warnings.catch_warnings()
        ):  # zarr warns that v3 consolidation is not in the spec
            warnings.simplefilter("ignore")
            zarr.consolidate_metadata(scratch, zarr_format=fmt)
        with open(os.path.join(scratch, name), "rb") as f:
            return {name: f.read()}
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def _documents(metas: dict[str, bytes], geo: dict | None = None) -> dict[str, bytes]:
    """The metadata documents an export carries: the store's per-node documents (without any
    consolidated copy; ``store_documents`` already dropped them), float ``_FillValue``
    attributes in xarray's form, and the consolidated metadata made again from those.
    ``geo`` maps an array path to its GeoZarr attributes (``_geozarr.geo_for``); they are
    merged into that array's document before the consolidated metadata is made, so it carries
    them."""
    from databricks.labs.gbx.zarr._geozarr import merge_attributes

    docs = {
        key: _fill_form(raw) if key.rpartition("/")[2] == "zarr.json" else raw
        for key, raw in metas.items()
    }
    for path, attrs in (geo or {}).items():
        key = f"{path}/zarr.json"
        doc = json.loads(docs[key])
        doc["attributes"] = merge_attributes(doc.get("attributes") or {}, attrs)
        docs[key] = json.dumps(doc).encode()
    docs.update(_consolidated(docs))
    return docs


def _write_documents(to_path: str, docs: dict[str, bytes], write_id: str) -> None:
    """Every document, each through a temp name and a rename. The arrays' go first, together
    (each is a small file, and on a Volume every create and rename costs a round trip, so a
    store of a few arrays would wait a second or two for them one by one), then the root's,
    and the document that makes the root a group the very last: a reader that finds it finds
    the objects."""
    from concurrent.futures import ThreadPoolExecutor

    def path(key: str) -> str:
        return os.path.join(to_path, *key.split("/"))

    nested = [k for k in sorted(docs) if "/" in k]
    if len(nested) > 1:
        with ThreadPoolExecutor(min(8, len(nested))) as pool:
            for f in [
                pool.submit(_atomic_write, path(k), [docs[k]], write_id) for k in nested
            ]:
                f.result()  # the first failure ends the write, as the one-by-one loop did
    else:
        for k in nested:
            _atomic_write(path(k), [docs[k]], write_id)
    roots = sorted(
        (k for k in docs if "/" not in k),
        key=lambda k: (k in ("zarr.json", ".zgroup"), k),
    )
    for k in roots:
        _atomic_write(path(k), [docs[k]], write_id)


# --- the two methods --------------------------------------------------------------------


def _copy(spark, src, units, docs, to_path: str, write_id: str) -> None:
    existed = os.path.isdir(to_path)
    os.makedirs(to_path, exist_ok=True)
    try:
        if units:
            needed = {u["array"] for u in units if u["how"] == "assemble"}
            cfg = _CopyConfig(
                root=to_local_path(src.root),
                base_root=to_local_path(src.base_root) if src.base_root else None,
                to=to_path,
                arrays={a: src.arrays[a] for a in needed},
            )
            frame = _work_frame(spark, _batches(units)).mapInArrow(
                _copy_task(cfg), _REPORT_DDL
            )
            _verify(to_path, units, frame.toArrow())
        _write_documents(to_path, docs, write_id)
    except BaseException:
        _discard(to_path, remove_dir=not existed)
        raise


def _absolute(src, row: dict) -> str:
    """The bare path of the file a row names, which must lie under the store's roots."""
    external = (row["origin"] or "gbx") == "external" and src.base_root
    roots = [
        os.path.normpath(os.path.abspath(to_local_path(r)))
        for r in (src.root, src.base_root)
        if r
    ]
    base = os.path.normpath(
        os.path.abspath(to_local_path(src.base_root if external else src.root))
    )
    file = row["file"]
    path = os.path.normpath(file if os.path.isabs(file) else os.path.join(base, file))
    if not any(_within(path, r) for r in roots):
        raise ZarrStoreDrift(
            f"manifest file {file!r} resolves outside the store root {' or '.join(roots)}",
            fix="correct the row or run gbx_zarr_sync; a manifest may only point at "
            "files under the store root or, for a registered store, its base root",
        )
    return path


def _reference(
    table: str, src, units, docs, to_path: str, write_id: str, reach=FUSE
) -> None:
    folded = [u for u in units if u["how"] == "assemble"]
    if folded:
        shown = ", ".join(f"{u['array']}/{u['key']}" for u in folded[:3])
        raise ZarrUnsupported(
            f"{len(folded)} shard(s) of {table} are not one contiguous region: chunk rows "
            f"lie over the shard, or stand in for it (e.g. {shown}), and a reference names "
            "one range per key",
            fix=_OPTIMIZE_FIX,
        )
    refs: dict[str, object] = {key: raw.decode() for key, raw in docs.items()}
    for u in units:
        row = u["rows"][0]
        where = _absolute(src, row)
        refs[f"{u['array']}/{u['key']}"] = [
            reach.url_of(where) if reach.is_direct else where,
            int(row["offset"]),
            int(row["length"]),
        ]
    payload = json.dumps({"version": 1, "refs": refs}, separators=(",", ":"))
    _atomic_write(to_path, [payload.encode()], write_id)


def _open_version(spark, source: str, version_as_of):
    """``(props, src)`` of the manifest table ``source`` at the pinned version: the table must be a store
    GeoBrix keeps files for, and a version that is gone raises before anything is written.
    """
    props = M.read_props(spark, source, need_file=True)
    require_geobrix_files(source, props.file_mode, "export")
    return props, _open_table(spark, source, version_as_of, None)


def _version_units(spark, source: str, props, src) -> list[dict]:
    """The objects of the version ``src`` is pinned to (``_units``), their files checked."""
    label = src.snap.version if src.snap.tag is None else f"tag:{src.snap.tag}"
    rows = M.read_rows(spark, src.snap, kinds=["shard", "chunk"])
    known = pa.array(sorted({*src.arrays, *src.unsupported}), pa.string())
    rows = rows.filter(pc.is_in(rows.column("array"), value_set=known))
    _require_files(
        rows.select(["file", "origin", "identity"]), props, source, label, verb="export"
    )
    return _units(rows)


def _geozarr_attributes(src, geozarr) -> dict[str, dict]:
    """The GeoZarr attributes of each gridded array of the Zarr v3 store ``src`` (path -> attributes), from the
    coordinate values it holds (small 1-D reads). A Zarr v2 store has none (``geozarr=True`` refuses it).
    """
    if geozarr is False:
        return {}
    if ".zgroup" in src.metas or any(k.endswith("/.zarray") for k in src.metas):
        if geozarr is True:
            raise ValueError(
                "geozarr=True but the store is Zarr v2. Fix: GeoZarr needs Zarr v3; leave "
                "geozarr unset to copy the v2 store as it is."
            )
        return {}
    paths = [p for p in coordinate_paths(src.metas) if p in src.arrays]
    geo, skipped = geo_for(src.metas, _read_coordinates(src, paths))
    require_all(geozarr, skipped)
    return geo


_LOG = logging.getLogger(__name__)

# --- the zip snapshot -------------------------------------------------------------------

# ``b"".join`` of the parts of an object holds the parts and the joined bytes together, so the byte gate counts
# such an entry twice
_JOIN_FACTOR = 2
_DOC_NAMES = frozenset({"zarr.json", ".zarray", ".zgroup", ".zattrs", ".zmetadata"})


def _entry_name(array: str, key: str) -> str:
    """The canonical key of an object in the zip (``<array>/<key>``); a key that leaves the store is refused."""
    _object_path("", array, key)
    return "/".join(p for p in (*array.split("/"), *key.split("/")) if p)


def _checked(parts, expected: int, name: str):
    """``parts`` as they come, then a ``ZarrError`` if they were not ``expected`` bytes in all."""
    n = 0
    for part in parts:
        n += len(part)
        yield part
    if n != expected:
        raise ZarrError(
            f"the object {name} read {n} bytes of the {expected} the manifest records",
            fix="run gbx_zarr_sync if the store changed outside GeoBrix, then export again to a new path",
        )


def _table_entries(src, units: list[dict], stores: list) -> list[tuple]:
    """``(name, reader)`` for each object of a table's version, in key order. A shard made of chunk rows is
    assembled (without decoding) as it is written; ``stores`` collects the stores to close afterwards.
    """
    from databricks.labs.gbx.zarr import _zip

    reader = FuseRangeReader(
        to_local_path(src.root),
        base_root=to_local_path(src.base_root) if src.base_root else None,
    )
    held: dict[str, ManifestStore] = {}
    for array in sorted({u["array"] for u in units if u["how"] == "assemble"}):
        rows = [
            {**r, "array": array}
            for u in units
            if u["how"] == "assemble" and u["array"] == array
            for r in u["rows"]
        ]
        held[array] = ManifestStore({}, rows, reader, {array: src.arrays[array]})
        stores.append(held[array])
    out = []
    for u in units:
        name = _entry_name(u["array"], u["key"])
        if u["how"] == "copy":
            row = u["rows"][0]

            def parts(row=row, name=name):
                return _checked(_windows(reader, row), int(row["length"]), name)

        else:
            store = held[u["array"]]
            shard = store._virtual_shard(name) if name in store._shards else None
            if shard is None or not any(r for r in shard.chunks.values()):
                continue  # nothing is left of the shard: no object

            def parts(shard=shard):
                return _stream(shard, reader)

        if u["size"] <= _zip.INLINE:
            out.append(
                (
                    name,
                    _zip.Sized(
                        _JOIN_FACTOR * u["size"],
                        lambda parts=parts: b"".join(parts()),
                    ),
                )
            )
        else:
            out.append((name, _zip.Streamed(u["size"], parts)))
    return out


def _plain_entries(root: str, timings: dict | None = None):
    """``(name, reader)`` for each object file of the plain store at ``root`` in key order, as a generator. The
    folders are listed on a pool through ``ds/_listing`` (on a Volume a folder read costs about 25 ms, so a
    store of hundreds of chunk folders took seconds to list one after another), then the keys are sorted as
    before. The documents are the zip's own, and a name that starts with a dot (a scratch directory, a lock) is
    not part of the store. ``timings`` gets ``list_s``, the time of the listing."""
    from databricks.labs.gbx.zarr import _zip

    t0 = time.perf_counter()
    try:
        found = list_files(
            root,
            recursive=True,
            raise_on_empty=False,
            skip=lambda name: name.startswith("."),
            threads=_zip.READ_THREADS,
        )
    except OSError as exc:
        raise ZarrError(
            f"the store {root} could not be listed completely ({type(exc).__name__}: {exc}); a snapshot "
            "made without one of its folders would silently lack chunks",
            fix="make sure every folder of the store is readable and that nothing removes or renames "
            "one while the export runs, then export again to a new path",
        ) from exc
    keys = sorted(
        os.path.relpath(f, root).replace(os.sep, "/")
        for f in found
        if os.path.basename(f) not in _DOC_NAMES
    )
    if timings is not None:
        timings["list_s"] = round(time.perf_counter() - t0, 3)
    for key in keys:
        yield key, _zip.local_entry(os.path.join(root, *key.split("/")))


def _document_entries(docs: dict[str, bytes]) -> list[tuple]:
    """The documents as entries: each node's, then the root's last (the document that makes the root a group
    the very last, as in a copy), so a reader that finds it finds the objects."""
    nested = sorted(k for k in docs if "/" in k)
    roots = sorted(
        (k for k in docs if "/" not in k),
        key=lambda k: (k in ("zarr.json", ".zgroup"), k),
    )
    return [(k, lambda raw=docs[k]: raw) for k in [*nested, *roots]]


def _remove_partial(path: str, to: str, cause: BaseException) -> None:
    """Remove the file a failed zip write left. A failed write still closes the zip with a central directory,
    so the file reads as a good, shorter snapshot: when it cannot be removed that is said, not hidden.
    """
    try:
        os.unlink(path)
    except FileNotFoundError:
        return
    except OSError as exc:
        raise ZarrError(
            f"the zip snapshot failed ({type(cause).__name__}: {cause}) and the partial file {to} could not "
            f"be removed ({exc}); it opens as a valid zip that holds only some of the objects",
            fix=f"remove {to} by hand before anything reads it, then export again to a new path",
        ) from cause


def _zip_export(spark, source: str, to: str, path: str, version_as_of, geozarr) -> dict:
    """``method="zip"``: the entries are listed and the documents made before the file is opened, so a refusal
    leaves nothing behind; an error while writing removes the partial file."""
    import itertools

    from databricks.labs.gbx.zarr import _zip
    from databricks.labs.gbx.zarr._read import _open_source, store_documents

    stores: list = []
    t_start = time.perf_counter()
    timings: dict = {}
    try:
        is_table = classify_source(source) == "table"
        if is_table:
            props, src = _open_version(spark, source, version_as_of)
            units = _version_units(spark, source, props, src)
            blocked = sorted(
                {u["array"] for u in units if u["how"] == "assemble"} - set(src.arrays)
            )
            if blocked:
                raise ZarrUnsupported(
                    f"array {blocked[0]!r} cannot be exported: {src.unsupported[blocked[0]]}, and "
                    "its shards are made of chunk rows that would have to be assembled",
                    fix="convert the array to a numeric dtype, or export a version where its "
                    "shards are whole",
                )
            geo = _geozarr_attributes(src, geozarr)
            docs = _documents(src.metas, geo)
            t_list = time.perf_counter()
            objects = iter(_table_entries(src, units, stores))
            timings["list_s"] = round(time.perf_counter() - t_list, 3)
        else:
            src = _open_source(spark, source, "path", version_as_of, None)
            here = os.path.realpath(os.path.dirname(path) or ".")
            if _within(here, os.path.realpath(src.root)):
                raise ValueError(
                    f"{to} lies inside the store {source}, and the snapshot would list itself. "
                    "Fix: pass a path outside the store, such as a sibling directory."
                )
            geo = _geozarr_attributes(src, geozarr)
            docs = _documents(store_documents(dict(src.metas)), geo)
            objects = _plain_entries(src.root, timings)
        entries = itertools.chain(objects, _document_entries(docs))
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        try:
            raw = open(
                path, "xb"
            )  # a file that appeared since the check is never touched
        except FileExistsError as exc:
            raise ValueError(
                f"{to} exists. Fix: pass a new path; a snapshot is never overwritten."
            ) from exc
        # a table's entries are made above, so its listing is inside this stretch; a path's is lazy, inside the write
        opened = time.perf_counter() - t_start
        timings["open_s"] = round(opened - (timings["list_s"] if is_table else 0.0), 3)
        try:
            with raw:
                entries_n, size = _zip.write_zip(raw, entries, timings=timings)
        except BaseException as exc:
            _remove_partial(path, to, exc)
            raise
    finally:
        for store in stores:
            store.close()
    timings["total_s"] = round(time.perf_counter() - t_start, 3)
    _LOG.info(
        "zip export %s: %d entries, %d bytes; open %.2fs, list %.2fs, read wait %.2fs, write %.2fs, close %.2fs, total %.2fs",
        to,
        entries_n,
        size,
        timings.get("open_s", 0.0),
        timings.get("list_s", 0.0),
        timings.get("read_wait_s", 0.0),
        timings.get("write_s", 0.0),
        timings.get("close_s", 0.0),
        timings["total_s"],
    )
    return {"path": to, "entries": entries_n, "bytes": size, "seconds": timings}


@overload
def gbx_zarr_export(
    spark,
    source: str,
    to: str,
    *,
    method: Literal["zip"],
    version_as_of=None,
    access: str = "auto",
    geozarr: bool | None = None,
) -> dict: ...


@overload
def gbx_zarr_export(
    spark,
    source: str,
    to: str,
    *,
    method: Literal["copy", "reference"] = "copy",
    version_as_of=None,
    access: str = "auto",
    geozarr: bool | None = None,
) -> str: ...


@overload
def gbx_zarr_export(
    spark,
    source: str,
    to: None = None,
    *,
    method: Literal["publish"],
    version_as_of: None = None,
    access: str = "auto",
    geozarr: bool | None = None,
) -> int: ...


def gbx_zarr_export(
    spark,
    source: str,
    to: str | None = None,
    *,
    method: str = "copy",
    version_as_of=None,
    access: str = "auto",
    geozarr: bool | None = None,
) -> str | int | dict:
    """Export a version of the store whose manifest table is ``source``.

    Returns the path ``to`` (a ``str``) for ``method="copy"`` and ``"reference"``, a ``dict`` for
    ``"zip"`` (``path``, ``entries`` and ``bytes``), and the
    version of the base store's new commit (an ``int``, as ``gbx_zarr_write`` and the other
    maintenance calls return a version) for ``"publish"``, which has no ``to``.

    ``method="copy"`` writes a plain Zarr store (the store's own format, canonical keys,
    consolidated metadata) into the directory ``to``, which must not exist or be empty
    (``ValueError``). The cluster's tasks write the objects, so ``to`` must be a path every
    node sees: a ``/Volumes`` path (``ValueError`` before any task runs for a path local to
    the driver, unless the session is single-node). Any tool that reads the store's format opens it
    (a GDAL before 3.13 cannot read the sharded v3 stores with ``crc32c`` that ``gbx_zarr_write``
    makes). Shards that are already standard shards are copied as bytes; chunk rows are
    assembled into shards without decoding; deleted chunks and shards are left out, so readers
    see the fill value. Float ``_FillValue`` attributes of Zarr v3 arrays are written in the
    form xarray reads. If the copy fails nothing is left in ``to``.

    ``method="reference"`` writes the kerchunk (version 1) JSON file ``to`` (a ``.json``
    path): the metadata as strings and each shard or chunk as ``[absolute_path, offset,
    length]`` into the store's own files, so nothing is copied; open it with fsspec's
    ``reference`` file system (``xarray.open_zarr("reference://", storage_options={"fo":
    to})``). It is JSON only, about 100 bytes per object (a million shards: about 100 MB).
    **The reading compute needs fsspec 2024.12.0 or later.** Databricks runtimes preinstall
    2023.5.0, which cannot open a reference: it fails with ``ReferenceNotReachable``
    ("'LocalFileSystem' object has no attribute '_cat_file'"). Upgrade fsspec where the
    reference is read (``%pip install "fsspec>=2024.12.0"``); GeoBrix does not pin it, since
    the runtime shares fsspec with s3fs, gcsfs and adlfs. 2024.10.0 and older fail, 2024.12.0
    and newer open it (measured with zarr 3.4 and xarray 2026.9, local paths).
    Every shard must be one region: after chunk rows were written over it, run
    ``gbx_zarr_optimize`` first (``ZarrUnsupported`` otherwise). The paths are the bare
    ``/Volumes`` paths for ``access="auto"`` and ``"fuse"``, so a reference reads the same on
    every compute. ``access="direct"`` writes the cloud URL of each file instead (``s3://``,
    ``abfss://``, ``gs://``), from the Volume's location in Unity Catalog, for readers
    outside Databricks that bring their own credentials; where Unity Catalog will not vend
    credentials for the Volume (Serverless, no permission, a path that is not on a Volume) it
    raises ``ZarrAccessUnavailable``, as in ``gbx_zarr_read``. The
    reference points at the pack files of the pinned version, and vacuum can delete them:
    tag the version with ``gbx_zarr_tag`` to keep them.

    ``access="direct"`` asks Unity Catalog for credentials on the driver only, to find the
    cloud location of the Volume. No credentials go to the executors, and none are written
    to the reference file.

    ``method="publish"`` runs ``gbx_zarr_sync.publish`` for a writable registered store and
    returns the version it committed; it takes neither ``to`` nor ``version_as_of``.

    ``version_as_of`` (an int or ``"tag:<name>"``) pins the version exported (default: the
    latest). A version that vacuum removed, or whose files are gone, raises
    ``ZarrVersionUnavailable`` before anything is written.

    ``method="zip"`` (since 0.6.2) writes one ``.zip`` snapshot ``to`` (it must end in ``.zip`` and must
    not exist: ``ValueError``, a snapshot is never overwritten). ``source`` is the manifest table of a store
    (pinned by ``version_as_of``, with the GeoZarr attributes of a copy) or, for ``zip`` only, the path of a
    plain Zarr store, a pyramid for instance (a plain store has no versions). Every object is an entry at its
    canonical key, stored without compression (chunks are compressed already); the documents follow, with the
    consolidated metadata in the root ``zarr.json``, which is the last entry. ``zarr.storage.ZipStore`` opens
    the file, and GDAL opens it as ``ZARR:"/vsizip/<to>"``, in place; a snapshot of one file is a single value
    to share, to keep as a row of a ``FILE`` table or to put on a Volume. It returns
    ``{"path": to, "entries": n, "bytes": b, "seconds": {...}}`` (``bytes`` is the content, before the zip's own headers; ``seconds`` has ``open_s``, ``list_s``, ``read_wait_s``, ``write_s``, ``close_s`` and ``total_s``, also logged at INFO; a folder of a plain store that cannot be read fails the export with a ``ZarrError`` and a ``Fix:`` rather than leaving its chunks out).
    The driver writes the file as one sequential stream with no seek, so it suits a Volume, and a thread
    pool reads the next objects while one is written; the speed is that of one writer, not of the cluster.
    A failure, or ``geozarr=True`` for a Zarr v2 store (``ValueError``), leaves no file. **On a SQL
    warehouse:** export is a notebook or job step, like every build; a warehouse cannot run it, and it cannot
    read the bytes of the zip. A warehouse sees only tables, so list the snapshots in a table (one row each,
    the ``to`` path as a column, or the ``.zip`` as a ``FILE`` column where the workspace has that type) and
    query that table; the path or the file's metadata is visible there, the content is not.

    **GeoZarr (since 0.6.2).** A ``method="copy"`` or ``"zip"`` of a Zarr v3 store carries GeoZarr 1.0
    ``proj:`` and ``spatial:`` attributes on each gridded array (two spatial dimensions on a
    regular grid), merged into the copy's array documents and its consolidated metadata, so
    GDAL 3.13, QGIS and the GeoZarr web clients find the CRS and the grid. The store's own
    documents are not changed. ``geozarr=None`` (the default) writes them where they apply and
    logs an array that gets none at INFO; ``True`` raises ``ValueError`` where they cannot
    apply (a Zarr v2 store, an irregular grid, ``method="reference"`` or ``"publish"``);
    ``False`` writes none. A copy of a Zarr v2 store stays v2 and gets none.
    """
    _check_arguments(source, to, method, version_as_of, access, geozarr)
    if method == "publish":
        return publish(spark, source)
    if method == "zip":
        path = _zip_path(to)
        _check_zip_target(path, to)
        return _zip_export(spark, source, to, path, version_as_of, geozarr)
    path = to_local_path(to)
    if method == "copy":
        _check_shared_target(spark, path, to)
        _check_copy_target(path, to)
    else:
        _check_reference_target(path, to)
    props, src = _open_version(spark, source, version_as_of)
    reach = FUSE
    if method == "reference" and access == "direct":
        # the cloud location of each file comes from Unity Catalog (nothing is read here)
        reach = resolve_access(
            spark,
            src.root,
            access="direct",
            operation="READ_VOLUME",
            also=[src.base_root] if src.base_root else [],
        )
    units = _version_units(spark, source, props, src)
    geo = _geozarr_attributes(src, geozarr) if method == "copy" else {}
    docs = _documents(src.metas, geo)
    write_id = uuid.uuid4().hex  # the temp-name token of the files this export writes
    if method == "reference":
        _reference(source, src, units, docs, path, write_id, reach)
        return to
    blocked = sorted(
        {u["array"] for u in units if u["how"] == "assemble"} - set(src.arrays)
    )
    if blocked:
        raise ZarrUnsupported(
            f"array {blocked[0]!r} cannot be copied: {src.unsupported[blocked[0]]}, and "
            "its shards are made of chunk rows that would have to be assembled",
            fix="convert the array to a numeric dtype, or export a version where its "
            "shards are whole",
        )
    _copy(spark, src, units, docs, path, write_id)
    return to
