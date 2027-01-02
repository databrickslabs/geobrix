"""``gbx_zarr_read``: a Zarr store, or a cut of one, as Spark blocks or a table.

The read is planned on the driver and run in tasks:

1. Resolve the source. A table is a managed or registered store: one Delta version of its
   manifest is pinned and everything below comes from that version. A path is a plain
   store and reads whatever bytes are there.
2. Read the array documents and the coordinate arrays (small, read whole), turn ``sel``
   (labels) and ``isel`` (positions) into index ranges, and find the inner chunks they
   touch.
3. Fetch only the manifest rows of the touched shards, and pack the chunks into work units
   that fit the memory budget (``_plan``).
4. The units are the rows of a DataFrame (one per unit, one per partition) that
   ``mapInArrow`` runs: each task rebuilds its store from its own unit's rows alone, reads
   each chunk's selected cells, decodes them, and emits Arrow batches. No task needs a
   session or the manifest table, and what is sent to every task does not grow with the
   number of units (the labels it carries are those of the selection).

``output="blocks"`` returns one row per (variable, touched chunk, selected sub-box): the
decoded cells as C-order bytes with their position in the array (``BLOCKS_SCHEMA``).
``output="table"`` returns one row per selected cell with a column per dimension and per
variable. Both pin the snapshot, so a read is consistent whatever commits meanwhile.

``output="tiles"`` returns GeoBrix tiles (``_tiles.py``): the driver plans their windows and
the manifest rows behind them, and tasks make the tile rows from that plan (``spark.range``
of tile numbers into ``mapInArrow``), so no tile passes through the driver.
"""

from __future__ import annotations

import dataclasses
import functools
import itertools
import json
import logging
import math
import os
import re
import weakref
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import numpy as np
import pyarrow as pa

from databricks.labs.gbx.zarr._access import (
    FUSE,
    AccessConfig,
    bounded_closure,
    reader_for,
    resolve_access,
)
from databricks.labs.gbx.zarr._meta import (
    NODE_DOCS,
    ArrayMeta,
    _check_mask_flag,
    byte_probe,
    cf_decode,
    cf_unpack,
    decode_coord,
    dimension_roles,
    fill_decodes_missing,
    is_duration_coord,
    is_text_coord,
    is_text_document,
    is_time_coord,
    isolate_unreadable_groups,
    parse_v2,
    parse_v3,
    text_codec_refusal,
    text_labels,
)
from databricks.labs.gbx.zarr._plan import (
    Unit,
    boxes_of,
    keys_of_boxes,
    plan_units,
    row_unit_key,
    rows_for_boxes,
    unit_key,
)
from databricks.labs.gbx.zarr._select import (
    AxisSel,
    _axis_of,
    _parse_iso,
    resolve,
    touched_chunks,
)
from databricks.labs.gbx.zarr._spans import span
from databricks.labs.gbx.zarr.errors import (
    ZarrAccessUnavailable,
    ZarrError,
    ZarrGridMismatch,
    ZarrStoreDrift,
    ZarrUnsupported,
    ZarrVersionUnavailable,
)

__all__ = [
    "BLOCKS_SCHEMA",
    "gbx_zarr_read",
    "block_to_numpy",
    "block_to_xarray",
    "check_access",
    "check_version_args",
    "classify_source",
    "parse_documents",
    "store_documents",
]

_LOG = logging.getLogger(__name__)

BLOCKS_SCHEMA = (
    "variable STRING, dims ARRAY<STRING>, start ARRAY<BIGINT>, stop ARRAY<BIGINT>, "
    "coord_start ARRAY<STRING>, coord_stop ARRAY<STRING>, dtype STRING, "
    "shape ARRAY<BIGINT>, data BINARY, fill_value STRING, attrs STRING"
)
_BLOCKS_ARROW = pa.schema(
    [
        ("variable", pa.string()),
        ("dims", pa.list_(pa.string())),
        ("start", pa.list_(pa.int64())),
        ("stop", pa.list_(pa.int64())),
        ("coord_start", pa.list_(pa.string())),
        ("coord_stop", pa.list_(pa.string())),
        ("dtype", pa.string()),
        ("shape", pa.list_(pa.int64())),
        ("data", pa.binary()),
        ("fill_value", pa.string()),
        ("attrs", pa.string()),
    ]
)

_OUTPUTS = ("blocks", "tiles", "table")
_ACCESS = ("auto", "fuse", "direct")
_SOURCE_TYPES = ("auto", "path", "table")
_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.\-]*:/")
_BATCH_ROWS = 64  # blocks per Arrow batch
_TABLE_BATCH_ROWS = 65536  # cells per Arrow batch of a table read
_BATCH_SHARE = 4  # a batch holds at most this fraction of the decoded-memory budget
_READ_THREADS = 8  # boxes a task reads at once
_CONSOLIDATED = "consolidated_metadata"
# attributes cf_decode consumes: a decoded block no longer carries them
_PACKING_ATTRS = ("scale_factor", "add_offset", "_FillValue", "missing_value")
_TIME_ATTRS = ("units", "calendar")
_ROWS = ("shard", "chunk")


def classify_source(source: str, source_type: str = "auto") -> str:
    """``"path"`` or ``"table"``.

    ``auto`` takes a string that starts with ``/`` or has a URI scheme (``dbfs:/``,
    ``file:/``, ``s3://``) for a path and anything else for a table name.
    """
    if source_type not in _SOURCE_TYPES:
        raise ValueError(
            f"source_type must be one of {_SOURCE_TYPES}, got {source_type!r}. "
            "Fix: pass 'auto', 'path' or 'table'."
        )
    if not isinstance(source, str) or not source.strip():
        raise ValueError(
            "source must be a table name or a store path. "
            "Fix: pass the manifest table of a store, or the path of a Zarr store."
        )
    if source_type != "auto":
        return source_type
    text = source.strip()
    return "path" if text.startswith("/") or _SCHEME.match(text) else "table"


def check_access(access) -> None:
    """Refuse an ``access`` that is not ``"auto"``, ``"fuse"`` or ``"direct"``. Whether
    direct access is available is decided later, by ``source_access`` (``resolve_access``).
    """
    if access not in _ACCESS:
        raise ValueError(
            f"access must be one of {_ACCESS}, got {access!r}. "
            "Fix: pass 'auto', 'fuse' or 'direct'."
        )


def plain_direct_error(root: str) -> ZarrAccessUnavailable:
    return ZarrAccessUnavailable(
        f"direct storage access applies to the files of a managed or registered store; "
        f"the plain store {root} is read through its path (FUSE only)",
        fix="register the store with gbx_zarr_register to use direct access, or use "
        'access="auto" or "fuse"',
    )


def source_access(spark, src, access: str, *, operation: str = "READ_VOLUME"):
    """The ``AccessConfig`` the tasks read ``src`` with (``resolve_access`` on the driver).

    The files of a managed or registered store are read through ``resolve_access``: direct
    when the credentials can be had and ``access`` is not ``"fuse"``. A plain store is read
    by zarr itself from its path, so ``"direct"`` has nothing to apply to and raises
    ``ZarrAccessUnavailable``; ``"auto"`` reads the path, and no credentials are asked for.
    """
    if src.kind == "plain":
        if access == "direct":
            raise plain_direct_error(src.root)
        return FUSE
    return resolve_access(
        spark,
        src.root,
        access=access,
        operation=operation,
        also=[src.base_root] if src.base_root else [],
    )


def check_version_args(version_as_of, timestamp_as_of) -> None:
    if version_as_of is not None and timestamp_as_of is not None:
        raise ValueError(
            "pass version_as_of or timestamp_as_of, not both. "
            "Fix: name the version one way."
        )


def _budget_bytes() -> int:
    """Decoded bytes a task may hold: the same table ``raster_gbx`` sizes its tiles by."""
    from databricks.labs.gbx.pyrx.core.budget import decoded_budget_bytes

    return decoded_budget_bytes("auto")


_CLUSTER_TAGS = "spark.databricks.clusterUsageTags."


def _task_slots(spark) -> int:
    """Tasks the session can run at once, as far as a conf says so (``1`` when none does).

    Reads session confs only, so it is safe on Spark Connect (Serverless), where there is no
    ``sparkContext``: ``spark.default.parallelism`` (a classic cluster sets it to its cores),
    else ``spark.executor.cores`` x ``spark.executor.instances``, else the ``N`` of a
    ``local[N]`` master (``local[*]``: this machine's cores), else the worker count a
    Databricks cluster publishes (``clusterWorkers``, or ``clusterTargetWorkers`` while it
    scales) times the cores of a worker. A Databricks job cluster sets none of the first
    three, so the tags are what a planner sees there. No tag names the cores of a worker:
    they are taken as this driver's when the worker and driver node types are the same
    (``clusterNodeType`` and ``driverNodeType``); a cluster of mixed types counts as unknown.
    A conf Spark Connect does not expose, or one that is not a number, counts as absent;
    this never raises.
    """
    return _slots_and_source(spark)[0]


def slots_source(spark) -> str:
    """Where ``_task_slots`` got its number: ``parallelism`` (``spark.default.parallelism``),
    ``executors`` (``spark.executor.cores`` x instances), ``local`` (the ``local[N]`` master),
    ``cluster-tags`` (the workers a Databricks cluster publishes) or ``fallback`` (no conf
    said, so ``1``). The bench records it beside the slot count."""
    return _slots_and_source(spark)[1]


_SLOT_CONFS = (
    "spark.default.parallelism",
    "spark.executor.cores",
    "spark.executor.instances",
    "spark.master",
    _CLUSTER_TAGS + "clusterWorkers",
    _CLUSTER_TAGS + "clusterTargetWorkers",
    _CLUSTER_TAGS + "clusterNodeType",
    _CLUSTER_TAGS + "driverNodeType",
)


# session -> the slot confs its server refuses to read (_refused_confs)
_REFUSED_CONFS: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()
# the key the refusal names, bare or in quotes or backticks, on the same line or a later one
_NOT_AVAILABLE = re.compile(
    r"CONFIG_NOT_AVAILABLE.*?Configuration [`\"']?([^\s`\"']+)[`\"']? is not available",
    re.S,
)


def _refused_confs(spark) -> set | None:
    """The slot confs this session's server refuses to read (Serverless refuses every one
    of them, ``CONFIG_NOT_AVAILABLE``), learned once a session so that a later read asks for
    none of them: an allow-list does not change while a session lives. ``None`` for a
    session that takes no weak reference (nothing can be kept for it)."""
    from databricks.labs.gbx._gdal_policy import real_session

    try:
        return _REFUSED_CONFS.setdefault(real_session(spark), set())
    except TypeError:
        return None


def _connect_confs(spark, keys, refused: set) -> dict | None:
    """``keys`` of a Spark Connect session in one Config call, as ``spark.conf.get(key,
    None)`` gives each (a key that is not set is ``None``); ``None`` on any other session.
    Each ``spark.conf.get`` is a round trip of its own.

    The server refuses the whole call when it refuses one key, and names the key: that key
    joins ``refused`` and the call is made again without it. A refusal that names no key
    returns ``None``, and each conf is then asked for on its own.
    """
    try:
        from databricks.labs.gbx.manager.capabilities import is_connect

        if not is_connect(spark):
            return None
        from pyspark.sql.connect import proto
    except Exception:  # noqa: BLE001
        return None
    asked = [k for k in keys if k not in refused]
    while asked:
        op = proto.ConfigRequest.Operation(
            get_with_default=proto.ConfigRequest.GetWithDefault(
                pairs=[proto.KeyValue(key=k) for k in asked]
            )
        )
        try:
            got = dict(spark.client.config(op).pairs)
        except Exception as e:  # noqa: BLE001 - learn the refused key, or give up
            named = _NOT_AVAILABLE.search(str(e))
            if named is None or named.group(1) not in asked:
                return None
            refused.add(named.group(1))
            asked.remove(named.group(1))
            continue
        return {k: got.get(k) for k in keys}
    return {k: None for k in keys}


def _slots_and_source(spark) -> tuple[int, str]:
    kept = _refused_confs(spark)
    refused = set() if kept is None else kept
    # one Config call on Spark Connect, where each conf is a round trip; not where the
    # refusals it learns could not be kept (it would learn them again at every read)
    batch = None if kept is None else _connect_confs(spark, _SLOT_CONFS, refused)

    def conf(key: str):
        if key in refused:
            return None
        if batch is not None and key in batch:
            return batch[key]
        try:
            return spark.conf.get(key, None)
        # a conf the session refuses is just not there
        except Exception as e:  # noqa: BLE001
            if "CONFIG_NOT_AVAILABLE" in str(e):
                refused.add(key)
            return None

    def count(text) -> int:
        try:
            return max(0, int(str(text).strip()))
        except (TypeError, ValueError):
            return 0

    if n := count(conf("spark.default.parallelism")):
        return n, "parallelism"
    if cores := count(conf("spark.executor.cores")):
        return cores * max(1, count(conf("spark.executor.instances"))), "executors"
    master = str(conf("spark.master") or "")
    if master.startswith("local"):
        inside = master.partition("[")[2].partition("]")[0].partition(",")[0].strip()
        if inside == "*":
            return os.cpu_count() or 1, "local"
        return count(inside) or 1, "local"
    workers = count(conf(_CLUSTER_TAGS + "clusterWorkers")) or count(
        conf(_CLUSTER_TAGS + "clusterTargetWorkers")
    )
    if workers:
        worker_type = conf(_CLUSTER_TAGS + "clusterNodeType")
        driver_type = conf(_CLUSTER_TAGS + "driverNodeType")
        if not (worker_type and driver_type and worker_type != driver_type):
            return workers * (os.cpu_count() or 1), "cluster-tags"
    return 1, "fallback"


# --- documents -----------------------------------------------------------------------


def store_documents(metas: dict[str, bytes]) -> dict[str, bytes]:
    """``metas`` as a store should serve them: with no consolidated metadata.

    Consolidated metadata (``.zmetadata``, or the ``consolidated_metadata`` block of a group's
    ``zarr.json``) is a copy of the per-node documents taken at some past moment. The
    per-node documents are the truth and a registered store can change under it, so a stale
    copy must never be served; a reader that opens a group then reads the per-node documents.
    """
    out = {}
    for key, raw in metas.items():
        name = key.rpartition("/")[2]
        if name == ".zmetadata":
            continue
        if name == "zarr.json":
            try:
                doc = json.loads(raw)
            except ValueError:
                out[key] = raw
                continue
            if isinstance(doc, dict) and _CONSOLIDATED in doc:
                doc = {k: v for k, v in doc.items() if k != _CONSOLIDATED}
                raw = json.dumps(doc).encode()
        out[key] = raw
    return out


def parse_documents(
    metas: dict[str, bytes],
) -> tuple[dict[str, ArrayMeta], dict[str, str]]:
    """``(arrays, unsupported)`` from the metadata documents of a store.

    ``arrays`` maps the path of each array GeoBrix can decode to its ``ArrayMeta``.
    ``unsupported`` maps the path of each one it cannot (a string coordinate, say, or a
    malformed document) to the reason. A parse failure of one array never fails the others:
    the array is named only when it is decoded. A group whose document is unreadable is
    not an array: the arrays under it are in ``unsupported`` for that cause instead
    (``isolate_unreadable_groups``).
    """
    arrays: dict[str, ArrayMeta] = {}
    unsupported: dict[str, str] = {}
    for key in sorted(metas):
        prefix, _, name = key.rpartition("/")
        if not prefix:
            continue  # the root group's documents
        try:
            if name == "zarr.json":
                doc = json.loads(metas[key])
                if doc.get("node_type") == "array":
                    arrays[prefix] = parse_v3(prefix, doc)
            elif name == ".zarray":
                zattrs = json.loads(metas.get(f"{prefix}/.zattrs", b"{}"))
                arrays[prefix] = parse_v2(prefix, json.loads(metas[key]), zattrs)
        except ZarrUnsupported as e:
            unsupported[prefix] = e.message
        except (KeyError, TypeError, ValueError, IndexError, AttributeError) as e:
            unsupported[prefix] = f"its metadata is malformed ({type(e).__name__}: {e})"
    isolate_unreadable_groups(metas, arrays, unsupported)
    return arrays, unsupported


# --- the source ----------------------------------------------------------------------


class _Watched(dict):
    """A map of a plain store's walk (arrays, unsupported arrays, or documents by store key) that tells a
    ``_register.ReadRecord`` which nodes a plan looks at (since 0.6.2): a key looked up, found or not, is a
    node used; anything that walks the whole map depends on every node; ``children`` scans one group.
    It reads like the dict it is."""

    def __init__(self, data, record, docs: bool = False):
        super().__init__(data)
        self._record = record
        self._docs = docs  # keys are store keys (``t2m/zarr.json``): the node is the key's parent

    def _use(self, key) -> None:
        if isinstance(key, str):
            self._record.use(key.rpartition("/")[0] if self._docs else key)

    def __getitem__(self, key):
        self._use(key)
        return dict.__getitem__(self, key)

    def get(self, key, default=None):
        self._use(key)
        return dict.get(self, key, default)

    def __contains__(self, key) -> bool:
        self._use(key)
        return dict.__contains__(self, key)

    def __iter__(self):
        self._record.use_all()
        return dict.__iter__(self)

    def __len__(self) -> int:
        self._record.use_all()
        return dict.__len__(self)

    def keys(self):
        self._record.use_all()
        return dict.keys(self)

    def values(self):
        self._record.use_all()
        return dict.values(self)

    def items(self):
        self._record.use_all()
        return dict.items(self)

    def children(self, group: str) -> dict:
        """The entries whose node is a child of ``group``: the group's listing and each of them are used."""
        self._record.use_children(group)
        out = {k: v for k, v in dict.items(self) if k.rpartition("/")[0] == group}
        for k in out:
            self._use(k)
        return out


def _children(arrays: dict, group: str) -> dict:
    """The arrays of ``arrays`` directly in ``group``."""
    if isinstance(arrays, _Watched):
        return arrays.children(group)
    return {k: v for k, v in arrays.items() if k.rpartition("/")[0] == group}


@dataclass
class _Source:
    """What the driver knows about a store: documents, arrays, and how to read its rows."""

    kind: str  # "table" | "plain"
    root: str  # where gbx-origin files live (a plain store: the store)
    base_root: str | None  # where a registered store's own files live
    metas: dict[str, bytes]
    arrays: dict[str, ArrayMeta]
    unsupported: dict[str, str]
    spark: object = None
    table: str | None = None
    snap: object = None
    pinned: bool = (
        False  # a version_as_of/timestamp_as_of read: a sync cannot change what it reads
    )
    record: object = (
        None  # a plain store's _register.ReadRecord, when the caller keeps one
    )
    # What this source has read of its pinned version, kept for the rest of the read: the
    # rows of an array read whole, by array, and the stored values of a coordinate array.
    # The version is pinned (snap.read_at), so they cannot change under the read. Not init
    # fields: dataclasses.replace gives a copy its own, empty ones.
    whole_rows: dict = dataclasses.field(
        default_factory=dict, init=False, repr=False, compare=False
    )
    coord_values: dict = dataclasses.field(
        default_factory=dict, init=False, repr=False, compare=False
    )
    # the version's manifest DataFrame, made once a read (read_rows(frames=...))
    frames: dict = dataclasses.field(
        default_factory=dict, init=False, repr=False, compare=False
    )

    def rows(self, meta: ArrayMeta, keys: list[str] | None) -> dict[str, list[dict]]:
        """The shard and chunk rows of ``meta``'s array, grouped by ``unit_key``; only the
        groups in ``keys`` (all of them for ``None``). Empty for a plain store."""
        return self.rows_of([(meta, keys)])[meta.name]

    def rows_of(self, wanted) -> dict[str, dict[str, list[dict]]]:
        """``rows(meta, keys)`` of each ``(meta, keys)`` in ``wanted``, by array name, in as few
        manifest queries as the key lists allow.

        Every Spark action costs a round trip (about a second on Serverless, whatever it
        reads), so the arrays asked for whole share one query, and so do the arrays asked
        for the same keys on the same key column (the variables of one grid). Each array still
        gets exactly the rows its own query would return. An array read whole once is served
        from what was read, for the rest of the read.

        RUST-REVISIT: NO CANDIDATE. The cost was round trips, not rows: tens of manifest rows
        a read, grouped in Python in well under a millisecond.
        """
        out: dict[str, dict[str, list[dict]]] = {}
        batches: dict[tuple, list[ArrayMeta]] = {}
        for meta, keys in wanted:
            if self.kind == "plain" or keys == []:
                out[meta.name] = {}
                continue
            if meta.name in self.whole_rows:
                out[meta.name] = _keyed(meta, self.whole_rows[meta.name], keys)
                continue
            column = None
            if keys is not None:
                column = "shard_keys" if meta.shard is not None else "keys"
                keys = tuple(keys)
            group = batches.setdefault((column, keys), [])
            if all(m.name != meta.name for m in group):
                group.append(meta)
        if not batches:
            return out
        from databricks.labs.gbx.zarr._manifest import read_rows

        for (column, keys), metas in batches.items():
            # always a pruned query: read_rows turns a long key list into a semi-join on the
            # cluster, so the driver never fetches rows it did not ask for
            kw = {} if column is None else {column: list(keys)}
            if self.spark is not None:
                kw["frames"] = self.frames
            with span("rows"):
                table = read_rows(
                    self.spark,
                    self.snap,
                    kinds=list(_ROWS),
                    arrays=[m.name for m in metas],
                    **kw,
                )
                by_name = {m.name: m for m in metas}
                wanted_keys = None if keys is None else set(keys)
                found: dict[str, dict[str, list[dict]]] = {m.name: {} for m in metas}
                for row in table.to_pylist():
                    meta = by_name[row["array"]]
                    key = row_unit_key(meta, row)
                    if wanted_keys is None or key in wanted_keys:
                        found[meta.name].setdefault(key, []).append(row)
            for name, grouped in found.items():
                if keys is None:
                    self.whole_rows[name] = grouped
                out[name] = grouped
        return out

    def prefetch(self, paths) -> None:
        """Read the rows of the arrays ``paths`` whole, in one query, for the reads that follow
        (a table's coordinate arrays, before the selection and the axes need them)."""
        if self.kind != "table":
            return
        metas = [
            self.arrays[p]
            for p in sorted(set(paths))
            if p in self.arrays and p not in self.whole_rows
        ]
        if metas:
            self.rows_of([(m, None) for m in metas])

    def reader(self):
        from databricks.labs.gbx.zarr._access import FuseRangeReader

        return FuseRangeReader(self.root, base_root=self.base_root)


def _keyed(meta: ArrayMeta, whole: dict[str, list[dict]], keys) -> dict:
    """The rows a keyed query of ``meta``'s array returns (``_Source.rows_of``), taken from
    its rows read whole: the key column (``shard_key`` of a sharded array, else ``key``) is
    one of ``keys``, and so is the row's ``unit_key``."""
    if keys is None:
        return whole
    wanted = set(keys)
    column = "shard_key" if meta.shard is not None else "key"
    out: dict[str, list[dict]] = {}
    for key, rows in whole.items():
        if key in wanted:
            kept = [r for r in rows if r.get(column) in wanted]
            if kept:
                out[key] = kept
    return out


def store_version(src: "_Source") -> int | None:
    """The version of a table source's data that ``src`` reads: the latest, or the one ``version_as_of`` /
    ``timestamp_as_of`` pinned, and for a tag read the version the tag copied (``tag_source_version``: a tag is read at
    the latest version, through the tag's rows, so the latest would name data the tag does not hold). Reading the
    store at the version returned gives the same data again. ``None`` for a plain path, which has no versions.
    One query of the manifest for a tag read; none otherwise.
    """
    if src.kind != "table" or src.snap is None:
        return None
    if src.snap.tag is not None:
        from databricks.labs.gbx.zarr._manifest import tag_source_version

        return int(tag_source_version(src.spark, src.table, src.snap.tag))
    return int(src.snap.version)


def _open_source(
    spark, source, kind, version_as_of, timestamp_as_of, record=None
) -> _Source:
    """``record`` (a ``_register.ReadRecord``, plain stores only) receives what the metadata walk read."""
    if kind == "table":
        return _open_table(spark, source, version_as_of, timestamp_as_of)
    if version_as_of is not None or timestamp_as_of is not None:
        raise ZarrVersionUnavailable(
            f"{source} is a plain Zarr store, which has no versions: it reads the bytes "
            "that are there now",
            fix="register the store with gbx_zarr_register to read it as of a version, "
            "or drop version_as_of and timestamp_as_of",
        )
    from databricks.labs.gbx.zarr._register import _local_root, read_base_metadata

    root = _local_root(source)
    with span("metadata"):
        metas, arrays, unsupported = read_base_metadata(
            root, tolerant=True, record=record
        )
    if record is None:
        return _Source("plain", root, None, metas, arrays, unsupported)
    return _Source(
        "plain",
        root,
        None,
        _Watched(metas, record, docs=True),
        _Watched(arrays, record),
        _Watched(unsupported, record),
        record=record,
    )


def _open_table(spark, table, version_as_of, timestamp_as_of) -> _Source:
    from databricks.labs.gbx.zarr._filemode import FileLayout
    from databricks.labs.gbx.zarr._manifest import (
        missing_tag,
        read_props,
        read_rows,
        snapshot,
    )

    with span("props"):
        props = read_props(spark, table, need_file=True)
    with span("snapshot"):
        # a tag is checked by the metadata query below: a tag holds the group and array
        # rows of the version it copied, so a tag with none does not exist
        snap = snapshot(
            spark,
            table,
            version_as_of=version_as_of,
            timestamp_as_of=timestamp_as_of,
            files=FileLayout.of(props),
            verify_tag=False,
        )
    metas, frames = {}, {}
    with span("metadata"):
        documents = read_rows(
            spark, snap, kinds=["group", "array"], frames=frames
        ).to_pylist()
        if snap.tag is not None and not documents:
            raise missing_tag(table, snap.tag)
        for row in documents:
            if row["meta"] is not None:
                key = "/".join(p for p in (row["array"], row["key"]) if p)
                metas[key] = row["meta"].encode()
        arrays, unsupported = parse_documents(metas)
    if props.kind == "registered":
        # a registered store's own objects are under its base; what GeoBrix wrote is under
        # the overlay (a read-only registration has none, and so no gbx-origin rows)
        root, base = props.overlay_root or props.root, props.root
    else:
        root, base = props.root, None
    src = _Source(
        "table",
        root,
        base,
        store_documents(metas),
        arrays,
        unsupported,
        spark,
        table,
        snap,
        version_as_of is not None or timestamp_as_of is not None,
    )
    src.frames = frames
    return src


# --- variables, coordinates and selections -------------------------------------------


def _raw_grid(metas: dict[str, bytes], path: str):
    """``(shape, dims)`` read straight from the documents of an array GeoBrix cannot
    decode (a string coordinate, say), or ``None`` when they cannot be read either."""
    try:
        if f"{path}/zarr.json" in metas:
            doc = json.loads(metas[f"{path}/zarr.json"])
            shape, names = doc["shape"], doc.get("dimension_names")
        else:
            shape = json.loads(metas[f"{path}/.zarray"])["shape"]
            attrs = json.loads(metas.get(f"{path}/.zattrs", b"{}"))
            names = attrs.get("_ARRAY_DIMENSIONS")
        shape = tuple(shape)
        dims = tuple(names) if names else tuple(f"dim_{i}" for i in range(len(shape)))
    except (KeyError, TypeError, ValueError, AttributeError):
        return None
    return shape, dims


def _coordinate_of(dim, array, src: _Source) -> str | None:
    """The path of the array that holds the labels of ``dim`` for ``array``, if any.

    A dimension coordinate is a one-dimensional array named like the dimension, in the
    array's own group or any ancestor group up to the root, nearest first (the public HRRR
    archive keeps its projection coordinates two groups above the data). An array GeoBrix
    cannot decode counts when its documents say it is one: the dimension does have labels, they
    just cannot be read here (text is read separately, ``_read_text_coordinates``). One that is
    not (a 2-D array that happens to share the name) labels nothing, and neither does one
    whose documents cannot be read at all, which is given the benefit of the doubt.
    """
    parts = array.split("/")[:-1]
    groups = [
        "/".join(parts[:k]) for k in range(len(parts), 0, -1)
    ]  # own group first, then each ancestor
    for path in [f"{g}/{dim}" for g in groups] + [dim]:
        if path in src.unsupported:
            grid = _raw_grid(src.metas, path)
            if grid is None or (len(grid[0]) == 1 and grid[1] == (dim,)):
                return path
            continue
        meta = src.arrays.get(path)
        if meta is not None and len(meta.shape) == 1 and meta.dims == (dim,):
            return path
    return None


def _dimension_coordinates(src: _Source, names) -> set[str]:
    """The coordinate arrays that label the dimensions of the arrays ``names`` and can be
    decoded as numbers: the ones ``_resolve_axes`` reads."""
    found = set()
    for name in names:
        for dim in src.arrays[name].dims:
            path = _coordinate_of(dim, name, src)
            if path is not None and path not in src.unsupported:
                found.add(path)
    return found


def _why(src: _Source, path: str) -> str:
    """Why the array at ``path`` is not read: its codec when it is a text array refused for it."""
    return text_codec_refusal(src.metas, path) or src.unsupported[path]


def _auxiliary(arrays: dict[str, ArrayMeta]) -> set[str]:
    """Arrays other arrays name as coordinates or bounds (CF ``coordinates``/``bounds``)."""
    out = set()
    for name, meta in arrays.items():
        parent = name.rpartition("/")[0]
        for attr in ("coordinates", "bounds"):
            text = meta.attrs.get(attr)
            for ref in text.split() if isinstance(text, str) else ():
                for path in ([f"{parent}/{ref}"] if parent else []) + [ref]:
                    if path in arrays:
                        out.add(path)
                        break
    return out


@dataclass(frozen=True)
class Multiscales:
    """The levels of a GeoZarr multiscale store (since 0.6.2)."""

    levels: tuple[str, ...]  # the layout's assets, in the order the layout lists them
    cells: dict[str, float]  # each level's cell size, in the CRS units

    @property
    def finest(self) -> str:
        """The level with the smallest cell, whatever order the layout lists them in (the first of equals)."""
        return min(self.levels, key=lambda n: self.cells[n])


def _root_attrs(src: _Source) -> dict:
    """The attributes of the store's root group, from the documents the source holds (the pinned snapshot for
    a registered store, never the live files)."""
    raw = src.metas.get("zarr.json")
    try:
        if raw is not None:
            return dict(json.loads(raw).get("attributes") or {})
        raw = src.metas.get(".zattrs")
        return dict(json.loads(raw)) if raw is not None else {}
    except (ValueError, TypeError, AttributeError):
        return {}


def _level_cell(src: _Source, asset: str) -> float:
    """The cell size of level ``asset`` from its longitude/x coordinate (its first step), or ``inf`` when
    the level has no readable one (it then never wins a ``resolution`` pick, and still reads by name).
    """
    from databricks.labs.gbx.zarr._tiles import _is_lon_like

    for path, meta in sorted(_children(src.arrays, asset).items()):
        name = path.rpartition("/")[2]
        if (
            meta.dims == (name,)
            and len(meta.shape) == 1
            and meta.shape[0] > 1
            and _is_lon_like(name, meta.attrs)
        ):
            values = _read_coordinates(src, [path])[path]
            return abs(float(values[1]) - float(values[0]))
    return math.inf


def multiscales_of(src: _Source) -> Multiscales | None:
    """The GeoZarr multiscales of a store, found by the convention's UUID, else ``None`` (since 0.6.2)."""
    from databricks.labs.gbx.zarr._geozarr import UUIDS

    attrs = _root_attrs(src)
    if not any(
        isinstance(c, dict) and c.get("uuid") == UUIDS["multiscales"]
        for c in attrs.get("zarr_conventions") or []
    ):
        return None
    layout = (attrs.get("multiscales") or {}).get("layout")
    if not isinstance(layout, list) or not layout:
        return None
    levels = tuple(str(item["asset"]) for item in layout)
    cells = {}
    for item in layout:
        asset = str(item["asset"])
        t = item.get("spatial:transform")
        cells[asset] = abs(float(t[0])) if t else _level_cell(src, asset)
    return Multiscales(levels, cells)


def resolve_level(src: _Source, level, resolution) -> str | None:
    """The asset to read: ``level`` by name or number, or the coarsest level whose cell is no larger than
    ``resolution``, else the finest. ``None`` for a store with one resolution (since 0.6.2).
    """
    if level is not None and resolution is not None:
        raise ValueError("pass level or resolution, not both. Fix: drop one of them.")
    ms = multiscales_of(src)
    if ms is None:
        if level is not None or resolution is not None:
            raise ValueError(
                "the store has no GeoZarr multiscales. "
                "Fix: drop level; the store has one resolution."
            )
        return None
    if level is not None:
        name = str(level)
        if name not in ms.levels:
            raise ValueError(
                f"level {name!r} is not a level of the store; it has {list(ms.levels)}. "
                "Fix: pass one of them."
            )
        return name
    if resolution is not None:
        ok = [n for n in ms.levels if ms.cells[n] <= float(resolution)]
        if not ok:
            _LOG.info(
                "resolution %s is finer than the finest level (%s); reading the finest",
                resolution,
                ms.cells[ms.finest],
            )
            return ms.finest
        return max(ok, key=ms.cells.get)
    return ms.finest


def _choose_variables(variables, src: _Source, level: str | None = None) -> list[str]:
    """The arrays to read. With ``level`` (a level of a multiscale store, from ``resolve_level``) the default
    is that level's own gridded arrays, and a name with no ``/`` means ``<level>/<name>``; a name with a ``/``
    is a path and is kept as given."""
    arrays, unsupported = src.arrays, src.unsupported
    if variables is None:
        coordinates = {
            c
            for name, meta in arrays.items()
            for d in meta.dims
            if (c := _coordinate_of(d, name, src))
        }
        skip = coordinates | _auxiliary(arrays)
        chosen = [
            n
            for n in sorted(arrays)
            if n not in skip
            and arrays[n].shape != ()
            and (level is None or n.rpartition("/")[0] == level)
        ]
        # a text coordinate is read for its labels (_read_text_coordinates): it is not "left out"
        left_out = sorted(
            n
            for n in unsupported
            if not (n in coordinates and is_text_document(src.metas, n))
        )
        if left_out:
            _LOG.warning(
                "%s: %d array(s) cannot be decoded and are left out (or have no labels): "
                "%s",
                src.table or src.root,
                len(left_out),
                ", ".join(f"{a} ({_why(src, a)})" for a in left_out),
            )
        if not chosen:
            raise ValueError(
                "the store has no gridded variable to read. "
                "Fix: name the arrays to read with variables=[...]."
            )
        return chosen
    names = [variables] if isinstance(variables, str) else list(variables)
    if not names or not all(isinstance(n, str) for n in names):
        raise ValueError(
            "variables must be a variable name or a non-empty list of names. "
            "Fix: pass variables=['t2m'] or leave it None for every variable."
        )
    if level is not None:
        names = [n if "/" in n else f"{level}/{n}" for n in names]
    names = list(dict.fromkeys(names))
    for n in names:
        if n in unsupported:
            raise ZarrUnsupported(
                f"array {n!r} cannot be decoded: {unsupported[n]}",
                fix="read the other variables, or rewrite this array in a form GeoBrix reads",
            )
    unknown = [n for n in names if n not in arrays]
    if unknown:
        raise ValueError(
            f"unknown variable(s) {unknown}; the store has {sorted(arrays)}. "
            "Fix: name arrays of the store."
        )
    return names


def _native(values) -> np.ndarray:
    """``values`` in native byte order and C order."""
    values = np.asarray(values)
    if not values.dtype.isnative:
        values = values.astype(values.dtype.newbyteorder("="))
    return np.asarray(values, order="C")


def _decode_values(values: np.ndarray, meta: ArrayMeta, decode: bool, flag):
    """``values`` as the caller sees them: CF-decoded (times become ``datetime64[ns]``), or
    as stored for ``decode=False``; always in native byte order."""
    if decode:
        if is_time_coord(meta) or is_duration_coord(meta):
            values = decode_coord(values, meta, use_zarr_fill_value_as_mask=flag)
        else:
            values = cf_decode(values, meta, use_zarr_fill_value_as_mask=flag)
    return _native(values)


def _coord_values(values, meta: ArrayMeta, decode: bool, flag):
    """``_decode_values`` for a coordinate: an integer index with ``gbx:labels`` reads as its labels."""
    if decode and is_text_coord(meta):
        return text_labels(values, meta)
    return _decode_values(values, meta, decode, flag)


def _coord_table(values, meta: ArrayMeta | None, decode: bool, flag):
    """``_table_values`` for a coordinate: text labels (an array GeoBrix reads as text, which has no
    ``meta``, or an index with ``gbx:labels``) are an object array with no mask."""
    if meta is None:
        return np.asarray(values, dtype=object), None
    if decode and is_text_coord(meta):
        return text_labels(values, meta), None
    return _table_values(values, meta, decode, flag)


def _table_values(values, meta: ArrayMeta, decode: bool, flag):
    """``(values, mask)`` for a table column: missing cells are a mask, not NaN.

    Integers and booleans stay exact (a masked integer is still an integer), packed arrays
    decode to floating point, times become ``datetime64[ns]`` with NaT for a missing time
    (which is its own mask), and ``decode=False`` is the stored values with no mask.
    """
    values = _native(values)
    if not decode:
        return values, None
    if is_time_coord(meta) or is_duration_coord(meta):
        return (
            _native(decode_coord(values, meta, use_zarr_fill_value_as_mask=flag)),
            None,
        )
    values, mask = cf_unpack(values, meta, use_zarr_fill_value_as_mask=flag)
    return _native(values), mask


def _read_coordinates(src: _Source, paths) -> dict[str, np.ndarray]:
    """The stored values of each coordinate array, read whole (not decoded)."""
    from databricks.labs.gbx.zarr._engine import (
        open_manifest_array,
        open_plain_array,
        read_box,
    )

    paths = sorted(paths)
    if not paths:
        return {}
    out = {}
    if src.kind == "plain":
        for path in paths:
            meta = src.arrays.get(path)
            if src.record is not None and meta is not None:
                src.record.chunks(path, meta)  # before the values are read
            arr = open_plain_array(src.root, path, engine="auto", documents=meta)
            out[path] = read_box(arr, (slice(None),))
    else:
        from databricks.labs.gbx.zarr._store import ManifestStore

        # the pinned version's values, read once a read: a valid-time selection and the
        # axes both need the init and lead labels
        todo = [p for p in paths if p not in src.coord_values]
        if todo:
            src.prefetch(todo)  # one manifest query for every coordinate still to read
            rows = []
            for path in todo:
                for group in src.rows(src.arrays[path], None).values():
                    rows += group
            store = ManifestStore(
                src.metas,
                rows,
                src.reader(),
                {p: src.arrays[p] for p in todo},
                unsupported=src.unsupported,
            )
            try:
                for path in todo:
                    src.coord_values[path] = read_box(
                        open_manifest_array(store, path), (slice(None),)
                    )
            finally:
                store.close()
        for path in paths:  # a copy: a caller may change its array in place
            out[path] = np.array(src.coord_values[path], copy=True)
    return out


def _read_text_coordinates(src: _Source, paths) -> dict[str, np.ndarray]:
    """The labels of each text coordinate array of ``paths`` (arrays GeoBrix cannot decode as numbers), read
    whole with zarr-python on the driver: an object array of ``str`` per path.

    ``paths`` are text arrays whose codec runs no code from the store (``is_text_document``).
    A plain store is read as it is. A table is read through a ``ManifestStore`` over the array's
    manifest rows, which is the same read a numeric coordinate gets: the pinned version decides the files
    and their recorded identity is checked, so a file changed outside GeoBrix raises ``ZarrStoreDrift``
    (the array has no ``ArrayMeta``, so its layout is the one parsed as bytes, ``byte_probe``).
    """
    # most reads have no text coordinate: do not import zarr-python for none (1.5 s per fresh task)
    if not paths:
        return {}
    import zarr

    out = {}
    for path in sorted(paths):
        store = None
        try:
            if src.kind == "table":
                from databricks.labs.gbx.zarr._store import ManifestStore

                probe = byte_probe(src.metas, path)
                if probe is None:
                    raise ZarrUnsupported(
                        f"the layout of text coordinate {path!r} cannot be read",
                        fix="rewrite the array with a regular chunk grid",
                    )
                rows = [r for group in src.rows(probe, None).values() for r in group]
                store = ManifestStore(src.metas, rows, src.reader(), {path: probe})
                values = zarr.open_array(store=store, path=path, mode="r")[:]
            else:
                if src.record is not None:  # before the values are read
                    probe = byte_probe(src.metas, path)
                    if probe is not None:
                        src.record.chunks(path, probe)
                    else:  # a layout zarr-python reads and GeoBrix does not parse
                        src.record.files(path)
                values = zarr.open_array(store=src.root, path=path, mode="r")[:]
        except ZarrStoreDrift as e:
            raise ZarrStoreDrift(
                e.message,
                fix=(
                    "read the latest version (leave out version_as_of and timestamp_as_of), or "
                    "restore the file as it was when that version was recorded"
                    if src.pinned
                    else e.fix
                ),
            ) from None
        except ZarrError:
            raise
        except (
            Exception
        ) as e:  # noqa: BLE001 - zarr raises many types for a store it cannot read
            raise ZarrUnsupported(
                f"text coordinate {path!r} cannot be read: {type(e).__name__}: {e}",
                fix="read it by position with isel, or rewrite it as an integer index with a gbx:labels attribute",
            ) from None
        finally:
            if store is not None:
                store.close()
        out[path] = text_labels(values)
    return out


def _check_selection(sel, isel, metas: list[ArrayMeta]) -> tuple[dict, dict]:
    sel, isel = dict(sel or {}), dict(isel or {})
    both = [d for d in sel if d in isel]
    if both:
        raise ValueError(
            f"dimension(s) {both} are in both sel and isel. "
            "Fix: select each dimension one way."
        )
    known = {d for m in metas for d in m.dims}
    unknown = [d for d in (*sel, *isel) if d not in known]
    if unknown:
        raise ValueError(
            f"unknown dimension(s) {unknown}; the variables have {sorted(known)}. "
            "Fix: select only existing dimensions."
        )
    return sel, isel


def _mismatch(variables, arrays) -> ZarrGridMismatch:
    shown = "; ".join(f"{v}{arrays[v].dims}={arrays[v].shape}" for v in variables)
    return ZarrGridMismatch(
        f"output='table' needs variables on the same grid, but they differ: {shown}",
        fix="select variables with the same dimensions, or read them separately",
    )


# --- bbox and valid time (since 0.6.2) -------------------------------------------------

VALID_TIME = "valid_time"
_US_MIN, _US_MAX = (
    np.iinfo(np.int64).min,
    np.iinfo(np.int64).max,
)  # open ends; NaT is _US_MIN
_BBOX_DENSIFY = 21  # points per edge when a bbox is moved to the grid's CRS


@dataclass(frozen=True)
class ValidTime:
    """The valid time (init + lead) of a forecast cube in a table read: the dimensions that make it, the
    inclusive ``[lo, hi]`` microseconds a row's valid time must fall in (``None``: every row stays), and whether
    the table gets a ``valid_time`` column."""

    init: str
    lead: str
    lo: int | None
    hi: int | None
    column: bool


def _valid_us(init, lead) -> tuple[np.ndarray, np.ndarray]:
    """``(valid time in microseconds, missing)`` of ``init + lead`` (``datetime64`` and ``timedelta64`` values):
    a missing time or lead (``NaT``) makes a missing valid time."""
    i = np.asarray(init).astype("datetime64[us]")
    d = np.asarray(lead).astype("timedelta64[us]")
    return i.astype(np.int64) + d.astype(np.int64), np.isnat(i) | np.isnat(d)


def _bound_us(value, role: str) -> int:
    """A valid time ``value`` (an ISO string, ``numpy.datetime64`` or ``datetime``) in microseconds. A string
    names a period (``"2024-09-25T06"`` an hour): ``role`` ``"stop"`` is the last microsecond of it, else its
    start."""
    import datetime as _dt

    try:
        if isinstance(value, str):
            start, end = _parse_iso(value)
            exact = end if role == "stop" else start
            us = int(exact.astype("datetime64[us]").astype(np.int64))
            return us - 1 if role == "stop" else us
        if isinstance(value, np.datetime64) and not np.isnat(value):
            return int(value.astype("datetime64[us]").astype(np.int64))
        if isinstance(value, _dt.datetime):
            if value.tzinfo is not None:
                value = value.astimezone(_dt.timezone.utc).replace(tzinfo=None)
            return int(np.datetime64(value, "us").astype(np.int64))
        if isinstance(value, _dt.date):
            return int(np.datetime64(value, "us").astype(np.int64))
    except (TypeError, ValueError, OverflowError):
        pass
    raise ValueError(
        f"cannot use {value!r} as a valid time. "
        "Fix: pass an ISO string such as '2024-09-25T00:00Z', or a datetime or numpy datetime64."
    )


def _valid_pairs(
    init_us, lead_us, value, allowed=None
) -> tuple[list[int], list[int], int, int]:
    """``(init positions, lead positions, lo, hi)`` of the (init, lead) pairs whose valid time (``init + lead``)
    matches ``value``; ``lo`` and ``hi`` are the inclusive microseconds of the match.

    ``value`` is a scalar (the nearest valid time, so every pair that makes that time) or a ``slice`` of
    inclusive bounds as ``sel`` reads them (an hour string covers its hour; an open end is open). The positions
    are those of every init and every lead that holds a matching pair; the pairs themselves are not a box, so a
    read filters its rows to ``[lo, hi]``. ``init_us`` and ``lead_us`` are microsecond arrays, ``NaT`` the
    smallest integer. ``allowed`` is ``(init mask, lead mask)``, the positions a selection of init and lead keeps:
    the match (and the nearest time of a scalar) is found over every pair, then cut to those, so a valid time
    the selection does not hold is an empty answer, never a nearer time.
    """
    init_us = np.asarray(init_us, dtype=np.int64)
    lead_us = np.asarray(lead_us, dtype=np.int64)
    gone = (init_us == _US_MIN)[:, None] | (lead_us == _US_MIN)[None, :]
    sums = init_us[:, None] + lead_us[None, :]
    if isinstance(value, slice):
        if value.step is not None:
            raise ValueError(
                "sel slice for valid_time has a step; label slices take only start and stop. "
                "Fix: drop the step."
            )
        lo = _US_MIN if value.start is None else _bound_us(value.start, "start")
        hi = _US_MAX if value.stop is None else _bound_us(value.stop, "stop")
    elif gone.all():
        lo = hi = 0
    else:
        target = _bound_us(value, "start")
        distance = np.where(gone, _US_MAX, np.abs(sums - target))
        lo = hi = int(sums.flat[int(np.argmin(distance))])
    hit = ~gone & (sums >= lo) & (sums <= hi)
    if not hit.any():
        have = sums[~gone]
        span = (
            f"{np.datetime64(int(have.min()), 'us')}..{np.datetime64(int(have.max()), 'us')}"
            if have.size
            else "(no pair has a valid time)"
        )
        raise ValueError(
            f"no (init, lead) pair has a valid time in {value!r}. "
            f"Fix: pick a valid time inside {span}."
        )
    if allowed is not None:
        hit = hit & allowed[0][:, None] & allowed[1][None, :]
    return (
        np.flatnonzero(hit.any(axis=1)).tolist(),
        np.flatnonzero(hit.any(axis=0)).tolist(),
        lo,
        hi,
    )


def _init_lead(src: _Source, name: str) -> tuple[str, str, dict]:
    """``(init dim, lead dim, coordinate path per dim)`` of array ``name``, from the roles of its dimensions
    (CF ``forecast_reference_time`` and ``forecast_period``)."""
    meta = src.arrays[name]
    paths = {d: _coordinate_of(d, name, src) for d in meta.dims}
    roles = dimension_roles(meta.dims, {d: src.arrays.get(p) for d, p in paths.items()})
    inits = [d for d, r in roles.items() if r == "init"]
    leads = [d for d, r in roles.items() if r == "lead"]
    if len(inits) != 1 or len(leads) != 1:
        raise ValueError(
            "valid_time needs an init and a lead dimension (forecast_reference_time and forecast_period). "
            "Fix: drop valid_time, or pass roles= in gbx_zarr_pyramid; for a read, give the coordinates "
            "those standard names."
        )
    for dim, role, ok in (
        (inits[0], "init", lambda m: is_time_coord(m) or np.dtype(m.dtype).kind == "M"),
        (
            leads[0],
            "lead",
            lambda m: is_duration_coord(m) or np.dtype(m.dtype).kind == "m",
        ),
    ):
        if not ok(src.arrays[paths[dim]]):
            raise ValueError(
                f"valid_time needs {dim!r} (the {role} dimension) to decode to "
                f"{'times' if role == 'init' else 'durations'}, but its coordinate has no CF "
                f"{'time units such as hours since 2024-01-01' if role == 'init' else 'duration units such as hours'}"
                " (units), so init + lead would add plain numbers. "
                f"Fix: give the {dim!r} coordinate its units, or drop valid_time."
            )
    return inits[0], leads[0], paths


def _decoded(src: _Source, path: str, flag) -> np.ndarray:
    """The decoded values of coordinate array ``path``, read whole from the source (the pinned snapshot for a
    table)."""
    return _coord_values(
        _read_coordinates(src, [path])[path], src.arrays[path], True, flag
    )


def _check_bbox(bbox) -> tuple[float, float, float, float]:
    try:
        values = [float(v) for v in bbox]
    except (TypeError, ValueError):
        values = []
    if len(values) != 4 or not all(math.isfinite(v) for v in values):
        raise ValueError(
            "bbox is four numbers (west, south, east, north). Fix: pass bbox=(w, s, e, n)."
        )
    w, s, e, n = values
    if w == e:
        raise ValueError(
            "bbox has west equal to east, which has no width. "
            "Fix: pass west < east (west > east is a box across the antimeridian)."
        )
    if s > n:
        raise ValueError(
            "bbox has south above north. Fix: pass bbox=(w, s, e, n) with s <= n."
        )
    return w, s, e, n


def _moved_bbox(
    box, bbox_crs, grid, steps, geographic
) -> tuple[float, float, float, float]:
    """``box`` (west, south, east, north in ``bbox_crs``) as the envelope in the grid's CRS ``grid``.

    The edges are densified first (``densify_pts``), so a projected grid gets the true envelope. A box across
    the seam (west > east, a longitude/latitude ``bbox_crs`` only) is cut at the seam, each side moved and the
    two joined: on a longitude/latitude grid the result keeps west > east for ``_select`` to wrap; on a
    projected grid the projection must be continuous across the seam (a Pacific-centred Mercator, a LAEA on
    180), which is checked along the whole seam line within the grid's cell steps ``steps`` (x, y); else the
    projection cuts the seam through the grid and it is refused.
    """
    from databricks.labs.gbx.core.crs import get_transformer

    w, s, e, n = box
    parts = [(w, s, e, n)] if w <= e else [(w, s, 180.0, n), (-180.0, s, e, n)]
    moved = []
    try:
        tr = get_transformer(bbox_crs, grid)
        for part in parts:
            moved.append(tr.transform_bounds(*part, densify_pts=_BBOX_DENSIFY))
    except Exception as err:  # noqa: BLE001 - pyproj raises its own error type
        raise ValueError(
            f"bbox cannot be moved from {bbox_crs!r} to the grid's CRS ({type(err).__name__}: {err}). "
            "Fix: pass a bbox inside the area the grid's CRS covers."
        ) from None
    if not all(math.isfinite(v) for part in moved for v in part):
        raise ValueError(
            "bbox lies outside the area the grid's CRS covers, so it has no extent there. "
            "Fix: pass a bbox inside the area the grid's CRS covers."
        )
    south, north = min(m[1] for m in moved), max(m[3] for m in moved)
    if len(moved) == 1:
        return moved[0][0], south, moved[0][2], north
    (aw, _, ae, _), (bw, _, be, _) = moved
    if geographic:
        return aw, south, be, north
    # a join is right only where the seam line (lon +180 and -180) is one line in the grid: the sides meeting at
    # a point, such as a pole, is not enough
    lats = np.linspace(max(s, -90.0), min(n, 90.0), 5)
    east = np.array(tr.transform(np.full(5, 180.0), lats))
    west = np.array(tr.transform(np.full(5, -180.0), lats))
    together = np.all(np.abs(east - west) <= np.array(steps, dtype=float)[:, None])
    if not together:  # NaN (outside the projection) counts as apart
        raise ValueError(
            "bbox crosses the antimeridian, and the projection of the grid cuts the seam through the grid, "
            "so the two sides of the box are not neighbours there. "
            "Fix: read the two sides with two bboxes (west..180 and -180..east)."
        )
    return min(aw, bw), south, max(ae, be), north


def _bbox_sel(src: _Source, name: str, bbox, bbox_crs, grid_crs) -> dict:
    """The label slices (``sel``) on the two spatial dimensions of array ``name`` that cut ``bbox`` (west,
    south, east, north in ``bbox_crs``) from its grid (since 0.6.2).

    The box is moved to the grid's CRS (the store's ``grid_mapping``, ``grid_crs`` where it has none, else
    EPSG:4326 for a latitude/longitude grid) with its edges densified, so a projected grid gets the true
    envelope and not just the four corners. A slice follows each axis's own direction (latitude usually
    descends). On a grid whose longitude wraps the box may have west > east (across the antimeridian) and any
    longitude spelling (-180..180 or 0..360) selects the same cells; ``_select`` does the wrapping.
    """
    from databricks.labs.gbx.core.crs import crs_equal, resolve_crs, to_pyproj_crs
    from databricks.labs.gbx.zarr._tiles import _grid_crs, _is_geographic, _spatial_dims

    w, s, e, n = _check_bbox(bbox)
    try:
        resolve_crs(bbox_crs)
    except (
        Exception
    ) as err:  # noqa: BLE001 - whatever the resolver raises is the same refusal
        raise ValueError(
            f"bbox_crs={bbox_crs!r} is not a CRS GeoBrix can read ({type(err).__name__}: {err}). "
            "Fix: use an EPSG code such as 'EPSG:4326'."
        ) from None
    meta = src.arrays[name]
    paths = [_coordinate_of(d, name, src) for d in meta.dims]
    attrs = {
        d: src.arrays[c].attrs for d, c in zip(meta.dims, paths) if c in src.arrays
    }
    try:
        ypos, xpos = _spatial_dims(meta, attrs)
    except ZarrUnsupported as err:
        raise ZarrUnsupported(
            err.message,
            fix="select the area with sel, or name the dimensions latitude/longitude or y/x",
        ) from None
    ydim, xdim = meta.dims[ypos], meta.dims[xpos]
    for dim, path in ((ydim, paths[ypos]), (xdim, paths[xpos])):
        if path not in src.arrays:
            raise ZarrUnsupported(
                f"dimension {dim!r} of array {name!r} has no coordinate array that GeoBrix can read, "
                "so a bbox has no cells to cut",
                fix="select the area by position with isel",
            )
    geographic = _is_geographic(ydim, attrs.get(ydim)) and _is_geographic(
        xdim, attrs.get(xdim)
    )
    grid = _grid_crs(
        meta, _grid_mapping_attrs(src, meta), geographic, override=grid_crs
    )
    axes = {}
    for dim, path in ((ydim, paths[ypos]), (xdim, paths[xpos])):
        axes[dim] = _axis_of(dim, _decoded(src, path, None), attrs.get(dim))
        if axes[dim].kind not in "fi" or axes[dim].direction == 0:
            raise ZarrUnsupported(
                f"the {dim!r} coordinate of array {name!r} is not a monotonic number, so a bbox cannot cut it",
                fix="select the area with sel or isel",
            )
    x = axes[xdim]
    if w > e and not to_pyproj_crs(bbox_crs).is_geographic:
        raise ValueError(
            "bbox has west greater than east, which only a longitude can cross the antimeridian with, "
            f"and bbox_crs={bbox_crs!r} is projected. Fix: pass west < east."
        )
    if not crs_equal(bbox_crs, grid, ignore_axis_order=True):
        w, s, e, n = _moved_bbox(
            (w, s, e, n), bbox_crs, grid, (x.step, axes[ydim].step), geographic
        )
    if w > e and x.period is None:
        e += 360.0  # a regional grid across the seam: the box runs on east of 180
    if geographic and x.period is None:
        # a regional longitude axis, stored -180..180 or 0..360: the box in the other spelling is a turn away
        lo, hi = float(x.num.min()), float(x.num.max())
        for turn in (0.0, 360.0, -360.0):
            if w + turn <= hi and e + turn >= lo:
                w, e = w + turn, e + turn
                break
    return {
        ydim: slice(s, n) if axes[ydim].direction > 0 else slice(n, s),
        xdim: slice(w, e) if (x.direction > 0 or x.period is not None) else slice(e, w),
    }


def _cube_selection(
    src: _Source,
    names,
    sel,
    isel,
    output: str,
    decode: bool,
    flag,
    *,
    bbox=None,
    bbox_crs="EPSG:4326",
    grid_crs=None,
    valid_time=False,
) -> tuple[dict, dict, ValidTime | None]:
    """``(sel, isel, valid)`` of a read of ``names``: the ``sel`` and ``isel`` the caller gave, with ``bbox`` cut
    into label slices and ``sel["valid_time"]`` into the init and lead positions that make it, and the
    ``ValidTime`` a table read filters and labels rows by (``None`` for neither). The checks that belong to
    every read live here: ``grid_crs`` never contradicts the store's ``grid_mapping`` (all outputs, since 0.6.2).

    ``sel["valid_time"]`` is the valid time of a forecast cube (init + lead) unless the array has a dimension
    of that name. It picks pairs, which are not a box, so it applies to ``output="table"`` only; so does the
    ``valid_time`` column.
    """
    from databricks.labs.gbx.zarr._tiles import check_grid_crs_against

    sel, isel = dict(sel or {}), dict(isel or {})
    for n in names:
        check_grid_crs_against(grid_crs, _grid_mapping_attrs(src, src.arrays[n]))
    if bbox is not None:
        area = _bbox_sel(src, names[0], bbox, bbox_crs, grid_crs)
        for dim in area:
            for which, chosen in (("sel", sel), ("isel", isel)):
                if dim in chosen:
                    raise ValueError(
                        f"bbox and {which} both select {dim}. Fix: select the area with bbox only."
                    )
        sel.update(area)
    if not isinstance(valid_time, bool):
        raise ValueError(
            f"valid_time must be True or False, got {valid_time!r}. "
            "Fix: pass valid_time=True for a valid_time column."
        )
    dims = src.arrays[names[0]].dims
    picks = VALID_TIME in sel and VALID_TIME not in dims
    if not valid_time and not picks:
        return sel, isel, None
    if valid_time and VALID_TIME in dims:
        raise ValueError(
            f"the store has a dimension named {VALID_TIME!r} already. "
            "Fix: drop valid_time=True; that dimension is the valid time."
        )
    if picks and output != "table":
        raise ValueError(
            "sel on valid_time picks (init, lead) pairs, which are not a box of blocks or tiles. "
            "Fix: select init and lead, or use output='table'."
        )
    if valid_time and output != "table":
        raise ValueError(
            f"valid_time adds a column to output='table', and this read is output={output!r}. "
            "Fix: drop valid_time, or use output='table'."
        )
    if not decode:
        raise ValueError(
            "valid_time needs decoded times, and this read has decode=False. "
            "Fix: drop decode=False."
        )
    init, lead, paths = _init_lead(src, names[0])
    lo = hi = None
    if picks:
        times, allowed = {}, []
        for dim, kind in ((init, "M"), (lead, "m")):
            values = _decoded(src, paths[dim], flag)
            if values.dtype.kind != kind:
                raise ValueError(
                    f"the {dim!r} coordinate does not decode to "
                    f"{'times' if kind == 'M' else 'durations'}, so valid_time cannot add them. "
                    "Fix: give it CF time units (init) or forecast_period units (lead)."
                )
            times[dim] = values
            # a selection of this dimension too: the valid time is looked for inside it
            mine = {k: v for k, v in sel.items() if k == dim}
            mine_isel = {k: v for k, v in isel.items() if k == dim}
            keep = np.ones(values.shape[0], dtype=bool)
            if mine or mine_isel:
                (axis,) = resolve(
                    (dim,),
                    values.shape,
                    {dim: values},
                    mine,
                    mine_isel,
                    coord_attrs={dim: src.arrays[paths[dim]].attrs},
                )
                keep[:] = False
                for a, b in axis.ranges:
                    keep[a:b] = True
                sel.pop(dim, None)
                isel.pop(dim, None)
            allowed.append(keep)
        ii, ll, lo, hi = _valid_pairs(
            times[init].astype("datetime64[us]").astype(np.int64),
            times[lead].astype("timedelta64[us]").astype(np.int64),
            sel.pop(VALID_TIME),
            allowed=allowed,
        )
        isel[init], isel[lead] = ii, ll
    return sel, isel, ValidTime(init, lead, lo, hi, valid_time)


def _check_valid_name(columns) -> None:
    """Refuse a ``valid_time`` column beside a column of that name."""
    if any(n == VALID_TIME for n, _ in columns):
        raise ValueError(
            f"the table already has a column named {VALID_TIME!r}, so the valid time cannot be added. "
            "Fix: drop valid_time, or leave that variable out of variables."
        )


def _with_valid_column(columns, dims, valid: ValidTime):
    """``columns`` with the ``valid_time`` column right after the later of the init and lead dimension columns."""
    _check_valid_name(columns)
    at = max(dims.index(valid.init), dims.index(valid.lead)) + 1
    return (*columns[:at], (VALID_TIME, "timestamp"), *columns[at:])


# --- the plan ------------------------------------------------------------------------


@dataclass(frozen=True)
class _Span:
    """The labels of one coordinate over the index range a read touches.

    A task needs the labels of its own cells only, so the closure carries the span the
    selection covers (``values[i - offset]`` is the label at index ``i``), not the whole
    coordinate array: a day of an hourly series ships a day of labels, not forty years.
    ``mask`` marks missing labels (a table gives them NULL).
    """

    offset: int
    values: np.ndarray
    mask: np.ndarray | None = None

    def at(self, pos):
        return self.values[pos - self.offset]

    def missing(self, pos):
        return None if self.mask is None else self.mask[pos - self.offset]


@dataclass
class _TaskConfig:
    """Everything a task needs besides its unit; travels in the ``mapInArrow`` closure.

    Nothing here grows with the number of units: the units themselves are rows of the
    DataFrame the tasks read, one per unit, and a task reads only its own.
    """

    kind: str  # "table" | "plain"
    output: str  # "blocks" | "table"
    root: str
    base_root: str | None
    docs: dict[str, bytes]  # the documents of the arrays read
    arrays: dict[str, ArrayMeta]  # the arrays read
    axes: dict[str, tuple[AxisSel, ...]]
    coords: dict[str, _Span]  # blocks: decoded labels by coordinate array
    labels: dict[str, _Span]  # table: typed labels, with their masks
    dim_coords: dict[
        str, tuple[str | None, ...]
    ]  # per variable, per dim: coordinate path
    variables: tuple[str, ...]
    decode: bool
    flag: bool | None
    batch_bytes: int  # a batch is flushed once its cells reach this many bytes
    columns: tuple[tuple[str, str], ...] = ()  # table: (name, kind) per column
    access: AccessConfig | None = (
        None  # how the files are reached; holds the credentials
    )
    valid: "ValidTime | None" = None  # table: the valid time of a forecast cube


# table column kinds by (numpy kind, itemsize): the Spark type each one is, and Arrow's
_KINDS = {
    ("i", 1): "byte",
    ("i", 2): "short",
    ("i", 4): "int",
    ("i", 8): "long",
    ("u", 1): "short",
    ("u", 2): "int",
    ("u", 4): "long",
    ("u", 8): "decimal",
    ("b", 1): "boolean",
    ("f", 2): "float",
    ("f", 4): "float",
    ("f", 8): "double",
    ("M", 8): "timestamp",
    ("m", 8): "duration",
    ("O", 8): "string",  # text labels (an object array of str)
}
# A duration coordinate (a forecast lead) reads as INTERVAL DAY TO SECOND; the probe of Databricks runtimes that
# decided this (the docs-test formats/test_zarr_interval_probe.py) passed on DBR 19 and Serverless environment 6.
DURATION_COLUMN = "interval"
_TABLE_ARROW = {
    "byte": pa.int8(),
    "short": pa.int16(),
    "int": pa.int32(),
    "long": pa.int64(),
    "decimal": pa.decimal128(20, 0),  # the whole range of a uint64
    "boolean": pa.bool_(),
    "float": pa.float32(),
    "double": pa.float64(),
    "timestamp": pa.timestamp("us", tz="UTC"),
    "duration": pa.duration("us"),
    "string": pa.string(),
}
_ARROW_NUMPY = {
    "byte": "int8",
    "short": "int16",
    "int": "int32",
    "long": "int64",
    "float": "float32",
    "double": "float64",
}
_ARROW_WIDTH = {
    "byte": 1,
    "short": 2,
    "int": 4,
    "long": 8,
    "decimal": 16,
    "boolean": 1,
    "float": 4,
    "double": 8,
    "timestamp": 8,
    "duration": 8,
    "string": 16,  # an estimate, for batch sizing
}


def _spark_type(kind: str):
    from pyspark.sql import types as T

    return {
        "byte": T.ByteType(),
        "short": T.ShortType(),
        "int": T.IntegerType(),
        "long": T.LongType(),
        "decimal": T.DecimalType(20, 0),
        "boolean": T.BooleanType(),
        "float": T.FloatType(),
        "double": T.DoubleType(),
        "timestamp": T.TimestampType(),
        "duration": T.DayTimeIntervalType(),
        "string": T.StringType(),
    }[kind]


def _table_struct(cfg: _TaskConfig):
    """The Spark schema of a ``output="table"`` read."""
    from pyspark.sql import types as T

    return T.StructType(
        [T.StructField(n, _spark_type(k), True) for n, k in cfg.columns]
    )


def _column_kind(name: str, dtype: np.dtype) -> str:
    """The table column kind for values of ``dtype``; complex and the like are refused."""
    kind = _KINDS.get((dtype.kind, dtype.itemsize))
    if kind is None:
        what = "complex numbers" if dtype.kind == "c" else f"{dtype} values"
        raise ZarrUnsupported(
            f"{name!r} holds {what}, which a table has no column for",
            fix="read it as blocks, or leave it out of variables",
        )
    return kind


def _table_columns(variables, arrays, dim_coords, typed, decode, flag, level=None):
    """``(name, kind)`` per table column: the dimensions, then the variables.

    A variable read through ``level`` of a multiscale store is named without the level (``t2m``, not
    ``1/t2m``), so a table reads the same at every level.

    A column keeps the type of its values (``_KINDS``): integers stay integers, booleans
    booleans, float32 and float16 FLOAT, float64 DOUBLE, times TIMESTAMP, durations INTERVAL DAY TO SECOND. A dimension with
    no coordinate array is labelled by position (BIGINT).
    """
    ref = arrays[variables[0]]
    columns = []
    for dim, cpath in zip(ref.dims, dim_coords[variables[0]]):
        if cpath is None:
            columns.append((dim, "long"))
        else:
            columns.append((dim, _column_kind(dim, typed[cpath][0].dtype)))
    names = {c for c, _ in columns}
    for v in variables:
        shown = v[len(level) + 1 :] if level and v.startswith(f"{level}/") else v
        if shown in names:
            raise ValueError(
                f"variable {v!r} has the name of a dimension or of another column, so a table cannot hold both. "
                "Fix: leave the coordinate out of variables, or read it as blocks."
            )
        names.add(shown)
        meta = arrays[v]
        probe = np.zeros((1,) * len(meta.shape), dtype=np.dtype(meta.dtype))
        columns.append(
            (
                shown,
                _column_kind(v, _table_values(probe, meta, decode, flag)[0].dtype),
            )
        )
    return tuple(columns)


def _typed_coordinates(stored, arrays, decode, flag) -> dict:
    """``(values, mask)`` per coordinate array of ``stored``, as a table column holds it (text has no ``ArrayMeta``)."""
    return {p: _coord_table(v, arrays.get(p), decode, flag) for p, v in stored.items()}


def _label_spans(values_by_path, variables, dim_coords, axes):
    """A ``_Span`` per coordinate: the labels over the indices the selection touches."""
    extent: dict[str, list[int]] = {}
    for v in variables:
        for ax, cpath in zip(axes[v], dim_coords[v]):
            if cpath not in values_by_path:
                continue
            lo_hi = extent.setdefault(cpath, [None, None])
            for start, stop in ax.ranges:
                lo_hi[0] = start if lo_hi[0] is None else min(lo_hi[0], start)
                lo_hi[1] = stop if lo_hi[1] is None else max(lo_hi[1], stop)
    spans = {}
    for cpath, (lo, hi) in extent.items():
        values, mask = values_by_path[cpath]
        lo, hi = (0, 0) if lo is None else (lo, hi)
        spans[cpath] = _Span(
            lo,
            np.array(values[lo:hi]),
            None if mask is None else np.array(mask[lo:hi]),
        )
    return spans


def _resolve_axes(src: _Source, variables, sel, isel, decode, flag):
    """``(dim_coords, stored, coords, axes)`` of a read of ``variables``: the coordinate
    array of each dimension, the stored and decoded values of those that can be read, and
    the selection along each dimension of each variable (``_select.resolve``)."""
    arrays = src.arrays
    sel, isel = _check_selection(sel, isel, [arrays[v] for v in variables])

    dim_coords: dict[str, tuple[str | None, ...]] = {}
    for v in variables:
        dim_coords[v] = tuple(_coordinate_of(d, v, src) for d in arrays[v].dims)
    wanted = {c for cs in dim_coords.values() for c in cs if c}
    # looked up one by one: a plain store's plan depends on the arrays it looks at (_Watched)
    undecodable = {c for c in wanted if c in src.unsupported}
    text = {c for c in undecodable if is_text_document(src.metas, c)}
    stored = _read_coordinates(src, wanted - undecodable)
    coords = {p: _coord_values(v, arrays[p], decode, flag) for p, v in stored.items()}
    for p, labels in _read_text_coordinates(
        src, text
    ).items():  # text: read as it is, in both outputs
        stored[p] = coords[p] = labels
    for v in variables:
        for dim, size, cpath in zip(arrays[v].dims, arrays[v].shape, dim_coords[v]):
            if cpath in coords and coords[cpath].shape != (size,):
                raise ZarrError(
                    f"coordinate {cpath!r} has {coords[cpath].shape[0]} labels but "
                    f"{v!r} has {size} cells along {dim!r}",
                    fix="correct the store's metadata"
                    + (
                        ", or run gbx_zarr_sync"
                        if src.kind == "table" and not src.pinned
                        else ""
                    ),
                )

    axes: dict[str, list[AxisSel]] = {}
    for v in variables:
        meta = arrays[v]
        mine_sel = {d: x for d, x in sel.items() if d in meta.dims}
        mine_isel = {d: x for d, x in isel.items() if d in meta.dims}
        for d, cpath in zip(meta.dims, dim_coords[v]):
            if d in mine_sel and cpath in src.unsupported and cpath not in coords:
                raise ZarrUnsupported(
                    f"array {cpath!r} cannot be decoded, so sel has no labels for "
                    f"{d!r}: {_why(src, cpath)}",
                    fix=f"select {d!r} by position with isel",
                )
        axes[v] = resolve(
            meta.dims,
            meta.shape,
            {d: coords[c] for d, c in zip(meta.dims, dim_coords[v]) if c in coords},
            mine_sel,
            mine_isel,
            coord_attrs={
                d: arrays[c].attrs
                for d, c in zip(meta.dims, dim_coords[v])
                if c in arrays
            },
        )
    return dim_coords, stored, coords, axes


def _plan(
    spark,
    src: _Source,
    variables,
    sel,
    isel,
    output,
    decode,
    flag,
    *,
    units=True,
    level=None,
    valid=None,
):
    """``(units, config)`` for reading ``variables``, or ``([], config)`` for nothing.

    ``units=False`` returns the config alone (``[]`` for the units): a task that is handed
    its unit still needs the config, and has no use for the units it was not handed. ``level`` is
    the level of a multiscale store being read (``resolve_level``): a table names its variables
    without it. ``valid`` (a ``ValidTime`` from ``_cube_selection``) makes a table read keep the
    rows whose init + lead is in its range, and add the ``valid_time`` column it asks for.
    """
    arrays = src.arrays
    with span("axes"):
        dim_coords, stored, coords, axes = _resolve_axes(
            src, variables, sel, isel, decode, flag
        )

    columns, typed = (), {}
    if output == "table":
        ref = arrays[variables[0]]
        if any(
            (arrays[v].dims, arrays[v].shape) != (ref.dims, ref.shape)
            for v in variables
        ):
            raise _mismatch(variables, arrays)
        for dim, cpath in zip(ref.dims, dim_coords[variables[0]]):
            if cpath in src.unsupported and cpath not in stored:
                raise ZarrUnsupported(
                    f"array {cpath!r} cannot be decoded, so the table has no labels for "
                    f"{dim!r}: {_why(src, cpath)}",
                    fix="read it as blocks, or select the variables by position",
                )
        typed = _typed_coordinates(stored, arrays, decode, flag)
        columns = _table_columns(
            variables, arrays, dim_coords, typed, decode, flag, level
        )
        if valid is not None and valid.column:
            columns = _with_valid_column(columns, ref.dims, valid)

    budget = _budget_bytes()
    with span("slots"):
        slots = _task_slots(spark) if units else 1
    planned: list[Unit] = []
    with span("units"):
        if units and output == "blocks":
            keys = {
                v: sorted(
                    {
                        unit_key(arrays[v], c)
                        for c in touched_chunks(axes[v], arrays[v].chunks)
                    }
                )
                for v in variables
            }
            # one query for the variables that share their chunk keys (one grid)
            rows_of = src.rows_of([(arrays[v], keys[v]) for v in variables])
            for v in variables:
                planned += plan_units(
                    arrays[v], axes[v], rows_of[v], budget, slots=slots
                )
        elif units:
            planned = _plan_table(src, variables, axes[variables[0]], budget, slots)

    read = {v: arrays[v] for v in variables}
    cfg = _TaskConfig(
        kind=src.kind,
        output=output,
        root=src.root,
        base_root=src.base_root,
        docs={
            k: src.metas[k]
            for v in read
            for k in (f"{v}/{d}" for d in (*NODE_DOCS, ".zattrs"))
            if k in src.metas
        },
        arrays=read,
        axes={v: tuple(a) for v, a in axes.items()},
        coords=(
            _label_spans(
                {p: (c, None) for p, c in coords.items()}, variables, dim_coords, axes
            )
            if output == "blocks"
            else {}
        ),
        labels=_label_spans(typed, variables, dim_coords, axes),
        dim_coords=dim_coords,
        variables=tuple(variables),
        decode=decode,
        flag=flag,
        batch_bytes=max(1, budget // _BATCH_SHARE),
        columns=columns,
        valid=valid if output == "table" else None,
    )
    return planned, cfg


def _plan_table(src: _Source, variables, axes, budget, slots=1) -> list[Unit]:
    """Units that cover the same cells of every variable.

    The first variable's chunks cut the grid. Each unit also carries the rows of the other
    variables' chunks its cells lie in (their chunking may differ from the first's).
    """
    arrays = src.arrays
    ref = arrays[variables[0]]
    touched = touched_chunks(axes, ref.chunks)
    ref_keys = sorted({unit_key(ref, c) for c in touched})
    others = [] if src.kind == "plain" else variables[1:]
    # the other variables' chunks under every touched chunk of the first: the ones under the
    # units' chunks and no fewer (a unit's chunks are touched chunks), so one query can fetch
    # them with the first's rows, and does when they share its grid
    every_box = [b for c in touched for b in boxes_of(ref, axes, c)] if others else []
    wanted = [(ref, ref_keys)] + [
        (arrays[v], sorted(set(keys_of_boxes(arrays[v], every_box)))) for v in others
    ]
    rows_of = src.rows_of(wanted)
    units = plan_units(
        ref, axes, rows_of[ref.name], budget, slots=slots, weight=len(variables)
    )
    if not others:
        return units
    boxes = [[b for c in u.chunks for b in boxes_of(ref, axes, c)] for u in units]
    return [
        Unit(
            u.array,
            u.chunks,
            (
                *u.rows,
                *(
                    r
                    for v in variables[1:]
                    for r in rows_for_boxes(arrays[v], group, rows_of[v])
                ),
            ),
        )
        for u, group in zip(units, boxes)
    ]


# --- tasks ---------------------------------------------------------------------------


class _UnitReader:
    """Opens what a unit reads: a store built from its rows, or the plain arrays."""

    def __init__(self, cfg: _TaskConfig, unit: Unit, engine: str = "zarr"):
        self.cfg, self.store, self._open, self._engine = cfg, None, {}, engine
        if cfg.kind == "table":
            from databricks.labs.gbx.zarr._store import ManifestStore

            reader = reader_for(cfg.access, cfg.root, cfg.base_root)
            self.store = ManifestStore(cfg.docs, list(unit.rows), reader, cfg.arrays)

    def array(self, name: str):
        from databricks.labs.gbx.zarr._engine import (
            open_manifest_array,
            open_plain_array,
        )

        arr = self._open.get(name)
        if arr is None:
            if self.store is not None:
                arr = open_manifest_array(self.store, name)
            else:  # the reader's engine: "auto" is tensorstore where it reads the array's codecs
                arr = open_plain_array(
                    self.cfg.root,
                    name,
                    engine=self._engine,
                    meta=self.cfg.arrays.get(name),
                    budget=_budget_bytes(),
                )
            self._open[name] = arr
        return arr

    def stored(self, meta: ArrayMeta, box) -> np.ndarray:
        from databricks.labs.gbx.zarr._engine import read_box

        return read_box(self.array(meta.name), tuple(slice(a, b) for a, b in box))

    def read(self, meta: ArrayMeta, box) -> np.ndarray:
        return _decode_values(
            self.stored(meta, box), meta, self.cfg.decode, self.cfg.flag
        )

    def read_table(self, meta: ArrayMeta, box):
        return _table_values(
            self.stored(meta, box), meta, self.cfg.decode, self.cfg.flag
        )

    def close(self) -> None:
        if self.store is not None:
            self.store.close()


def _run_unit(
    cfg: _TaskConfig, unit: Unit, engine: str = "zarr"
) -> Iterator[pa.RecordBatch]:
    """The batches of one unit. ``engine`` is how a plain store's arrays are opened."""
    reader = _UnitReader(cfg, unit, engine)
    try:
        for name in (unit.array,) if cfg.output == "blocks" else cfg.variables:
            reader.array(name)  # open before the threads start
        if cfg.output == "blocks":
            yield from _block_batches(cfg, unit, reader)
        else:
            yield from _table_batches(cfg, unit, reader)
    finally:
        reader.close()


def _cells(block: np.ndarray) -> memoryview:
    """The cells of a C-order block as bytes Arrow can read in place (no copy of its own)."""
    return memoryview(block.reshape(-1).view(np.uint8))


def _label(span: _Span | None, index: int) -> str | None:
    return None if span is None else str(span.at(index))


def _fill_text(v) -> str | None:
    if v is None:
        return None
    if isinstance(v, np.datetime64):
        return str(v)
    if isinstance(v, np.generic):
        v = v.item()
    if isinstance(v, complex):
        return str(v)
    return json.dumps(v)


def _block_fill(cfg: _TaskConfig, meta: ArrayMeta) -> str | None:
    """What a cell nothing was written to holds in this array's blocks."""
    fill = meta.fill_value
    if fill is None:
        return None
    if cfg.decode:
        if not (
            is_time_coord(meta) or is_duration_coord(meta)
        ) and fill_decodes_missing(meta, cfg.flag):
            return _fill_text(
                math.nan
            )  # what xarray decodes the probe below to, without importing it
        probe = np.full((1,) * len(meta.shape), fill, dtype=np.dtype(meta.dtype))
        fill = _decode_values(probe, meta, True, cfg.flag).reshape(-1)[0]
    return _fill_text(fill)


def _block_attrs(cfg: _TaskConfig, meta: ArrayMeta) -> str:
    attrs = dict(meta.attrs)
    if cfg.decode:  # the decoding has consumed these
        drop = set(_PACKING_ATTRS) | (
            set(_TIME_ATTRS)
            if is_time_coord(meta) or is_duration_coord(meta)
            else set()
        )
        attrs = {k: v for k, v in attrs.items() if k not in drop}
    return json.dumps(attrs, sort_keys=True, default=str)


def _unit_boxes(cfg: _TaskConfig, unit: Unit) -> list:
    meta = cfg.arrays[unit.array]
    axes = list(cfg.axes[unit.array])
    return [box for c in unit.chunks for box in boxes_of(meta, axes, c)]


def _block_batches(cfg, unit, reader) -> Iterator[pa.RecordBatch]:
    """Batches of blocks: at most ``_BATCH_ROWS`` rows and ``cfg.batch_bytes`` of cells.

    Each block goes into Arrow as soon as it is decoded and is freed there, so a task holds
    one batch (and the few blocks being decoded), not a unit's worth of blocks beside a copy.
    """
    meta = cfg.arrays[unit.array]
    boxes = _unit_boxes(cfg, unit)
    fill, attrs = _block_fill(cfg, meta), _block_attrs(cfg, meta)
    spans = [cfg.coords.get(c) if c else None for c in cfg.dim_coords[unit.array]]
    rows: list[dict] = []
    data: list[pa.Array] = []
    held = 0

    def flush() -> pa.RecordBatch:
        columns = [
            (
                pa.concat_arrays(data)
                if f.name == "data"
                else pa.array([r[f.name] for r in rows], type=f.type)
            )
            for f in _BLOCKS_ARROW
        ]
        return pa.RecordBatch.from_arrays(columns, schema=_BLOCKS_ARROW)

    with ThreadPoolExecutor(max_workers=max(1, min(_READ_THREADS, len(boxes)))) as pool:
        for lo in range(0, len(boxes), _READ_THREADS):
            wave = boxes[lo : lo + _READ_THREADS]
            for box, block in zip(wave, pool.map(lambda b: reader.read(meta, b), wave)):
                rows.append(
                    {
                        "variable": meta.name,
                        "dims": list(meta.dims),
                        "start": [a for a, _ in box],
                        "stop": [z for _, z in box],
                        "coord_start": [_label(s, a) for s, (a, _) in zip(spans, box)],
                        "coord_stop": [
                            _label(s, z - 1) for s, (_, z) in zip(spans, box)
                        ],
                        "dtype": block.dtype.str,
                        "shape": list(block.shape),
                        "fill_value": fill,
                        "attrs": attrs,
                    }
                )
                data.append(pa.array([_cells(block)], type=pa.binary()))
                held += block.nbytes
                del block  # the Arrow array holds its own copy
                if len(rows) >= _BATCH_ROWS or held >= cfg.batch_bytes:
                    yield flush()
                    rows, data, held = [], [], 0
        if rows:
            yield flush()


def _arrow_column(values, kind: str, mask=None) -> pa.Array:
    """``values`` as an Arrow column of table kind ``kind``; cells under ``mask`` are NULL."""
    values = np.asarray(values)
    if kind == "timestamp":
        us = values.astype("datetime64[us]")
        gone = np.isnat(us)
        return pa.array(
            us.astype("int64"),
            type=_TABLE_ARROW["timestamp"],
            mask=gone if mask is None else gone | mask,
        )
    if kind == "duration":
        us = values.astype("timedelta64[us]")
        gone = np.isnat(us)
        return pa.array(
            us.astype("int64"),
            type=_TABLE_ARROW["duration"],
            mask=gone if mask is None else gone | mask,
        )
    if kind == "string":
        return pa.array(values.astype(object), type=pa.string(), mask=mask)
    if kind == "decimal":  # uint64: DECIMAL(20,0) holds all of it
        ints = pa.array(
            values.astype("uint64", copy=False), type=pa.uint64(), mask=mask
        )
        return ints.cast(_TABLE_ARROW["decimal"])
    if kind == "boolean":
        return pa.array(values.astype(bool, copy=False), type=pa.bool_(), mask=mask)
    return pa.array(
        values.astype(_ARROW_NUMPY[kind], copy=False),
        type=_TABLE_ARROW[kind],
        mask=mask,
    )


def _table_batches(cfg, unit, reader) -> Iterator[pa.RecordBatch]:
    ref = cfg.arrays[unit.array]
    schema = pa.schema([(name, _TABLE_ARROW[kind]) for name, kind in cfg.columns])
    ndim = len(ref.dims)
    spans = [cfg.labels.get(c) if c else None for c in cfg.dim_coords[unit.array]]
    row_bytes = max(1, sum(_ARROW_WIDTH[kind] for _, kind in cfg.columns))
    step = max(1, min(_TABLE_BATCH_ROWS, cfg.batch_bytes // row_bytes))
    boxes = _unit_boxes(cfg, unit)
    # the valid time (init + lead) is made apart from the cells' own columns, which are the dimensions, then
    # the variables; it is a column when asked for and a row filter when sel picked a valid time
    vt = cfg.valid
    at_valid = (
        [n for n, _ in cfg.columns].index(VALID_TIME)
        if vt is not None and vt.column
        else None
    )
    own = [c for i, c in enumerate(cfg.columns) if i != at_valid]
    pi, pl = (ref.dims.index(vt.init), ref.dims.index(vt.lead)) if vt else (0, 0)
    with ThreadPoolExecutor(
        max_workers=max(1, min(_READ_THREADS, len(cfg.variables)))
    ) as pool:
        for box in boxes:
            shape = tuple(z - a for a, z in box)
            n = math.prod(shape)
            read = list(
                pool.map(lambda v: reader.read_table(cfg.arrays[v], box), cfg.variables)
            )
            values = [v.reshape(-1) for v, _ in read]
            masks = [None if m is None else m.reshape(-1) for _, m in read]
            del read
            for lo in range(0, n, step):
                hi = min(n, lo + step)
                at = np.unravel_index(np.arange(lo, hi), shape) if ndim else ()
                cols = []
                for d in range(ndim):
                    kind = own[d][1]
                    pos = box[d][0] + at[d]
                    if spans[d] is None:
                        cols.append(_arrow_column(pos, kind))
                    else:
                        cols.append(
                            _arrow_column(spans[d].at(pos), kind, spans[d].missing(pos))
                        )
                for (name, kind), v, m in zip(own[ndim:], values, masks):
                    cols.append(
                        _arrow_column(v[lo:hi], kind, None if m is None else m[lo:hi])
                    )
                keep = None
                if vt is not None:
                    us, gone = _valid_us(
                        spans[pi].at(box[pi][0] + at[pi]),
                        spans[pl].at(box[pl][0] + at[pl]),
                    )
                    if at_valid is not None:
                        cols.insert(
                            at_valid,
                            pa.array(us, type=_TABLE_ARROW["timestamp"], mask=gone),
                        )
                    if vt.lo is not None:
                        keep = ~gone & (us >= vt.lo) & (us <= vt.hi)
                batch = pa.RecordBatch.from_arrays(cols, schema=schema)
                if keep is not None and not keep.all():
                    batch = batch.filter(pa.array(keep))
                if batch.num_rows:
                    yield batch
            del values, masks


def _work_frame(spark, units: list[Unit]):
    """One row ``(id, unit)`` per unit, in exactly one partition each.

    The units are data, not part of the task closure, and each task reads only its own. They
    are joined to a ``spark.range(n, numPartitions=n)`` scan: a Range scan puts one id in
    each of the n partitions and the broadcast join keeps those partitions, so no shuffle
    can leave one empty or double another up, and nothing for Serverless's AQE to coalesce.
    (Hashing the ids into n partitions with ``repartition(n, id)`` puts several units in one
    partition and leaves others empty.) The units are built from a plain list of tuples: an
    Arrow table conversion drops the rows that follow an empty chunk.

    The join broadcasts the whole ``(id, unit)`` table, every unit's manifest rows
    included, to every executor: once per executor, not once per task. The cost grows with
    the executors times all the rows a read touches, and a read large enough to pass Spark's
    broadcast size limit fails loudly rather than reading wrong data.
    """
    from pyspark.sql import functions as F

    n = len(units)
    work = spark.createDataFrame(
        [(i, u.to_json()) for i, u in enumerate(units)], "id BIGINT, unit STRING"
    )
    return spark.range(n, numPartitions=n).join(F.broadcast(work), "id")


def _task_function(cfg: _TaskConfig):
    """The function ``mapInArrow`` runs: each input row is one unit, as JSON."""

    def run(batches):
        for batch in batches:
            for text in batch.column("unit").to_pylist():
                yield from _run_unit(cfg, Unit.from_json(text))

    return run


# --- the public function -------------------------------------------------------------


def gbx_zarr_read(
    spark,
    source: str,
    *,
    source_type: str = "auto",
    variables=None,
    sel=None,
    isel=None,
    output: str = "blocks",
    version_as_of=None,
    timestamp_as_of=None,
    access: str = "auto",
    decode: bool = True,
    virtual_tiles: bool = True,
    band_dim=None,
    tile_size=None,
    use_zarr_fill_value_as_mask: bool | None = None,
    level=None,
    resolution=None,
    grid_crs=None,
    bbox=None,
    bbox_crs="EPSG:4326",
    valid_time=False,
):
    """Read a Zarr store, or a selection of it, into a DataFrame.

    ``source`` is the manifest table of a managed or registered store, or the path of a
    plain store; ``source_type="auto"`` takes a string that starts with ``/`` or has a URI
    scheme for a path. A table read is pinned to one version: the latest, or
    ``version_as_of`` (a version number or ``"tag:<name>"``) or ``timestamp_as_of``. A plain
    store has no versions.

    ``variables`` is a name or a list (default: every gridded variable; coordinate arrays and
    scalars are left out). ``sel`` selects by label and ``isel`` by position: a dict of
    dimension to a scalar, a slice, or a list. Label slices are inclusive and follow the
    axis order, a longitude slice may cross the seam, and times may be ISO strings; see
    ``_select.resolve``. A scalar keeps its dimension, with length one. Variables that lack
    a selected dimension are read whole along the others.

    ``output="blocks"`` returns ``BLOCKS_SCHEMA``: one row per variable and touched chunk,
    holding that chunk's selected cells as C-order ``data`` with their ``start``/``stop`` in
    the array, the first and last label of each dimension, ``dtype``, ``shape``, the
    ``fill_value`` a never-written cell holds, and the array's attributes as JSON.
    ``block_to_numpy`` and ``block_to_xarray`` turn a row into an array. With ``decode=True``
    the CF conventions are applied (scale and offset, missing values to NaN, times to
    ``datetime64[ns]``) and the attributes they consumed are dropped; ``decode=False``
    returns the stored values. ``output="table"`` returns one row per selected cell: a
    column per dimension (its labels, or the position as ``BIGINT`` when the dimension has
    no coordinate array) and a column per variable. A column keeps the type of its values:
    int8 ``TINYINT``, int16 and uint8 ``SMALLINT``, int32 and uint16 ``INT``, int64 and
    uint32 ``BIGINT``, uint64 ``DECIMAL(20,0)``, bool ``BOOLEAN``, float16 and float32
    ``FLOAT``, float64 ``DOUBLE``, times ``TIMESTAMP`` (UTC, to the microsecond). A packed
    array (``scale_factor``, ``add_offset``) decodes to floating point, so its column is
    ``FLOAT`` or ``DOUBLE``. Missing data is ``NULL``: a cell equal to the ``_FillValue``
    or ``missing_value`` (or to the array ``fill_value`` where
    ``use_zarr_fill_value_as_mask`` applies), found on the stored values before any
    scaling or cast; a NaN that is data beside a numeric fill stays NaN. (An integer array
    read as booleans through a ``dtype`` attribute of ``"bool"`` is masked on its integers,
    so a cell equal to the fill is ``NULL`` here where blocks, following xarray, cast the
    masked cell's NaN to True.) Complex arrays raise
    ``ZarrUnsupported`` (as tiles, too): read them as blocks. With ``decode=False`` the table holds the
    stored values and nothing is ``NULL``. The variables must share their dimensions and
    shape. Row order is not defined.

    ``use_zarr_fill_value_as_mask`` is xarray's option of that name: ``None`` masks on the
    array ``fill_value`` for Zarr v2 only, ``False`` keeps an integer v2 array's zeros.

    ``level`` and ``resolution`` (since 0.6.2) read one level of a store with GeoZarr
    multiscales (found by the convention's UUID, so a GeoBrix pyramid and another tool's
    both qualify). ``level`` is a level's asset name, ``3`` or ``"3"``; then ``variables=["t2m"]``
    means ``"3/t2m"``, and a name with a ``/`` is read as the path it is. ``resolution`` is a cell
    size in the CRS units: it picks the coarsest level whose cell is no larger, and the finest
    level (logged at INFO) when every level is coarser. Neither of them, on a multiscale store,
    reads the finest level, and ``variables=None`` takes that level's gridded variables only.
    ``level`` and ``resolution`` together, or either on a store with one resolution, raise
    ``ValueError``. ``grid_crs`` (since 0.6.2) is the CRS of the grid for a store that has no
    ``grid_mapping`` (``"EPSG:5070"`` or WKT, kept as its exact identity) that tiles are placed in
    and a ``bbox`` is moved to. It fills a gap only: for every output, a store whose
    ``grid_mapping`` names another CRS raises ``ValueError`` (the same CRS in another spelling, or
    in the other axis order of a longitude/latitude grid, is accepted).

    ``bbox`` (since 0.6.2) is ``(west, south, east, north)`` in ``bbox_crs`` (default
    ``"EPSG:4326"``): it cuts the two spatial dimensions of the first variable, whatever the grid's
    CRS (the edges are densified before they are moved, so a projected grid gets the true
    envelope) and whichever way its axes run. West greater than east is a box across the
    antimeridian: it is cut at the seam and moved to the grid's CRS, which a longitude axis that
    wraps, a regional longitude axis (the box is read in whichever of -180..180 and 0..360 the axis
    uses) and a projected grid that spans the seam all take. A projection that cuts the seam
    through the grid (Web Mercator) refuses it with a Fix. A spatial dimension in both ``bbox`` and ``sel`` or ``isel`` raises
    ``ValueError``. ``valid_time`` (since 0.6.2) adds a ``valid_time`` column (``TIMESTAMP``: init
    + lead) to ``output="table"``, beside the init and lead columns; and ``sel={"valid_time": ...}``
    (a time, or an inclusive slice of times, as ``sel`` takes them) keeps the rows whose valid time
    is the nearest to it, or in the slice. A cube with an init and a lead dimension (CF
    ``forecast_reference_time`` and ``forecast_period``) has both; a store with a dimension named
    ``valid_time`` uses that one instead. The (init, lead) pairs are not a box, so blocks and tiles
    read init and lead by ``sel`` and refuse these.

    ``output="tiles"`` returns GeoBrix tiles, a ``(source, tile)`` DataFrame like the other
    raster readers, so every ``rst_*`` function applies to Zarr data without converting the
    cube to GeoTIFF. Each selected 2-D (latitude, longitude) plane of each variable is cut
    into windows, one inner chunk each (``tile_size=(width, height)`` in cells overrides
    this; a window never crosses the longitude seam), and every selected position along the
    other dimensions makes its own tile (``sliceDims``, ``sliceCoord_<dim>`` in the tile
    metadata, as the NetCDF reader writes them). ``band_dim`` stacks one dimension as the
    bands of one tile instead. With ``virtual_tiles=True`` (the default) a tile holds no
    pixels: it names its window and the storage objects behind it, and reads them when a
    function opens it, so a table of tiles can be saved and read back by tasks that have
    no session; the store must stay on a Volume and, for a table, the pinned version
    readable. ``virtual_tiles=False`` reads each tile now and holds its GeoTIFF bytes.
    Tiles are north-up (rows flipped when latitude ascends); the CRS is the array's
    ``grid_mapping``, or EPSG:4326 for a plain latitude/longitude grid; NoData is NaN for
    floating-point cells. The coordinates must be a regular grid over the selected cells
    (a constant step; what lies outside the selection does not matter): an irregular or
    curvilinear one raises ``ZarrUnsupported`` (read it as blocks or a table). By default
    a variable with no such grid is left out, with a warning; one named in ``variables``
    raises.

    A level of a tile-matrix pyramid (``gbx:tms``, ``WebMercatorQuad`` or ``WorldCRS84Quad``) read as
    tiles is one web tile per 256 x 256 chunk, and adds the columns ``z``, ``x`` and ``y`` (``INT``, since
    0.6.2) after ``source`` and ``tile``: ``gbx_tile_id(z, x, y)`` keys them, and a tile series or a table
    written from them is readable from a warehouse. A ``bbox`` keeps the tile each window lies in. Another
    ``tile_size`` raises ``ValueError``. Other stores and other outputs have no such columns.

    ``access`` is how the tasks reach the store's files: ``"fuse"`` reads them through the
    Volume mount; ``"direct"`` reads byte ranges straight from the Volume's cloud storage with
    temporary credentials Unity Catalog vends to the driver for this call (many small ranges
    are several times faster than through the mount), and raises ``ZarrAccessUnavailable``
    where they cannot be had (Serverless, no SDK, no permission, a path that is not on a
    Volume); ``"auto"`` (the default) is direct where the credentials can be had and the
    mount everywhere else, without an error. A plain-path store is read through its path (FUSE
    only), so ``"direct"`` raises for it: register the store to use direct access. Virtual
    tiles are opened later, over the mount, so ``"direct"`` needs ``virtual_tiles=False``.

    Direct access sends short-lived (at most one hour), Volume-scoped credentials to the
    executors. Under memory pressure Spark may write task data, those credentials included,
    to the local disk of the executors and of the driver: turn on local-disk encryption on
    clusters that use direct access. ``access="auto"`` is direct access on dedicated
    compute, where Unity Catalog can issue the credentials, so this applies to the default
    too; ``access="fuse"`` sends no credentials.

    An array GeoBrix cannot decode (a string coordinate, or one whose metadata is corrupt)
    does not fail the read, on a table or a plain path: it is left out, its dimension gets
    no labels, and it is named only when you ask for it, select by its labels, or need its
    labels for a table.

    Errors raised while planning on the driver (a bad argument, an unknown variable or
    dimension, an array that cannot be decoded, a version that does not exist) keep their
    ``Zarr*`` classes. The DataFrame is lazy, so an error raised while Spark runs the read
    (a file that has gone missing, a chunk that cannot be decoded) arrives from the action
    that triggers it, ``collect`` or ``write`` for example, as a
    ``pyspark.errors.PythonException``. Its message keeps the GeoBrix error name and the
    ``Fix:`` line, for example ``ZarrStoreDrift: ... Fix: run gbx_zarr_sync ...``.
    """
    if output not in _OUTPUTS:
        raise ValueError(
            f"output must be one of {_OUTPUTS}, got {output!r}. "
            "Fix: pass 'blocks', 'tiles' or 'table'."
        )
    check_access(access)
    check_version_args(version_as_of, timestamp_as_of)
    if output != "tiles":
        for name, value in (("band_dim", band_dim), ("tile_size", tile_size)):
            if value is not None:
                raise ValueError(
                    f"{name} applies to output='tiles', and this read is output={output!r}. "
                    f"Fix: drop {name}."
                )
    _check_mask_flag(use_zarr_fill_value_as_mask)
    from databricks.labs.gbx.zarr._tiles import check_grid_crs

    grid_crs = check_grid_crs(grid_crs)
    kind = classify_source(source, source_type)
    if kind == "path" and access == "direct":
        raise plain_direct_error(source)
    if output == "tiles":
        from databricks.labs.gbx.zarr._tiles import check_tile_args

        tile_size = check_tile_args(band_dim, tile_size)
        if not isinstance(virtual_tiles, bool):
            raise ValueError(
                f"virtual_tiles must be True or False, got {virtual_tiles!r}. "
                "Fix: pass virtual_tiles=True for tiles that read their chunks when "
                "opened, or False for tiles that hold their bytes."
            )
        if virtual_tiles and access == "direct":
            raise ZarrAccessUnavailable(
                "virtual tiles read their chunks when a function opens them, in a later "
                "job and without this call's credentials, so they cannot use direct "
                "storage access",
                fix="use virtual_tiles=False to read the tiles now with direct access, or "
                'access="auto" or "fuse"',
            )

    with span("open"):
        src = _open_source(spark, source, kind, version_as_of, timestamp_as_of)
    chosen = resolve_level(src, level, resolution)
    names = _choose_variables(variables, src, level=chosen)
    if src.kind == "table":
        # the rows of every coordinate the read labels by, in one query, before the
        # selection (valid time, bbox) and the axes read them
        src.prefetch(_dimension_coordinates(src, names))
    sel, isel, valid = _cube_selection(
        src,
        names,
        sel,
        isel,
        output,
        decode,
        use_zarr_fill_value_as_mask,
        bbox=bbox,
        bbox_crs=bbox_crs,
        grid_crs=grid_crs,
        valid_time=valid_time,
    )
    if output == "tiles":
        with span("tile_plans"):
            plans = _plan_tile_set(
                spark,
                src,
                names,
                variables is not None,
                sel,
                isel,
                decode,
                use_zarr_fill_value_as_mask,
                band_dim,
                tile_size,
                grid_crs=grid_crs,
            )
        # a virtual tile reads nothing now, and is opened later over the mount
        with span("access"):
            reach = FUSE if virtual_tiles else source_access(spark, src, access)
        with span("frame"):
            return _tiles_frame(spark, plans, virtual_tiles, reach)
    units, cfg = _plan(
        spark,
        src,
        names,
        sel,
        isel,
        output,
        decode,
        use_zarr_fill_value_as_mask,
        level=chosen,
        valid=valid,
    )
    with span("access"):
        reach = source_access(spark, src, access)
    schema = BLOCKS_SCHEMA if output == "blocks" else _table_struct(cfg)
    with span("frame"):
        if not units:
            return spark.createDataFrame([], schema)
        task, _ = bounded_closure(
            spark, reach, lambda a: _task_function(dataclasses.replace(cfg, access=a))
        )
        return _work_frame(spark, units).mapInArrow(task, schema)


# --- tiles ---------------------------------------------------------------------------

_TILES_PER_TASK = 2048  # virtual tiles one task makes
_MATERIALIZED_PER_TASK = 64  # tiles a task reads and encodes when virtual_tiles=False
_TILE_BATCH = 512  # virtual tiles per Arrow batch
_MATERIALIZED_BATCH = 8  # materialized tiles per Arrow batch (each holds its bytes)


def tiles_struct(xyz: bool = False):
    """The Spark schema of a tiles read: ``(source, tile)``, and with ``xyz`` (a tile-matrix level, since
    0.6.2) ``z``, ``x`` and ``y`` INT after them, NOT NULL like the other two."""
    from pyspark.sql.types import IntegerType, StructField, StructType

    from databricks.labs.gbx.ds.raster import reader_schema_v2

    base = reader_schema_v2()
    if not xyz:
        return base
    return StructType(
        [
            *base.fields,
            *(StructField(n, IntegerType(), nullable=False) for n in ("z", "x", "y")),
        ]
    )


@functools.lru_cache(maxsize=2)
def _tiles_arrow(xyz: bool = False) -> pa.Schema:
    """The Arrow schema of a tiles batch: the declared ``(source, tile)`` schema itself
    (``reader_schema_v2``), nullability included, and ``z``, ``x``, ``y`` after them when ``xyz``. A tile
    row is never NULL here (an unreadable tile raises), so its fields are the declared NOT NULL ones, as
    every raster reader declares them; Spark 4.1+ fails a ``zarr_gbx`` read whose batches differ from the
    declared schema in nullability (``DATA_SOURCE_RETURN_SCHEMA_MISMATCH``)."""
    from databricks.labs.gbx.ds._arrow_utc import arrow_schema_utc

    return arrow_schema_utc(tiles_struct(xyz))


def tms_origin(src: _Source, name: str) -> tuple[int, int, int] | None:
    """``(z, x0, y0)`` when array ``name`` lies in a level of the store's ``gbx:tms`` (a tile-matrix pyramid
    GeoBrix built), else ``None``. A native pyramid's ``gbx:tms`` has no levels (since 0.6.2).
    """
    tms = _root_attrs(src).get("gbx:tms")
    levels = tms.get("levels") if isinstance(tms, dict) else None
    level = name.rpartition("/")[0]
    entry = levels.get(level) if isinstance(levels, dict) and level else None
    if not isinstance(entry, dict) or not level.isdigit():
        return None
    return int(level), int(entry["x0"]), int(entry["y0"])


def tile_origins(src: _Source, names) -> dict[str, tuple[int, int, int]] | None:
    """``tms_origin`` of each of ``names``, or ``None`` unless every one has it: ``z``, ``x`` and ``y`` are
    columns of the whole read, so a read that mixes arrays of a level with others has none.
    """
    found = {n: tms_origin(src, n) for n in names}
    return found if found and all(found.values()) else None


def _raw_attrs(metas: dict[str, bytes], path: str) -> dict | None:
    """The attributes of the node at ``path`` read from its documents, or ``None``."""
    try:
        if f"{path}/zarr.json" in metas:
            return dict(json.loads(metas[f"{path}/zarr.json"]).get("attributes") or {})
        if f"{path}/.zattrs" in metas:
            return dict(json.loads(metas[f"{path}/.zattrs"]))
    except (ValueError, TypeError, AttributeError):
        pass
    return None


def _grid_mapping_attrs(src: _Source, meta: ArrayMeta) -> dict | None:
    """The attributes of the CF grid-mapping variable ``meta`` names, if the store has it."""
    name = meta.attrs.get("grid_mapping")
    if not isinstance(name, str) or not name.split():
        return None
    name = name.split()[0].rstrip(":")  # "crs", or "crs: x y"
    parent = meta.name.rpartition("/")[0]
    for path in ([f"{parent}/{name}"] if parent else []) + [name]:
        if path in src.arrays:
            return dict(src.arrays[path].attrs)
        found = _raw_attrs(src.metas, path)
        if found is not None:
            return found
    return None


def _plan_tile_set(
    spark,
    src,
    names,
    explicit,
    sel,
    isel,
    decode,
    flag,
    band_dim,
    tile_size,
    cap_bytes=None,
    grid_crs=None,
):
    """The ``TilePlan`` of each of ``names`` that can be tiled (a regular 2-D grid, real values).

    A variable named in ``variables`` (``explicit``) that cannot be tiled raises; one picked
    by default is left out with a warning, as a variable GeoBrix cannot decode is.
    ``cap_bytes`` is the largest tile a task may hold, for a caller that has no session to
    measure it with; by default it is measured from ``spark``. ``grid_crs`` is the CRS of a
    grid whose store names none (see ``gbx_zarr_read``). Arrays of a tile-matrix pyramid's levels
    (``gbx:tms``) plan one tile per 256 x 256 chunk, each with its web tile (``TilePlan.xyz``, since 0.6.2).
    """
    from databricks.labs.gbx.ds.file_gbx import _connect_aware_lru_sizing
    from databricks.labs.gbx.zarr._tiles import plan_tiles

    arrays = src.arrays
    dim_coords, _, coords, axes = _resolve_axes(src, names, sel, isel, decode, flag)
    if band_dim is not None and not any(band_dim in arrays[v].dims for v in names):
        raise ValueError(
            f"band_dim {band_dim!r} is not a dimension of {names}. "
            "Fix: name a dimension of the variables."
        )
    # the largest tile a task may hold (64 MiB on Spark Connect, 256 MiB on classic): a task
    # cannot measure it, so the driver does, and it travels with the tiles
    cap = _connect_aware_lru_sizing(spark)[0] if cap_bytes is None else cap_bytes
    origins = tile_origins(src, names) or {}
    version = store_version(src)  # a tag read: the version the tag holds
    plans, left_out, tileable = [], {}, []
    for v in names:
        meta = arrays[v]
        kwargs = dict(
            root=src.root,
            base_root=src.base_root,
            table=src.table or "",
            version="" if version is None else version,
            tile_size=tile_size,
            band_dim=band_dim,
            coord_attrs={
                d: arrays[c].attrs
                for d, c in zip(meta.dims, dim_coords[v])
                if c in arrays
            },
            grid_mapping=_grid_mapping_attrs(src, meta),
            decode=decode,
            flag=flag,
            cap_bytes=cap,
            grid_crs=grid_crs,
            xyz=origins.get(v),
        )
        by_dim = {d: coords[c] for d, c in zip(meta.dims, dim_coords[v]) if c in coords}
        try:  # decide before fetching any manifest rows
            plan_tiles(meta, by_dim, axes[v], {}, **kwargs)
        except ZarrUnsupported as e:
            if explicit:
                raise
            left_out[v] = e.message
            continue
        touched = touched_chunks(axes[v], meta.chunks)
        keys = sorted({unit_key(meta, c) for c in touched})
        tileable.append((v, meta, by_dim, kwargs, keys))
    # one manifest query for the variables that share their chunk keys (one grid)
    rows_of = src.rows_of([(meta, keys) for _, meta, _, _, keys in tileable])
    for v, meta, by_dim, kwargs, _ in tileable:
        plans.append(plan_tiles(meta, by_dim, axes[v], rows_of[meta.name], **kwargs))
    if left_out:
        _LOG.warning(
            "%s: %d variable(s) cannot be tiled and are left out of the tiles: %s",
            src.table or src.root,
            len(left_out),
            "; ".join(f"{a} ({why})" for a, why in left_out.items()),
        )
    if not plans:
        raise ZarrUnsupported(
            "no variable of the store can be tiled"
            + (
                ": " + "; ".join(f"{a} ({why})" for a, why in left_out.items())
                if left_out
                else ""
            ),
            fix='read it with output="blocks" or output="table"',
        )
    return plans


def _tile_batches(
    plan, ids: list[int], virtual: bool, access=None
) -> Iterator[pa.RecordBatch]:
    from databricks.labs.gbx.zarr._tiles import (
        source_of,
        tile_access,
        tile_rows,
        tile_xyz,
    )

    if not virtual:
        from databricks.labs.gbx.pyrx.core.open_tile import materialize_to_bytes
        from databricks.labs.gbx.pyrx.core.virtual_tile import VirtualTile
    step = _TILE_BATCH if virtual else _MATERIALIZED_BATCH
    for lo in range(0, len(ids), step):
        rows = tile_rows(plan, ids[lo : lo + step])
        if not virtual:
            with tile_access(access):
                rows = [
                    materialize_to_bytes(VirtualTile.from_row(r)).to_row() for r in rows
                ]
        if plan.xyz is None:
            out = [{"source": source_of(r), "tile": r} for r in rows]
        else:
            out = [
                {
                    "source": source_of(r),
                    "tile": r,
                    **dict(zip("zxy", tile_xyz(plan, r))),
                }
                for r in rows
            ]
        yield pa.RecordBatch.from_pylist(out, schema=_tiles_arrow(plan.xyz is not None))


def _tile_task(plans, virtual: bool, access=None):
    """The function ``mapInArrow`` runs: tile numbers in, tile rows out. The plans (and the
    ``access`` a materialized tile is read with) are its closure, so the tiles are made
    where they are used and never pass through the driver. A virtual tile carries no
    credentials: it is opened later, over the mount.
    """
    offsets = list(itertools.accumulate((p.n_tiles for p in plans), initial=0))

    def run(batches):
        for batch in batches:
            ids = batch.column("id").to_pylist()
            for plan, lo, hi in zip(plans, offsets, offsets[1:]):
                mine = [i - lo for i in ids if lo <= i < hi]
                if mine:
                    yield from _tile_batches(plan, mine, virtual, access)

    return run


def _tiles_frame(spark, plans, virtual: bool, access=None):
    """The ``(source, tile)`` DataFrame of the plans' tiles, made in tasks."""
    schema = tiles_struct(all(p.xyz is not None for p in plans))
    total = sum(p.n_tiles for p in plans)
    if not total:
        return spark.createDataFrame([], schema)
    per_task = _TILES_PER_TASK if virtual else _MATERIALIZED_PER_TASK
    tiles = spark.range(total, numPartitions=-(-total // per_task))
    task, _ = bounded_closure(spark, access, lambda a: _tile_task(plans, virtual, a))
    return tiles.mapInArrow(task, schema)


# --- block helpers -------------------------------------------------------------------


def _field(row, name):
    return row[name]


def block_to_numpy(row) -> np.ndarray:
    """The cells of a block row (a ``Row`` or a dict from ``output="blocks"``) as an array.

    The array has the block's ``shape`` and ``dtype``, in C order, and is a writable copy.
    """
    data = _field(row, "data")
    dtype = np.dtype(_field(row, "dtype"))
    shape = tuple(int(n) for n in _field(row, "shape"))
    return np.frombuffer(data, dtype=dtype).reshape(shape).copy()


def block_to_xarray(row):
    """A block row as an ``xarray.DataArray``: named for the variable, with the block's
    dimensions and attributes. A block carries the first and last label of each
    dimension, not every label, so no coordinates are attached."""
    import xarray as xr

    return xr.DataArray(
        block_to_numpy(row),
        dims=tuple(_field(row, "dims")),
        name=_field(row, "variable"),
        attrs=json.loads(_field(row, "attrs") or "{}"),
    )
