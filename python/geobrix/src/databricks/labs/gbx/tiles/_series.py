"""The layout of a tile series on disk: complete steps, the root document, retain, STAC (pure file system).

PMTiles: ``root/{token}.pmtiles`` + ``root/series.json``. Folder: ``root/{token}/{z}/{x}/{y}.{ext}`` (each step a C
folder with its ``.gbx-xyz.json`` marker) + ``root/tilejson.json``. ``root/.gbx-series.json`` marks a root the writers
made and holds its settings, its rolling window and a cache of each step's extent.

The root is derived, never accumulated: a rebuild lists the complete steps. A writer marks its own steps complete, lists,
writes the root, lists again, and rewrites until two listings agree, so a step that completed before another writer's
last listing is in that writer's root. A step the previous root names is trusted while its file still exists (one
directory listing); only new or touched steps are opened.

The record of the published steps is a set of files under ``root/.gbx-series.d/``, one per publish round, each named by
a fresh id and never written over. A version names the versions it merged (its parents); the record is the union of the
versions no other one names (the heads). Two publishes that run at once, on one machine or on two, each add a version,
so neither can drop the other's steps: no exclusive create, lock or atomic rename is needed (a UC Volume's FUSE mount
guarantees none of them across machines). A publish merges until the heads hold what it wrote. A recorded step whose
file the listing does not show yet is looked up by its path, and kept for a while when that misses too, so a file another
machine shows late is not dropped. A write returns only once the root and the record it reads back hold its own steps.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import re
import shutil
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

from databricks.labs.gbx.tiles import _time as T
from databricks.labs.gbx.tiles._contract import _refuse

MARKER = ".gbx-series.json"
ROOT = {"pmtiles": "series.json", "folder": "tilejson.json"}
PARTIAL = ".partial"
PROVISIONAL = (
    "writing"  # the marker status of a first write that has not published its root yet
)
_STEP_MARKER = ".gbx-xyz.json"
_MARKER_READS = 4
_MARKER_WAIT = 0.05
_DELETING = ".deleting"
_REPLACING = ".replacing"
_CLEARED = ".gbx-cleared."  # ``.gbx-cleared.{clear id}``: a client's clear is done, the writer it hands off to is to begin
_WRITING = ".writing"  # a write that began here: ``.{write id}.writing``, an empty file (see ``mark_write``)
_CUT = "\0cut"  # ``ignored`` value of a PMTiles file that is no complete archive (a task is writing it, or was killed)
_EMPTY = "\0empty"  # ``ignored`` value of an empty step folder (a task made it and was killed before its marker)
_OWN_FILES = set(ROOT.values()) | {MARKER, "collection.json", "items.json"}
_TMP = ".tmp-"  # in the name of a file ``write_json`` is writing
_LOG = ".gbx-series.d"  # the record: one version per publish round, see ``_Record``
_TOKEN = re.compile(
    r"\d{4}(\d{2}(\d{2}(T\d{2}(\d{2}(\d{2}(\.\d{3}(\d{3})?)?)?)?Z?)?)?)?"
)  # the token the writer makes (``_time.token`` without a timeFormat)
_REV = re.compile(r"[0-9a-f]{32}")  # a version id: ``uuid4().hex``
_WRITE = re.compile(r"[0-9a-f]{8,32}")  # a write id: hex, as the writers make it
_log = logging.getLogger(__name__)


def safe_token(tok: Any) -> bool:
    """Whether ``tok`` can name a step: one plain name directly under the root. A token read from a record, a version or a
    marker is a path part, so a hand-edited or corrupt file must not reach outside the root (``..``, ``/``, ``\\``, NUL,
    an absolute path) or name a dot file or a root file."""
    return (
        isinstance(tok, str)
        and tok not in ("", ".", "..")
        and not tok.startswith(".")
        and os.path.basename(tok) == tok
        and not any(c in tok for c in "/\\\0")
        and tok not in _OWN_FILES
    )


def new_write_id() -> str:
    """The id of a write, always made here: it names the write's temporary files, guards, marks and the stamp on its
    steps, so it must be unique to the write and is never taken from a caller's options.
    """
    return uuid.uuid4().hex[:12]


def note_id_for(opts: Dict[str, Any]) -> Optional[str]:
    """The id a caller gave in the internal option ``noteId``, or None: it names the note file of the write and nothing
    else, so the call that wrote the series reads only its own write's notes."""
    given = opts.get("noteid")
    return given if safe_write(given) else None


def safe_write(write: Any) -> bool:
    """Whether ``write`` is a write id as the writers make it (hex): it becomes part of a dot file's name."""
    return isinstance(write, str) and _WRITE.fullmatch(write) is not None


def _safe_steps(steps: Any, where: str) -> Dict[str, dict]:
    """The entries of ``steps`` (read from ``where``) whose token and write id are safe; the others are dropped, logged."""
    out: Dict[str, dict] = {}
    bad = []
    for tok, e in (steps or {}).items() if isinstance(steps, dict) else ():
        if (
            safe_token(tok)
            and isinstance(e, dict)
            and e.get("token") in (None, tok)
            and (e.get("write") is None or safe_write(e.get("write")))
        ):
            out[tok] = e
        else:
            bad.append(tok)
    if bad:
        _log.warning(
            "tile series: ignored %d step entries that name no safe step in %s: %r",
            len(bad),
            where,
            bad[:5],
        )
    return out


def step_workers(n_steps: int) -> int:
    """Threads for the per-step work of a series commit: the steps are independent files, and each costs a few file
    system round trips on a FUSE Volume, so a driver gains from many more threads than cores. ``GBX_SERIES_WORKERS``
    sets it (1 runs the steps one at a time)."""
    given = os.environ.get("GBX_SERIES_WORKERS")
    n = (
        int(given)
        if given and given.isdigit()
        else min(16, max(4, 2 * (os.cpu_count() or 2)))
    )
    return max(1, min(n, n_steps))


def pmap(fn, items, workers: Optional[int] = None) -> list:
    """``[fn(i) for i in items]`` on a thread pool, in order. A failure stops the steps not yet started, waits for the
    ones running, and raises the first failure in item order."""
    from concurrent.futures import ThreadPoolExecutor

    items = list(items)
    n = (
        step_workers(len(items))
        if workers is None
        else max(1, min(workers, len(items)))
    )
    if n <= 1:
        return [fn(i) for i in items]
    with ThreadPoolExecutor(n, thread_name_prefix="gbx-step") as pool:
        futures = [pool.submit(fn, i) for i in items]
        try:
            return [f.result() for f in futures]
        except BaseException:
            for f in futures:
                f.cancel()
            raise


# an example ISO 8601 period for each token unit, for the Fix text of a unit mismatch
_UNIT_PERIOD = {
    "year": "P1Y",
    "month": "P1M",
    "day": "P1D",
    "hour": "PT1H",
    "minute": "PT1M",
    "second": "PT1S",
    "millisecond": "PT0.001S",
    "microsecond": "PT0.000001S",
}


@dataclass
class Settings:
    layout: str
    kind: str
    unit: str
    period: Optional[str] = None
    time_format: Optional[str] = None
    scheme: str = "xyz"
    ext: Optional[str] = None
    # the unit came from a tile table whose regular period the writer was not given (an inferred one): its values may sit
    # off the unit by a fixed offset (month-ends, noon, :30), so ``step_token`` does not hold them to the unit
    off_unit: bool = False

    @property
    def zone(self) -> str:
        return T.zone_of(self.kind)


def write_json(path: str, doc: Any) -> None:
    """Write ``doc`` whole: a temporary name moved over ``path``, or ``path`` in place where the file system has no rename."""
    text = json.dumps(doc, separators=(",", ":"))
    # a dot name: a listing of the root skips it, so a folder series never takes it for a step
    tmp = os.path.join(
        os.path.dirname(path), f".{os.path.basename(path)}{_TMP}{uuid.uuid4().hex}"
    )
    try:
        with open(tmp, "w") as fh:
            fh.write(text)
        os.replace(tmp, path)
    except OSError:
        if os.path.exists(tmp):
            os.remove(tmp)
        with open(path, "w") as fh:
            fh.write(text)


def _read_json(path: str) -> Optional[dict]:
    try:
        with open(path) as fh:
            doc = json.load(fh)
        return doc if isinstance(doc, dict) else None
    except (OSError, ValueError):
        return None


def read_marker(root: str) -> Optional[dict]:
    """The settings marker of a series root, or None for a root without one; a corrupt marker is refused."""
    path = os.path.join(root, MARKER)
    if not os.path.exists(path):
        return None
    doc = _read_json(path)
    for _ in range(_MARKER_READS - 1):
        if doc is not None:
            break
        time.sleep(
            _MARKER_WAIT
        )  # a writer without rename rewrites the marker in place: let it finish
        doc = _read_json(path)
    if doc is None:
        raise _refuse(
            f"{path} is not a readable series marker",
            "remove the marker and write again to a new root, or restore it from a copy",
        )
    return doc


def _zone_label(kind: str) -> str:
    return "date (no zone)" if kind == "date" else T.zone_of(kind)


def _check_provisional(root, marker, layout, kind, period, time_format, scheme) -> None:
    """A write meets a root a first write marked and never published: it must agree with what that write recorded."""
    for name, mine, theirs in (
        ("layout", layout, marker.get("layout")),
        ("kind", kind, marker.get("kind")),
        ("timeFormat", time_format, marker.get("time_format")),
        ("scheme", scheme, marker.get("scheme", scheme)),
    ):
        if mine != theirs and (theirs is not None or name == "timeFormat"):
            raise _refuse(
                f"the unfinished series at {root} has {name} {theirs!r} and this write has {mine!r}",
                "write to a new root, or write the same kind of series again",
            )
    if (
        period is not None
        and marker.get("period") is not None
        and T.parse_period(period) != T.parse_period(marker["period"])
    ):
        raise _refuse(
            f"the unfinished series at {root} has period {marker['period']} and this write declares {period}",
            f"pass period={marker['period']!r}, or write to a new root",
        )


def check_existing(
    root, layout, kind, *, period=None, time_format=None, scheme="xyz", unit=None
) -> None:
    """Refuse, before any task runs, a write that disagrees with the series already at ``root`` (a complete marker's zone,
    timeFormat, scheme and period; a provisional marker's recorded ones). A root with no marker passes.
    """
    marker = read_marker(root)
    if marker is None:
        return
    if marker.get("status") == PROVISIONAL:
        _check_provisional(root, marker, layout, kind, period, time_format, scheme)
    else:
        settings_for(
            root,
            layout,
            [],
            kind=kind,
            period=period,
            time_format=time_format,
            scheme=scheme,
            unit=unit,
        )


def settings_for(
    root: str,
    layout: str,
    values: List[Any],
    *,
    kind=None,
    period=None,
    time_format=None,
    scheme="xyz",
    ext=None,
    unit=None,
) -> Settings:
    """The settings of a write into ``root``: the marker's when the root is a series (a mismatch is refused), else new ones
    from this write's values (the unit is fixed here, once). ``kind`` names the time kind of a writer that has no values
    yet (the folder writer, which names steps before it sees them); a root marked ``writing`` (a first write that has
    not published) counts as new, its layout and kind still checked.

    ``unit`` (a unit word such as ``hour``) is the token unit of a caller that knows it, a tile-table export: it stands in
    for a declared ``period`` (the unit is not inferred from the values, so one value is enough), and the values are not
    held to it. A declared ``period`` wins."""
    kind = kind or T.kinds(values)
    marker = read_marker(root)
    if marker is not None and marker.get("status") == PROVISIONAL:
        _check_provisional(root, marker, layout, kind, period, time_format, scheme)
        marker = None
    if marker is None:
        if period is not None:
            unit = T.parse_period(period).unit
            T.check_on_period(values, period)
        elif unit is not None:
            _check_unit(unit)
            return Settings(
                layout, kind, unit, None, time_format, scheme, ext, off_unit=True
            )
        else:
            if len(set(T.micros(v) for v in values)) < 2:
                raise _refuse(
                    f"the new series at {root} has fewer than two time values and no period, so its step unit cannot be known",
                    "pass period (for example period='PT1H')",
                )
            p = T.infer_period(values)
            unit = p.unit if p is not None else T.time_block(values)["unit"]
        return Settings(layout, kind, unit, period, time_format, scheme, ext)
    s = Settings(
        **{
            k: marker[k]
            for k in (
                "layout",
                "kind",
                "unit",
                "period",
                "time_format",
                "scheme",
                "ext",
            )
        },
        off_unit=bool(marker.get("off_unit", False)),
    )
    if unit is not None and unit != s.unit:
        raise _refuse(
            f"the series at {root} has {s.unit} steps and this write has {unit}",
            "write to a new root, or overwrite the series. For a scheduled job, declare the period "
            f"before the first export (for {unit} steps, period='{_UNIT_PERIOD[unit]}'; on a table, "
            "pass it to gbx_tiles_write), so that the series names its steps by that unit",
        )
    checks = (
        (
            "layout",
            layout,
            s.layout,
            "write a PMTiles series and a folder series to different roots",
        ),
        (
            "timeFormat",
            time_format,
            s.time_format,
            f"pass timeFormat={s.time_format!r}, or write to a new root",
        ),
        (
            "scheme",
            scheme,
            s.scheme,
            f"pass scheme={s.scheme!r}, or write to a new root",
        ),
    )
    if kind != s.kind:  # DATE and TIMESTAMP_NTZ share a zone name but do not mix
        raise _refuse(
            f"the series at {root} has zone {_zone_label(s.kind)!r} and this write has {_zone_label(kind)!r}",
            "cast the time column to the series' type (TIMESTAMP is UTC, TIMESTAMP_NTZ local, DATE a date)",
        )
    for name, mine, theirs, fix in checks:
        if mine != theirs:
            raise _refuse(
                f"the series at {root} has {name} {theirs!r} and this write has {mine!r}",
                fix,
            )
    if (
        period is not None
        and s.period is not None
        and T.parse_period(period) != T.parse_period(s.period)
    ):
        raise _refuse(
            f"the series at {root} has period {s.period} and this write declares {period}",
            f"pass period={s.period!r}",
        )
    if ext is not None and s.ext is not None and ext != s.ext:
        raise _refuse(
            f"the series at {root} holds .{s.ext} tiles and this write has .{ext}",
            "write one tile type per series",
        )
    return s


def step_token(value: Any, s: Settings) -> str:
    """The token of ``value`` in the series: refuses a value finer than the series unit (it would share a token)."""
    if s.time_format is None and not s.off_unit and not T.on_period(value, s.unit):
        raise _refuse(
            f"{T.iso(value)} is finer than the series' {s.unit} steps",
            f"date_trunc('{s.unit.upper()}', <time column>), or write a series of finer steps to a new root",
        )
    return T.token(value, None, s.time_format, unit=s.unit)


def step_path(root: str, s: Settings, token: str) -> str:
    """The path of step ``token``: a name directly under ``root``. A token that is no plain name is refused."""
    if not safe_token(token):
        raise ValueError(
            f"{token!r} is not a tile series step token. Fix: remove that entry from the series record"
        )
    return os.path.join(root, f"{token}.pmtiles" if s.layout == "pmtiles" else token)


def partial_path(root: str, token: str, write_id: str = "") -> str:
    """The temporary name of a step's archive. ``write_id`` is one write's (a writer makes it once), so two writes of one
    step share no name and one's abort never removes the other's file."""
    mid = f".{write_id}" if write_id else ""
    return os.path.join(root, f".{token}{mid}.pmtiles{PARTIAL}")


def pmtiles_step(path: str) -> Optional[Dict[str, Any]]:
    """A complete PMTiles step: the header parses and the file ends where its last section ends; else None."""
    from pmtiles.reader import MmapSource, Reader

    try:
        size = os.path.getsize(path)
        with open(path, "rb") as fh:
            reader = Reader(MmapSource(fh))
            h = reader.header()
            ends = max(
                h["root_offset"] + h["root_length"],
                h["metadata_offset"] + h["metadata_length"],
                h["leaf_directory_offset"] + h["leaf_directory_length"],
                h["tile_data_offset"] + h["tile_data_length"],
            )
            if size != ends:
                return None
            meta = reader.metadata()
    except Exception:  # noqa: BLE001 - a short or foreign file is not a complete step
        return None
    t = meta.get("gbx:time") if isinstance(meta, dict) else None
    if not isinstance(t, dict) or "value" not in t:
        return None
    return {
        "value": t["value"],
        "token": t.get("token"),
        "write": t.get(
            "write"
        ),  # the write that made the archive (None for one that carries no stamp)
        "minzoom": h["min_zoom"],
        "maxzoom": h["max_zoom"],
        "bounds": [
            h["min_lon_e7"] / 1e7,
            h["min_lat_e7"] / 1e7,
            h["max_lon_e7"] / 1e7,
            h["max_lat_e7"] / 1e7,
        ],
    }


def folder_step(path: str) -> Optional[Dict[str, Any]]:
    """A complete folder step: its ``.gbx-xyz.json`` says complete and carries ``gbx:time``; else None."""
    m = _read_json(os.path.join(path, _STEP_MARKER))
    if (
        m is None
        or m.get("status") != "complete"
        or not isinstance(m.get("gbx:time"), dict)
    ):
        return None
    return {
        "value": m["gbx:time"]["value"],
        "token": m["gbx:time"].get("token"),
        "write": m.get(
            "write"
        ),  # the write that completed the step (None for one that carries no stamp)
        "minzoom": m["minzoom"],
        "maxzoom": m["maxzoom"],
        "bounds": m.get("bounds"),
    }


def _to_stat(entries, s: Settings, cache, check, out) -> list:
    """The ``(token, entry)`` of the listed steps that need a stat; a cached step outside ``check`` goes to ``out``."""
    todo = []
    for e in entries:
        if e.name.startswith(".") or e.name in _OWN_FILES:
            continue
        if s.layout == "pmtiles":
            if not e.name.endswith(".pmtiles"):
                continue
            tok = e.name[: -len(".pmtiles")]
        else:
            if not e.is_dir():
                continue
            tok = e.name
        cached = cache.get(tok)
        if cached is not None and check is not None and tok not in check:
            out[tok] = cached  # trusted by name: no stat
            continue
        todo.append((tok, e))
    return todo


def list_steps(
    root: str,
    s: Settings,
    cache: Dict[str, dict],
    check: Optional[Set[str]] = None,
    guards: Optional[Dict[str, List[str]]] = None,
    adopt: Optional[Set[str]] = None,
    ignored: Optional[Dict[str, Optional[str]]] = None,
    listed: Optional[Set[str]] = None,
) -> Dict[str, dict]:
    """The complete steps under ``root`` by token. One directory listing. A step in ``cache`` (the previous root's, or one
    this write just completed) is trusted while its name exists; the listing then checks its size and modification time
    against the cached ``sig`` (one ``stat`` per step) and opens the step again when they differ. ``check`` limits that
    ``stat`` to the tokens it names: a cached step outside it is trusted by its name, so the cost of an append does not
    grow with the steps on disk. A name not in the cache is opened. ``check=None`` checks every step.

    ``adopt`` names the writes whose steps a name outside the cache may bring in: an archive or folder opened there is a
    step only when it carries the stamp of one of them, so a complete step a failed or killed write left (or a stray) is
    not published. ``ignored`` collects ``{token: write}`` of what it left out (``write`` is None for an unstamped one,
    ``_CUT`` for a PMTiles file that is no complete archive). ``adopt=None`` takes every complete one. ``listed``
    collects the tokens whose names the listing showed, complete or not.
    """
    out: Dict[str, dict] = {}
    try:
        entries = list(os.scandir(root))
    except FileNotFoundError:
        return out
    held = _guards(e.name for e in entries)
    if listed is not None:
        listed.update(step_names([e.name for e in entries], s))
    if guards is not None:
        guards.update(
            {t: [os.path.join(root, n) for n in ns] for t, ns in held.items()}
        )
    if check is not None:
        check = check | set(held)
    todo = _to_stat(
        entries, s, cache, check, out
    )  # (token, entry) of the steps that need a stat

    def stat_of(item):
        try:
            return item[1].stat()
        except OSError:  # removed between the listing and the stat
            return None

    # a stat is a file system round trip (about 15 ms on a FUSE Volume): many at once, so a write of thousands of steps
    # does not wait on them one by one
    stats = pmap(stat_of, todo) if len(todo) > 32 else [stat_of(i) for i in todo]
    to_open = (
        []
    )  # (token, entry, sig) of the steps no record vouches for: each is opened
    for (tok, e), st in zip(todo, stats):
        if st is None:
            continue
        cached = cache.get(tok)
        sig = [st.st_size, st.st_mtime_ns]
        if cached is not None and cached.get("sig") in (None, sig):
            out[tok] = {**cached, "sig": sig}
            continue
        to_open.append((tok, e, sig))

    def open_of(item):
        e = item[1]
        return pmtiles_step(e.path) if s.layout == "pmtiles" else folder_step(e.path)

    # an open reads a header (about 45 ms on a FUSE Volume): the cold rebuild of a root with thousands of steps pools them
    infos = (
        pmap(open_of, to_open) if len(to_open) > 32 else [open_of(i) for i in to_open]
    )
    for (tok, e, sig), info in zip(to_open, infos):
        if info is None:
            # no complete step yet: a file a task is still writing, or one a killed task cut short
            if ignored is not None and tok not in cache:
                ignored[tok] = (
                    _CUT if s.layout == "pmtiles" else _unfinished_folder(e.path)
                )
            continue
        if info.get("token") not in (None, tok):
            continue  # a copy under another name is not this step
        if _foreign(s, tok, info, cache, adopt):
            if ignored is not None:
                w = info.get("write")
                ignored[tok] = (
                    w if safe_write(w) else None
                )  # an id that is no write id is nobody's
            continue
        out[tok] = {**info, "sig": sig}
    return out


def _unfinished_folder(path: str) -> Optional[str]:
    """The ``ignored`` value of a folder that is no complete step: the write its ``writing`` marker names, ``_EMPTY`` for
    an empty folder (a task killed between making it and writing its marker), else None (nothing says whose it is).
    """
    try:
        names = os.listdir(path)
    except OSError:
        return None
    if not names:
        return _EMPTY
    m = _read_json(os.path.join(path, _STEP_MARKER))
    if m is not None and m.get("status") == "writing" and safe_write(m.get("write")):
        return str(m["write"])
    return None


def _foreign(
    s: Settings, tok: str, info: dict, cache: Dict[str, dict], adopt: Optional[Set[str]]
) -> bool:
    """Whether an archive outside the record is no step this publish may bring in (see ``list_steps``)."""
    return adopt is not None and tok not in cache and info.get("write") not in adopt


def _guards(names) -> Dict[str, List[str]]:
    """Guard file names (``.{token}.{write id}.replacing``) by token."""
    out: Dict[str, List[str]] = {}
    for n in names:
        if n.startswith(".") and n.endswith(_REPLACING):
            tok = n[1 : -len(_REPLACING)].rsplit(".", 1)[0]
            out.setdefault(tok, []).append(n)
    return out


def mark_write(root: str, write_id: str) -> None:
    """Record that write ``write_id`` began at ``root`` (``.{write id}.writing``, an empty file made once and never touched).
    It is no sign of life: it says this root has seen that write, so a stamped archive is the root's own and may be swept
    once the write is a day old (``publish`` does it); an archive stamped with an id the root never saw is not ours to
    remove. The write removes it when it commits or aborts."""
    os.makedirs(root, exist_ok=True)
    open(os.path.join(root, f".{write_id}{_WRITING}"), "w").close()


def unmark_write(root: str, write_id: str) -> None:
    try:
        os.remove(os.path.join(root, f".{write_id}{_WRITING}"))
    except FileNotFoundError:
        pass


def begin_replace(root: str, token: str, write_id: str) -> Optional[str]:
    """Mark that this write is about to replace the archive of a step the root may name; returns the guard's path, or
    None where the step does not exist yet (a new step is opened from its name, so it needs no guard). The guard is a
    dot-named empty file, written before the replace and removed by the ``publish`` of the same write, which checks the
    step first. A kill or a failure before that leaves it, and the next ``publish`` checks that step whatever it names.
    """
    if not os.path.exists(os.path.join(root, f"{token}.pmtiles")):
        return None
    path = os.path.join(root, f".{token}.{write_id}{_REPLACING}")
    open(path, "w").close()
    return path


def _own_or_stale(path: str, write_id: Optional[str]) -> bool:
    """Whether ``publish`` may remove a guard: it carries the publisher's own write id, or it is older than the stale age
    (its writer is gone). A fresh guard of another write is a live replace and stays."""
    from databricks.labs.gbx.pyrx.core.local_temp import DEFAULT_STALE_TTL_SECONDS

    name = os.path.basename(path)
    if write_id and name[1 : -len(_REPLACING)].rsplit(".", 1)[-1] == write_id:
        return True
    try:
        return os.path.getmtime(path) < time.time() - DEFAULT_STALE_TTL_SECONDS
    except OSError:
        return False


def end_replace(path: Optional[str]) -> None:
    """Remove a guard: ``publish`` does it once it has checked the step the guard names."""
    if path:
        try:
            os.remove(path)
        except FileNotFoundError:
            pass


def step_names(names: List[str], s: Settings) -> Set[str]:
    """The step tokens a directory's entry names suggest, with no ``stat`` and no open (a name may be an incomplete step)."""
    out: Set[str] = set()
    for n in names:
        if n.startswith(".") or n in _OWN_FILES:
            continue
        if s.layout == "pmtiles":
            if n.endswith(".pmtiles"):
                out.add(n[: -len(".pmtiles")])
        else:
            out.add(n)
    return out


def _root_doc(
    s: Settings, steps: Dict[str, dict], base: Dict[str, Any]
) -> Dict[str, Any]:
    order = sorted(steps, key=lambda t: T.micros(T.from_iso(steps[t]["value"])))
    values = [T.from_iso(steps[t]["value"]) for t in order]
    period = s.period
    if period is None:
        p = T.infer_period(values)
        period = p.iso() if p is not None else None
    doc: Dict[str, Any] = {
        "tilejson": "3.0.0",
        **{k: v for k, v in base.items() if k not in ("tiles", "pmtiles")},
    }
    if s.layout == "pmtiles":
        doc["pmtiles"] = "{time}.pmtiles"
    else:
        doc["tiles"] = ["{time}/{z}/{x}/{y}." + (s.ext or "png")]
        doc["scheme"] = s.scheme
    if order:
        bounds = [b for b in (steps[t]["bounds"] for t in order) if b]
        doc["minzoom"] = min(steps[t]["minzoom"] for t in order)
        doc["maxzoom"] = max(steps[t]["maxzoom"] for t in order)
        if bounds:
            doc["bounds"] = [
                min(b[0] for b in bounds),
                min(b[1] for b in bounds),
                max(b[2] for b in bounds),
                max(b[3] for b in bounds),
            ]
    doc["time"] = {
        "values": [T.iso(v) for v in values],
        "tokens": order,
        "default": order[-1] if order else None,
        "period": period,
        "unit": s.unit,
        "zone": s.zone,
    }
    return doc


def _stac_datetime(value: str, s: Settings) -> str:
    if s.kind == "local":
        raise _refuse(
            "a STAC item needs a UTC datetime, and this series is TIMESTAMP_NTZ (local)",
            "cast the time column to TIMESTAMP, or leave catalog unset",
        )
    return value if s.kind == "utc" else f"{value}T00:00:00Z"


_MEDIA = {
    "pbf": "application/vnd.mapbox-vector-tile",
    "geojson": "application/geo+json",
    "jpg": "image/jpeg",
}


def _write_stac(
    root: str, s: Settings, doc: Dict[str, Any], steps: Dict[str, dict]
) -> None:
    from databricks.labs.gbx.ds.tiles.catalog import _bbox_polygon

    times = [_stac_datetime(v, s) for v in doc["time"]["values"]]
    world = [-180.0, -85.0511, 180.0, 85.0511]
    items = []
    for tok, when in zip(doc["time"]["tokens"], times):
        bbox = steps[tok]["bounds"] or world
        href = (
            f"{tok}.pmtiles"
            if s.layout == "pmtiles"
            else f"{tok}/{{z}}/{{x}}/{{y}}.{s.ext}"
        )
        media = (
            "application/vnd.pmtiles"
            if s.layout == "pmtiles"
            else _MEDIA.get(s.ext, f"image/{s.ext}")
        )
        items.append({
            "type": "Feature", "stac_version": "1.0.0", "id": tok, "bbox": list(bbox),
            "geometry": _bbox_polygon(tuple(bbox)), "properties": {"datetime": when},
            "assets": {"tiles": {"href": href, "type": media, "roles": ["data"]}},
            "links": [{"rel": "collection", "href": "collection.json"}],
        })  # fmt: skip
    collection = {
        "type": "Collection", "stac_version": "1.0.0", "id": doc.get("name") or os.path.basename(root.rstrip("/")),
        "description": doc.get("description") or "A GeoBrix tile series", "license": "other",
        "extent": {"spatial": {"bbox": [doc.get("bounds", world)]}, "temporal": {"interval": [[times[0], times[-1]]]}},
        "links": [{"rel": "items", "href": "items.json", "type": "application/geo+json"},
                  {"rel": "alternate", "href": ROOT[s.layout], "type": "application/json"}],
    }  # fmt: skip
    write_json(
        os.path.join(root, "items.json"),
        {"type": "FeatureCollection", "features": items},
    )
    write_json(os.path.join(root, "collection.json"), collection)


def _delete_steps(root: str, s: Settings, tokens: List[str]) -> None:
    """Delete expired steps (a step already gone is no error). A pmtiles step is one ``remove``. A folder step is renamed
    to a dot name first (listings skip dot names), so a kill part way through the delete leaves nothing a wider window
    can bring back; with no rename its marker goes first.
    """
    for tok in tokens:
        if not safe_token(tok):
            _log.warning(
                "tile series: did not delete %r under %s: it names no step", tok, root
            )
            continue
        p = step_path(root, s, tok)
        if os.path.dirname(p) != root.rstrip(os.sep):
            _log.warning(
                "tile series: did not delete %s: it is not a step directly under the root",
                p,
            )
            continue
        if s.layout == "pmtiles":
            # one call: ``remove`` never follows a link (it removes the link), and a name that is no step was refused above
            try:
                os.remove(p)
            except FileNotFoundError:
                pass
            continue
        if os.path.islink(p) or not os.path.isdir(
            p
        ):  # a link is no step: its target is not ours to remove
            continue
        dead = os.path.join(root, f".{tok}{_DELETING}")
        try:
            if os.path.exists(dead):
                shutil.rmtree(dead, ignore_errors=True)
            os.rename(p, dead)
        except OSError:
            try:
                os.remove(os.path.join(p, _STEP_MARKER))
            except FileNotFoundError:
                pass
            shutil.rmtree(p, ignore_errors=True)
            continue
        shutil.rmtree(dead, ignore_errors=True)


def _clean_stale_partials(root: str, names: Optional[List[str]] = None) -> None:
    """Remove the temporary archives a killed driver left (``.{token}.{write_id}.pmtiles.partial``). Only one untouched for
    the stale age goes: a live write keeps its partial's modification time moving, and a younger one may be another
    writer's."""
    from databricks.labs.gbx.pyrx.core.local_temp import DEFAULT_STALE_TTL_SECONDS

    if names is None:
        try:
            names = os.listdir(root)
        except FileNotFoundError:
            return
    cutoff = time.time() - DEFAULT_STALE_TTL_SECONDS
    for name in names:
        if name.startswith(".") and name.endswith(f".pmtiles{PARTIAL}"):
            path = os.path.join(root, name)
            try:
                if os.path.getmtime(path) < cutoff:
                    os.remove(path)
            except OSError:  # another writer finished or removed it first
                pass


def _clean_deleting(root: str, names: Optional[List[str]] = None) -> None:
    """Finish deletes a killed writer left: the dot-named folders of expired folder steps."""
    if names is None:
        try:
            names = os.listdir(root)
        except FileNotFoundError:
            return
    for name in names:
        if name.startswith(".") and name.endswith(_DELETING):
            shutil.rmtree(os.path.join(root, name), ignore_errors=True)


@dataclass
class _Record:
    """What the root's record holds now: the union of the steps of its heads (the versions no other names as a parent)."""

    steps: Dict[str, dict]
    heads: List[str]  # the ids of the head versions
    merged: List[
        str
    ]  # the ids of versions a head names (merged into it, so they can go)
    conflicts: Set[
        str
    ]  # tokens two heads give different entries: the listing checks them against the disk
    retain: Any = None  # the window of the head with the highest ``retain_n``
    retain_n: int = (
        0  # how many windows were set before it, along the parents (see ``_record``)
    )
    retain_by: str = (
        ""  # the publish that set it: two windows set at once (one ``retain_n``) are ranked by it
    )
    unreadable: List[str] = field(
        default_factory=list
    )  # version files that did not parse on any read
    deleted: Set[str] = field(
        default_factory=set
    )  # steps a head dropped by its window: its publish deletes them
    temps: List[str] = field(
        default_factory=list
    )  # names ``write_json`` was writing (``_TMP``)


def _log_dir(root: str) -> str:
    return os.path.join(root, _LOG)


def _record(root: str) -> _Record:
    """Read the record (see the module docstring). A root with no version yet (none published, or one from before the
    record) is read from its marker.

    The window comes from the head with the highest ``retain_n``. A write that names a window gives it one more than the
    heads it read, and one that names none carries the number on, so a window set after another one wins whatever the
    machines' clocks say. Two windows set at once (neither publish read the other) have the same number: the id of the
    publish that set it (``retain_by``) picks one, the same one on every machine, and each of the two publishes then
    applies that one (see ``_Publish._window``), so they agree.
    """
    d = _log_dir(root)
    for _ in range(_MARKER_READS):
        try:
            listed = os.listdir(d)
        except FileNotFoundError:
            listed = []
        names = [n for n in listed if n.endswith(".json") and not n.startswith(".")]
        docs: Dict[str, dict] = {}
        unreadable = []
        for n in names:
            doc = _read_json(os.path.join(d, n))
            if doc is None or not isinstance(doc.get("steps"), dict):
                unreadable.append(n)
                continue
            rev = doc.get("rev")
            if (
                not isinstance(rev, str)
                or _REV.fullmatch(rev) is None
                or n != f"{rev}.json"
            ):
                _log.warning(
                    "tile series: ignored the version %s under %s: its id is not its name",
                    n,
                    d,
                )
                continue  # never merged, never removed: a publish acts only on what it can name
            docs[rev] = {
                **doc,
                "steps": _safe_steps(doc["steps"], os.path.join(d, n)),
                "parents": [
                    p
                    for p in doc.get("parents") or ()
                    if isinstance(p, str) and _REV.fullmatch(p)
                ],
                "deleted": [t for t in doc.get("deleted") or () if safe_token(t)],
            }
        if docs or not names:
            break
        time.sleep(
            _MARKER_WAIT
        )  # every version listed went before it was read: a publish merged them, list again
    temps = [
        n
        for n in listed
        if _TMP in n and n.startswith(".") and os.path.basename(n) == n
    ]
    if not docs:
        m = read_marker(root) or {}
        return _Record(
            _safe_steps(m.get("steps"), os.path.join(root, MARKER)), [], [], set(), retain=m.get("retain"),
            unreadable=unreadable, temps=temps,
        )  # fmt: skip
    named = {str(p) for doc in docs.values() for p in doc.get("parents") or ()}
    heads = sorted(
        (r for r in docs if r not in named), key=lambda r: docs[r].get("at", 0)
    )
    steps: Dict[str, dict] = {}
    conflicts: Set[str] = set()
    for r in heads:
        for tok, e in docs[r]["steps"].items():
            if tok in steps and steps[tok] != e:
                conflicts.add(tok)
            steps[tok] = (
                e  # the newest head's entry; a conflict is checked against the disk anyway
            )
    last = max(heads, key=lambda r: _window_rank(docs[r]) + (r,))
    deleted = {str(t) for r in heads for t in docs[r].get("deleted") or ()}
    n, by = _window_rank(docs[last])
    return _Record(
        steps, heads, [r for r in docs if r in named], conflicts, retain=docs[last].get("retain"), retain_n=n,
        retain_by=by, unreadable=unreadable, deleted=deleted, temps=temps,
    )  # fmt: skip


def _window_text(window: Any) -> str:
    return "retain=all" if window is None or window == "all" else f"retain={window!r}"


def _window_rank(doc: dict) -> Tuple[int, str]:
    """How a version's window ranks: ``(retain_n, retain_by)``. The higher wins, the same on every machine."""
    return int(doc.get("retain_n") or 0), str(doc.get("retain_by") or "")


def recorded_steps(root: str) -> Dict[str, dict]:
    """The steps the root's record names: published, by this write or another."""
    return _record(root).steps


def _write_version(
    root: str,
    parents: List[str],
    steps: Dict[str, dict],
    retain: Any,
    retain_n: int,
    deleted: List[str],
    retain_by: str = "",
) -> str:
    """Add a version to the record (a new name: nothing is written over); returns its id."""
    rev = uuid.uuid4().hex
    os.makedirs(_log_dir(root), exist_ok=True)
    write_json(
        os.path.join(_log_dir(root), f"{rev}.json"),
        {"rev": rev, "parents": parents, "steps": steps, "retain": retain,
         "retain_n": retain_n, "retain_by": retain_by, "deleted": sorted(deleted), "at": time.time()},
    )  # fmt: skip
    return rev


def _drop_versions(root: str, revs: List[str]) -> None:
    """Remove versions a newer one merged: a head names them, so the record holds their steps without them."""
    for r in revs:
        _remove_quietly(os.path.join(_log_dir(root), f"{r}.json"))


def _write_catalog(root: str, s: Settings, base: Dict[str, Any]) -> None:
    """The STAC files of the steps the record names now. They are built and written with no lock, then the record is read
    again: when another publish changed it meanwhile, the files are written again from the new record.
    """
    deadline = time.monotonic() + CHANGE_WAIT
    k = 0
    while True:
        rec = _record(root)
        now = rec.steps
        if now:
            _write_stac(root, s, _root_doc(s, now, base), now)
        else:  # no step is left: a catalog of old ones names steps that are gone
            for name in ("collection.json", "items.json"):
                _remove_quietly(os.path.join(root, name))
        if _record(root).steps == rec.steps or time.monotonic() > deadline:
            return  # a publish still changing it writes its own catalog after this one
        k = _back_off(k)


CHANGE_WAIT = 600.0  # how long a publish goes on merging while other publishes keep changing the record
_BACKOFF_FIRST = 0.02
_BACKOFF_MAX = 2.0


def _back_off(k: int) -> int:
    """Sleep a random time up to a bound that doubles each round (to ``_BACKOFF_MAX``): publishes that met each other
    spread out, so each soon finds the record still holding what it wrote. Returns the next round's ``k``.
    """
    import random

    time.sleep(random.uniform(0, min(_BACKOFF_MAX, _BACKOFF_FIRST * 2**k)))
    return k + 1


def publish(
    root: str,
    s: Settings,
    *,
    base: Dict[str, Any],
    touched: Dict[str, dict],
    retain: Any = None,
    catalog: str = "none",
    attempts: int = 8,
    write_id: Optional[str] = None,
    note: bool = True,
    note_id: Optional[str] = None,
) -> Tuple[Dict[str, Any], List[str]]:
    """Rebuild the root from the complete steps; apply the rolling window (this write's, else the recorded one); add a
    version to the record, write the marker and the root (and the STAC files), then delete the expired steps. Returns
    ``(root document, dropped tokens)``.

    The cost of a write that names its steps (``touched``) does not grow with the steps already on disk: it lists the
    directory, checks the steps it wrote that carry no ``sig`` (one ``stat`` each) and trusts the others by name from the
    record and from the writer. A call that names no step rebuilds the root from the disk and checks every step.

    Each round reads the record, lists, and adds a version that names the heads it read as parents. It then reads the
    record again: when another publish added a version meanwhile (the union of the heads is not what this round wrote),
    it merges and goes round again, after a random pause that grows each time. That goes on while the record keeps
    changing, up to ``CHANGE_WAIT`` seconds. A round whose listing finds a step the round did not see counts against
    ``attempts``. Either limit raises: the write then fails, and a rerun writes its steps again.

    A recorded step the listing does not show is looked up by its path (see ``_carry``), so a file another machine's
    listing shows late stays in the record (a rebuild, which names no write, takes the disk as it is). This write's own
    steps (``touched``, and those it brings in) must be seen:
    before it returns, the root and the record are read back, and while they miss one of its steps it goes round again,
    within the same bound, then raises. So a call that returns has its steps in the root and the record.

    A write that sets ``retain`` records it in every round; one that does not uses the window the record holds, so a
    window another writer sets meanwhile is kept. A step a window drops is named in the version (``deleted``), so a
    publish that runs meanwhile does not keep it; when a version this one did not read still names a step it deleted, it
    goes round again, so the root does not name a deleted step.

    A step this write replaced is guarded (``begin_replace``) until here: ``write_id`` names the guards this call may
    remove once it has checked them. A guard of another write stays while it is fresh.
    """
    if catalog == "stac" and s.kind == "local":
        _stac_datetime("", s)  # refused before anything is written
    os.makedirs(root, exist_ok=True)
    p = _Publish(root, s, base, touched, retain, attempts, write_id, note, note_id)
    try:
        while True:
            p.rounds()
            if (
                catalog == "stac"
            ):  # after the root settled, from the record as it stands (see ``_write_catalog``)
                _write_catalog(root, s, base)
            p.finish()
            missing, named = p.confirm()
            if not missing and not named:
                return p.doc, p.dropped
            if time.monotonic() > p.deadline:
                if missing:
                    raise _unpublished(root, missing)
                raise _refuse(
                    f"the series at {root} still names the steps {sorted(named)[:5]} this write deleted, after "
                    f"{CHANGE_WAIT:.0f} s of publishing",
                    f"rerun the write to {root}: it rebuilds the root from the steps on disk",
                )
            p.wait(_WAIT_PUBLISH)
    finally:
        p.done_waiting()


def _unpublished(root: str, missing: Set[str]):
    return _refuse(
        f"the series at {root} does not name the steps {sorted(missing)[:5]} this write made, after "
        f"{CHANGE_WAIT:.0f} s of publishing: this cluster does not show their files, or another write keeps "
        "replacing the root",
        f"rerun the write to {root} once its files show on this cluster; "
        "the rerun lists the steps the record names and writes this write's steps again",
    )


class _Publish:
    """The state of one ``publish`` across its rounds."""

    def __init__(
        self,
        root,
        s,
        base,
        touched,
        retain,
        attempts,
        write_id,
        note=True,
        note_id=None,
    ) -> None:
        self.root, self.s, self.base, self.attempts, self.write_id = (
            root,
            s,
            base,
            attempts,
            write_id,
        )
        self.note = note  # a lost window is also left as a file for the export call that wrote the series to print
        self.note_id = (
            note_id or write_id
        )  # the name of that file: the caller's id, never the write's own stamp
        self.explicit = retain is not None
        self.asked = (
            None if retain == "all" else retain
        )  # the window this write names, if any
        self.window, self.window_n, self.window_by = self.asked, 0, ""
        self.by = (
            uuid.uuid4().hex
        )  # ranks this publish's window against one set at the same time
        self.told = False  # the write was told its window lost (see ``_say_lost``)
        self.rank: Optional[Tuple[int, str]] = (
            None  # this write's window's rank, fixed in its first round
        )
        self.tokens_ok: Set[Tuple[str, str]] = (
            set()
        )  # (token, value) entries ``_read`` checked
        self.rec = self._read()
        self.seen = dict(
            self.rec.steps
        )  # the record's entries as this publish last read them
        self.cache = {
            **self.seen,
            **touched,
        }  # touched last: a step this write replaced has its new extent
        # a step this write made comes with the size and time its writer saw (``sig``): it is trusted by name like the
        # others, and a step with none (a folder step) is stat-ed, as is a replaced one (its guard puts it in the check)
        self.check = (
            {t for t, v in touched.items() if not v.get("sig")} if touched else None
        )
        if self.check is not None:
            # a step the record already names otherwise: another machine may have written it after this one, so its
            # file is checked against the sig (and opened again when another write's file won)
            self.check |= {t for t, v in touched.items() if self.seen.get(t, v) != v}
        self.guards: Dict[str, List[str]] = {}
        self.ignored: Dict[str, Optional[str]] = {}
        # a step outside the record comes in only from this write: a stray, or the leftovers of a write that failed or
        # was killed, never. A write that names no id (a rebuild from the disk) takes every complete step.
        self.adopt: Optional[Set[str]] = {write_id} if write_id is not None else None
        self.own: Set[str] = set(
            touched
        )  # this write's steps: each must be in the root before it returns
        self.deadline = time.monotonic() + CHANGE_WAIT
        self.unsettled = 0
        self.k = 0
        self.waiting = ""  # what the last back-off waited for
        self.names: List[str] = []
        self.doc: Dict[str, Any] = {}
        self.dropped: List[str] = []
        self.keep: Dict[str, dict] = {}
        self.gone: Set[str] = (
            set()
        )  # steps this publish deleted: never kept unseen, and named as deleted
        self.steps: Dict[str, dict] = (
            {}
        )  # the last round's steps: the listing's, and those ``_carry`` kept

    def _read(self) -> _Record:
        """The record, with only the entries whose token is the token of their own value in this series: a token is a
        path part, so one a hand-edited or corrupt version made up is dropped (and logged), never acted on.
        """
        rec = _record(self.root)
        bad = []
        for tok, e in list(rec.steps.items()):
            key = (tok, str(e.get("value")))
            if key in self.tokens_ok:
                continue
            try:
                ok = step_token(T.from_iso(e["value"]), self.s) == tok
            except Exception:  # noqa: BLE001 - no value, or one this series cannot hold
                ok = False
            if ok:
                self.tokens_ok.add(key)
            else:
                bad.append(tok)
                del rec.steps[tok]
        if bad:
            _log.warning("tile series: ignored %d recorded steps at %s whose token is not their value's: %r",
                         len(bad), self.root, bad[:5])  # fmt: skip
        rec.conflicts -= set(bad)
        return rec

    def rounds(self) -> None:
        """Merge, list and write until the record holds what the last round wrote (see ``publish``)."""
        while True:
            found = self._round()
            rec = self.rec = self._read()
            # the record holds what this round wrote (compared as it reads back: JSON has lists where the listing had
            # tuples), and the window: a write that named one meanwhile set the newer
            same = (
                rec.steps == json.loads(json.dumps(self.keep))
                and not rec.conflicts
                and (rec.retain, rec.retain_n, rec.retain_by)
                == (self.window, self.window_n, self.window_by)
            )
            unseen = self.own - set(self.steps) - rec.deleted
            if same and not unseen:
                if self._settled(found):
                    self.done_waiting()  # the wait is over: what follows is work
                    return
                self.unsettled += 1
                if self.unsettled >= self.attempts:
                    raise _refuse(
                        f"the series at {self.root} kept changing: another writer added steps in each of {self.attempts} rounds, so the root may miss one",
                        "rerun the write (another writer kept changing the series); the rerun lists the steps the record names and writes this write's steps again",
                    )
                continue
            # another publish added a version since this round read the record (merge it), or this write's own step
            # does not show in the listing yet (look again)
            if time.monotonic() > self.deadline:
                if same:
                    raise _unpublished(self.root, unseen)
                raise _refuse(
                    f"the series at {self.root} kept changing: other writers published for {CHANGE_WAIT:.0f} s, so the root may miss one",
                    "rerun the write (other writers kept changing the series); the rerun lists the steps the record names and writes this write's steps again",
                )
            self.wait(_WAIT_FILES if same else _WAIT_PUBLISH)

    def _round(self) -> Dict[str, dict]:
        """One round: merge what the record changed, list, apply the window, write a version, the marker and the root.
        Returns the steps the listing found."""
        root, s, rec = self.root, self.s, self.rec
        # an entry the record changed since this publish last read it is newer than the one in the cache (another
        # write replaced that step): it is taken, and checked against the disk, as is one two heads disagree on
        changed = {
            t for t, e in rec.steps.items() if self.seen.get(t) != e
        } | rec.conflicts
        self.cache.update({t: rec.steps[t] for t in changed if t in rec.steps})
        if self.check is not None:
            self.check |= changed
        self.seen = dict(rec.steps)
        self._window(rec)
        self.ignored = {}
        listed: Set[str] = set()
        found = list_steps(
            root,
            s,
            self.cache,
            self.check,
            self.guards,
            self.adopt,
            self.ignored,
            listed,
        )
        if self.write_id is not None:
            self.own |= {t for t, e in found.items() if e.get("write") == self.write_id}
        steps = self.steps = {t: _seen_entry(e) for t, e in found.items()}
        _carry(
            root,
            s,
            rec,
            steps,
            self.cache,
            self.own,
            listed,
            set(self.guards),
            self.write_id is not None,
            self.gone,
        )
        # the window counts the steps whose files show: one kept unseen (see ``_carry``) holds no slot, so a lost file
        # never makes the window delete a real step. An unseen step the window would drop with it counted leaves the
        # record at once (it has no file to delete); one inside the window stays until ``UNSEEN_KEEP`` ends.
        by_value: Dict[int, str] = {}
        for t in sorted(steps):
            if _UNSEEN not in steps[t]:
                by_value.setdefault(T.micros(T.from_iso(steps[t]["value"])), t)
        keep_v, drop_v = T.retain(
            [T.from_iso(steps[t]["value"]) for t in by_value.values()], self.window
        )
        self.keep = {
            by_value[T.micros(v)]: steps[by_value[T.micros(v)]] for v in keep_v
        }
        unseen = {t: e for t, e in steps.items() if _UNSEEN in e}
        if unseen:
            every = [T.from_iso(steps[t]["value"]) for t in steps]
            within = {T.micros(v) for v in T.retain(every, self.window)[0]}
            for t, e in unseen.items():
                if T.micros(T.from_iso(e["value"])) in within:
                    self.keep[t] = e
                else:
                    self.gone.add(t)
        self.dropped = sorted(by_value[T.micros(v)] for v in drop_v)
        self.doc = _root_doc(s, self.keep, self.base)
        # the version is the commit: a new name, so it never overwrites another publish's. Then the versions it merged
        # go, and the marker and the root (views of it) are written.
        _write_version(
            root,
            rec.heads,
            self.keep,
            self.window,
            self.window_n,
            sorted(set(self.dropped) | self.gone),
            self.window_by,
        )
        _drop_versions(root, rec.heads + rec.merged)
        write_json(os.path.join(root, MARKER), {
            "writer": "gbx", "version": _version(), **asdict(s), "retain": self.window,
            "metadata": self.base, "steps": self.keep,
        })  # fmt: skip
        write_json(os.path.join(root, ROOT[s.layout]), self.doc)
        self.cache = {**self.cache, **steps}
        return found

    def _window(self, rec: _Record) -> None:
        """The window this round applies. A write that names none carries the record's. A write that names one ranks it
        once, after every window it read (``retain_n`` one more); when another publish set a window at the same time
        and it ranks higher, both apply that one, so two writes with different windows agree instead of taking turns.
        """
        if not self.explicit:
            self.window, self.window_n, self.window_by = (
                rec.retain,
                rec.retain_n,
                rec.retain_by,
            )
            return
        if self.rank is None:
            self.rank = (rec.retain_n + 1, self.by)
        other = (rec.retain_n, rec.retain_by)
        if other > self.rank:
            self.window, (self.window_n, self.window_by) = rec.retain, other
            self._say_lost(rec.retain)
        else:
            self.window, (self.window_n, self.window_by) = self.asked, self.rank

    def _say_lost(self, applied: Any) -> None:
        """Tell the user, once, that the window this write named lost to one another write set at the same time."""
        if (
            self.told
            or applied == self.asked
            or (applied is None and self.asked is None)
        ):
            return
        self.told = True
        text = (
            f"tile series: the window {_window_text(self.asked)} this write named for {self.root} was set at the same "
            f"time as {_window_text(applied)} by another write, which takes precedence, so {_window_text(applied)} "
            "applies, to both writes. Fix: write again with the window you want once the other write is done"
        )
        _log.warning("%s", text)
        # the writer runs on the cluster, where this log is not the notebook's: the export's status and the call that
        # wrote the series read the note from the root (see ``progress.export_note``)
        if (
            not self.note
        ):  # a direct write: no export call reads a note file, so none is left
            return
        try:
            from databricks.labs.gbx import progress

            progress.export_note(self.root, text, self.note_id)
        except Exception:  # noqa: BLE001 - a note is a courtesy
            pass

    def _settled(self, found: Dict[str, dict]) -> bool:
        """No step showed up since the round's listing (the settle check lists the names only: no stat, no open)."""
        self.names = os.listdir(self.root)
        if step_names(self.names, self.s) - set(self.ignored) == set(found):
            return True
        # a name this write has not seen is opened
        return set(
            list_steps(self.root, self.s, found, set(), None, self.adopt)
        ) == set(found)

    def finish(self) -> None:
        """Remove the guards checked above, sweep, and delete the steps the window dropped."""
        root, s, names = self.root, self.s, self.names
        for paths in self.guards.values():  # every guarded step was checked above
            for g in paths:
                if _own_or_stale(g, self.write_id):
                    end_replace(g)
        _clean_deleting(root, names)
        _clean_stale_partials(root, names)
        _clean_orphans(root, s, self.ignored, names, self.rec)
        _delete_steps(root, s, self.dropped)
        self.gone |= set(self.dropped)

    def confirm(self) -> Tuple[Set[str], Set[str]]:
        """``(this write's kept steps the root or the record misses, deleted steps the record still names)``, read back
        from the disk. No read when this write kept no step and deleted none."""
        mine = self.own & set(self.keep)
        if not mine and not self.dropped:
            return set(), set()
        rec = self._read()
        doc = _read_json(os.path.join(self.root, ROOT[self.s.layout])) or {}
        tokens = set((doc.get("time") or {}).get("tokens") or ())
        self.rec = rec
        return mine - tokens | mine - set(rec.steps), set(self.dropped) & set(rec.steps)

    def wait(self, reason: str = "") -> None:
        """Back off before the next round; the export's status says what it waits for (``_WAIT_PUBLISH`` or
        ``_WAIT_FILES``)."""
        reason = reason or _WAIT_PUBLISH
        if self.waiting != reason:
            self.waiting = reason
            _say_waiting(self.root, reason, self.write_id)
        else:  # still waiting: the mark's age is the time since this look, so a live write is never taken for a dead one
            _touch_waiting(self.root, self.write_id)
        self.k = _back_off(self.k)

    def done_waiting(self) -> None:
        """The wait is over: remove the mark, so the status stops saying so."""
        if self.waiting:
            self.waiting = ""
            _say_waiting(self.root, None, self.write_id)


_WAIT_PUBLISH = "publish"  # another write published meanwhile: this one merges
_WAIT_FILES = "files"  # this write's own step files do not show on this cluster yet


def _say_waiting(root: str, reason: Optional[str], write: Optional[str]) -> None:
    from databricks.labs.gbx import progress

    text = {_WAIT_PUBLISH: progress.WAIT_PUBLISH, _WAIT_FILES: progress.WAIT_FILES}.get(
        reason or ""
    )
    try:
        progress.export_waiting(root, text, write)
    except OSError:  # a status is a courtesy: never stop the write
        pass


def _touch_waiting(root: str, write: Optional[str]) -> None:
    from databricks.labs.gbx import progress

    progress.export_waiting_refresh(root, write)


_UNSEEN = "unseen"  # in a record entry: when a publish first kept the step with no file to show for it


def _seen_entry(e: dict) -> dict:
    return {k: v for k, v in e.items() if k != _UNSEEN} if _UNSEEN in e else e


def _carry(
    root: str,
    s: Settings,
    rec: _Record,
    steps: Dict[str, dict],
    cache: Dict[str, dict],
    own: Set[str],
    listed: Set[str],
    guarded: Set[str] = frozenset(),
    wait: bool = True,
    gone: Set[str] = frozenset(),
) -> None:
    """Add to ``steps`` the recorded steps the listing did not find complete and that may still be there. A Volume can
    show another machine's file late: a name the listing did not show is looked up by its path (no cost when the
    listing shows every step), and one the path shows is kept. One the path does not show either is kept, marked with
    the time it was first missed, for ``UNSEEN_KEEP`` seconds: a file another machine has just written may take that
    long to show. A name the listing showed that opens as no complete step is kept the same way when no guard names it
    (another machine's replace whose content shows late here); with a guard it is a replace that is running or was cut
    short, and it is not kept. After ``UNSEEN_KEEP``, and at once for a step a version dropped by its window and whose
    file is not there, it leaves the record: a file the path shows stays even when a head not yet merged names the step
    in its ``deleted`` (the step was written again since), and the window of this publish may still drop it. A step this
    publish deleted (``gone``) leaves at once whatever window another write set meanwhile. An unseen step holds no slot
    of the window, and one the window would drop leaves at once (see ``_Publish._round``). This write's own steps are never kept unseen: the
    publish looks again until their files show. A rebuild (``wait`` False: no write names its steps) takes the disk as it
    is, so a step whose file was removed leaves at once."""
    now = time.time()
    for tok in sorted((set(rec.steps) | own) - set(steps) - (listed & guarded)):
        entry = cache.get(tok) or rec.steps.get(tok)
        if entry is None or (tok in gone and tok not in own):
            continue
        if tok not in listed and os.path.exists(step_path(root, s, tok)):
            steps[tok] = _seen_entry(entry)
            continue
        if tok in own or not wait or tok in rec.deleted:
            continue
        first = entry.get(_UNSEEN)
        if first is None:
            steps[tok] = {**entry, _UNSEEN: now}
        elif now - float(first) < UNSEEN_KEEP:
            steps[tok] = entry


ORPHAN_AGE = (
    24 * 3600
)  # the leftovers of a write that has changed nothing for this long, and never ended, are removed
_SKEW = 600.0  # seconds two machines' file times may differ by: a write that began this soon after a file may own it
UNSEEN_KEEP = (
    2 * _SKEW
)  # how long the record keeps a step whose file no longer shows (see ``_carry``)


def _newest_change(
    root: str, s: Optional[Settings], write: str, toks: List[str], names: List[str]
) -> float:
    """The newest modification time of what write ``write`` left at ``root``: its mark, its unrecorded steps (a folder
    step's marker and zoom folders too), and its dot files (count files, temporary archives, guards).
    """
    paths = [os.path.join(root, f".{write}{_WRITING}")]
    for tok in toks:
        p = step_path(root, s, tok) if s is not None else os.path.join(root, tok)
        paths.append(p)
        if os.path.isdir(p):
            paths.append(os.path.join(p, _STEP_MARKER))
            try:
                paths += [os.path.join(p, z) for z in os.listdir(p)]
            except OSError:
                pass
    paths += [
        os.path.join(root, n) for n in names if n.startswith(".") and f".{write}." in n
    ]
    newest = 0.0
    for p in paths:
        try:
            newest = max(newest, os.path.getmtime(p))
        except OSError:
            pass
    return newest


def _mtime(path: str) -> Optional[float]:
    try:
        return os.path.getmtime(path)
    except OSError:
        return None


def _gone_writes(
    root: str,
    s: Optional[Settings],
    ignored: Dict[str, Optional[str]],
    names: List[str],
    now: float,
) -> Tuple[Set[str], List[float]]:
    """``(the writes that are gone, the start times of the writes still open)`` at ``root`` (see ``_clean_orphans``)."""
    marks = {
        n[1 : -len(_WRITING)]: _mtime(os.path.join(root, n))
        for n in names
        if n.startswith(".") and n.endswith(_WRITING)
    }
    marks = {w: m for w, m in marks.items() if m is not None}
    by_write: Dict[str, List[str]] = {}
    for tok, write in ignored.items():
        if write not in (None, _CUT, _EMPTY):
            by_write.setdefault(write, []).append(tok)
    gone = {
        w
        for w, m in marks.items()
        if now - m >= ORPHAN_AGE
        and now - _newest_change(root, s, w, by_write.get(w, []), names) >= ORPHAN_AGE
    }
    return gone, [m for w, m in marks.items() if w not in gone]


def _sweep_dotfiles(
    root: str,
    names: List[str],
    gone: Set[str],
    now: float,
    stale: float,
    rec: Optional[_Record] = None,
) -> None:
    """The marks of the writes that are gone, day-old task count files, and temporary files an hour old (a killed writer's
    half-written root file, or record version). ``rec`` is the record as the publish last read it: its temporary
    versions an hour old go, and so do the versions it found unreadable that are cut short (see ``_cut_version``).
    """
    for n in names:
        if not n.startswith("."):
            continue  # a step: never stat-ed here (a stat is a round trip on a Volume)
        path = os.path.join(root, n)
        if n.endswith(_WRITING) and n[1 : -len(_WRITING)] in gone:
            _remove_quietly(path)
        elif (
            n.startswith((".gbx-progress.", ".gbx-export-waiting.", _CLEARED))
            or _TMP in n
        ):
            limit = stale if _TMP in n else ORPHAN_AGE
            if now - (_mtime(path) or now) >= limit:
                _remove_quietly(path)
    if rec is None:
        return
    d = _log_dir(root)
    # a version that parses is never opened or removed here, however old: it may be the only head
    for n in rec.temps + rec.unreadable:
        path = os.path.join(d, n)
        if now - (_mtime(path) or now) < stale:
            continue  # a writer may still be on it
        if _TMP in n or _cut_version(path):
            _remove_quietly(path)


def _cut_version(path: str) -> bool:
    """Whether a version file is cut short (a kill part way through an in-place write): it opens on each of a few reads
    and never parses. A read that fails proves nothing (a Volume can fail one for a moment), so it keeps the file.
    """
    for k in range(_MARKER_READS):
        try:
            with open(path) as fh:
                text = fh.read()
        except OSError:
            return False
        try:
            doc = json.loads(text)
        except ValueError:
            doc = None
        if isinstance(doc, dict) and isinstance(doc.get("steps"), dict):
            return False
        if k < _MARKER_READS - 1:
            time.sleep(_MARKER_WAIT)
    return True


def _clean_orphans(
    root: str,
    s: Settings,
    ignored: Dict[str, Optional[str]],
    names: List[str],
    rec: Optional[_Record] = None,
) -> None:
    """Remove what a write that is gone left under ``root``.

    - A write is gone when its mark (``mark_write``) is a day old and nothing it left has changed for a day. Its stamped
      steps outside the record go, finished or not, and so does its mark. A stamp with no mark at this root is not ours:
      a copy from another series stays.
    - A file with no owner (a PMTiles file that is no complete archive, an empty step folder) goes once it is an hour old
      and every write still open at this root began after it: a write that began before it may still be copying it.
    - Task count files and temporary files a killed writer left go once they are a day and an hour old.
    A step with no stamp, and a folder that is not empty and names no write, are never removed.
    """
    from databricks.labs.gbx.pyrx.core.local_temp import DEFAULT_STALE_TTL_SECONDS

    now = time.time()
    gone, began = _gone_writes(root, s, ignored, names, now)

    def unclaimed(path: str) -> bool:
        m = _mtime(path)
        return (
            m is not None
            and now - m >= DEFAULT_STALE_TTL_SECONDS
            and all(b > m + _SKEW for b in began)
        )

    for tok, write in ignored.items():
        if write == _CUT:
            path = os.path.join(root, f"{tok}.pmtiles")
            if unclaimed(path):
                _remove_quietly(path)
        elif write == _EMPTY:
            path = os.path.join(root, tok)
            if unclaimed(path):
                try:
                    os.rmdir(path)  # only while it is empty
                except OSError:
                    pass
        elif write in gone:
            try:
                _delete_steps(root, s, [tok])
            except OSError:
                pass
    _sweep_dotfiles(root, names, gone, now, DEFAULT_STALE_TTL_SECONDS, rec)


def _remove_quietly(path: str) -> None:
    try:
        os.remove(path)
    except OSError:  # another writer removed it first
        pass


def begin(
    root: str,
    layout: str,
    kind: str,
    *,
    period=None,
    time_format=None,
    scheme="xyz",
    replace: bool = False,
) -> None:
    """Mark ``root`` as a series root before any task writes (a first write only), so a driver killed from here on leaves
    a root that append and overwrite both accept. The marker is provisional until ``publish`` replaces it; it records what
    a later write must agree with (layout, kind, period, timeFormat, scheme). ``replace`` writes it over an existing marker
    (an overwrite: the old marker stays until this one replaces it in one write)."""
    os.makedirs(root, exist_ok=True)
    if replace or not os.path.exists(os.path.join(root, MARKER)):
        write_json(
            os.path.join(root, MARKER),
            {
                "writer": "gbx", "status": PROVISIONAL, "layout": layout, "kind": kind,
                "period": period, "time_format": time_format, "scheme": scheme,
            },
        )  # fmt: skip


def _is_foreign(root: str) -> bool:
    """A non-empty folder that is no GeoBrix series: the marker is what makes a folder one."""
    try:
        return not os.path.isfile(os.path.join(root, MARKER)) and any(
            True for _ in os.scandir(root)
        )
    except (FileNotFoundError, NotADirectoryError):
        return False


def prepare_root(
    root: str, overwrite: bool, cleared: Optional[str] = None
) -> Optional[dict]:
    """The root of a series write, ready for tasks: an overwrite clears a series root; a folder that is not a series root
    is refused (always: no option skips it); the folder exists. Returns the marker, or None for a new series (a new root, or an
    overwrite: the caller calls ``begin(replace=True)``).

    ``cleared`` is the id a client's clear (``clear_root(hand_off=True)``) left in the root (a ``.gbx-cleared.{id}``
    file): when one is there, the steps are already gone, so the writer only removes the old root documents and marker (the
    new series is written under its own settings) and does not clear again, which would delete what was published since.
    Any other value is ignored: the clear and the foreign-folder refusal run.
    """
    if overwrite:
        done = (
            os.path.join(root, f"{_CLEARED}{cleared}")
            if isinstance(cleared, str) and _REV.fullmatch(cleared)
            else None
        )
        if (
            done is not None
            and os.path.isfile(done)
            and os.path.isfile(os.path.join(root, MARKER))
        ):  # the client's clear keeps the marker: a folder without one is no series, whatever files it holds
            os.remove(done)  # this id is spent: it never skips a clear again
            for n in sorted(_OWN_FILES - {MARKER}):
                _remove_quietly(os.path.join(root, n))
        else:
            clear_root(root)
    elif _is_foreign(root):
        raise _refuse(
            f"{root} is not empty and not a GeoBrix tile series",
            "write to an empty or new folder",
        )
    os.makedirs(root, exist_ok=True)
    # an overwrite starts a new series: the old marker (kept so that a kill leaves a series root) is replaced by the
    # caller's ``begin`` with ``replace=True``, and is not the series' marker meanwhile
    return None if overwrite else read_marker(root)


def _check_unit(unit: Any) -> None:
    if unit not in T.UNITS:
        raise _refuse(
            f"the token unit {unit!r} is not a unit",
            f"pass one of {', '.join(T.UNITS)}",
        )


def check_options(
    kind: str, *, period=None, retain=None, catalog="none", unit=None
) -> None:
    """The options of ``publish``, refused on the driver before any task runs (so a refusal never leaves steps with no root)."""
    if period is not None:
        T.parse_period(period)
    if unit is not None:
        _check_unit(unit)
    if retain is not None:
        T.retain(
            [T.from_micros(0, kind)], retain
        )  # a count below 1, a bad duration, a float
    if catalog == "stac" and kind == "local":
        _stac_datetime("", Settings("", kind, ""))


def scheme_and_compression(opts: Dict[str, str]):
    """``(scheme, gzip)`` of the lower-cased options of a folder writer; refuses a scheme or a compression it has not got."""
    scheme = str(opts.get("scheme", "xyz")).lower()
    if scheme not in ("xyz", "tms"):
        raise _refuse(f"scheme {scheme!r}", "use xyz or tms")
    compression = str(opts.get("tilecompression", "none")).lower()
    if compression not in ("none", "gzip"):
        raise _refuse(f"tileCompression {compression!r}", "use none or gzip")
    return scheme, compression == "gzip"


def check_writer_options(layout: str, opts: Dict[str, str], kind: str) -> str:
    """Every refusal of a series writer that needs no data (catalog, period, retain, timeUnit; scheme and tileCompression
    of a folder; shardZoom, tileType, tileCompression, bounds of PMTiles; metadata), for its lower-cased ``opts``; returns
    the catalog. The writers
    call it first in ``__init__`` and the exporter calls it before it removes the steps of an overwritten series, so a
    write the writer would refuse never clears anything."""
    catalog = str(opts.get("catalog") or "none").lower()
    if catalog not in ("none", "stac"):
        raise _refuse(
            f"a series catalog is none or stac, not {catalog!r}",
            "pass catalog='stac' or leave it unset",
        )
    from databricks.labs.gbx.ds._series_rows import metadata_option

    if layout == "folder":
        scheme_and_compression(opts)
        metadata_option("xyz_gbx", opts)
    else:
        from databricks.labs.gbx.ds.pmtiles import check_series_options

        check_series_options(opts)
        metadata_option("pmtiles_gbx", opts)
    check_options(
        kind,
        period=opts.get("period"),
        retain=opts.get("retain"),
        catalog=catalog,
        unit=opts.get("timeunit"),
    )
    return catalog


def end_unfinished(root: str) -> None:
    """Take the provisional marker away when it is all the root holds (an aborted first write leaves what it found)."""
    try:
        marker = read_marker(root)
        names = os.listdir(root)
    except (OSError, ValueError):
        return
    if marker is not None and marker.get("status") == PROVISIONAL and names == [MARKER]:
        os.remove(os.path.join(root, MARKER))


def _is_token(name: str, time_format: Optional[str]) -> bool:
    """Whether ``name`` is a step token as the writer makes it: the ISO basic form, or what the series' ``timeFormat``
    writes (it parses with it and writes back the same name)."""
    if time_format is None:
        return _TOKEN.fullmatch(name) is not None
    try:
        return dt.datetime.strptime(name, time_format).strftime(time_format) == name
    except ValueError:
        return False


def clear_plan(root: str) -> Tuple[List[str], "_Record"]:
    """What an overwrite clears at ``root``, from one listing and one read of the record: ``(entry names, the record)``.

    Only step entries go: those the record names, and unrecorded ones older than ``ORPHAN_AGE`` whose name is a step
    token as the writer makes it (a younger one may be a step another machine is writing, or has just published; a
    name such as a user's ``latest`` link is never ours). A name that is no step (a file of someone else's, a dot file,
    a folder named like an archive) stays. A link named like a step is a step entry, removed as a link. A step another
    write publishes after this read is not in the plan, so the clear never touches it.
    """
    entries = list(os.scandir(root))
    rec = _record(root)
    marker = read_marker(root) or {}
    layout, time_format = marker.get("layout"), marker.get("time_format")
    now = time.time()
    names: List[str] = []
    odd = 0
    for e in entries:
        n = e.name
        if n.startswith(".") or n in _OWN_FILES:
            continue
        file_step = n.endswith(".pmtiles")
        if file_step and layout == "folder":
            continue
        if file_step and e.is_dir(follow_symlinks=False):
            odd += 1  # a folder named like an archive is nobody's step
            continue
        if not file_step and (
            layout == "pmtiles"
            or not (e.is_dir(follow_symlinks=False) or e.is_symlink())
        ):
            continue
        tok = n[: -len(".pmtiles")] if file_step else n
        if not safe_token(tok):
            continue
        if tok in rec.steps:
            names.append(n)
            continue
        if not _is_token(tok, time_format):
            continue  # an unrecorded name the writer could not have made (a user's ``latest``, a backup): never ours
        try:
            young = now - e.stat(follow_symlinks=False).st_mtime < ORPHAN_AGE
        except OSError:
            continue
        if not young:
            names.append(n)
    if odd:
        _log.warning(
            "tile series: left %d folders named like archives under %s: they are no steps",
            odd,
            root,
        )
    return sorted(names), rec


def _remove_entries(root: str, names: List[str]) -> int:
    """Remove the step entries ``names`` under ``root``, one call each (a PMTiles file or any link is one ``remove`` of the
    entry itself, never of what it points to; a folder step is removed with its tiles). One already gone is no error.
    Returns how many it removed."""
    gone = 0
    for name in names:
        target = os.path.join(root, name)
        try:
            if name.endswith(".pmtiles") or os.path.islink(target):
                os.unlink(target)
            else:
                shutil.rmtree(target)
            gone += 1
        except FileNotFoundError:
            pass
    return gone


def _remove_root_docs(root: str) -> None:
    """Remove the root documents and, last, the marker (a kill in between leaves a root that is still a series)."""
    for n in sorted(_OWN_FILES - {MARKER}) + [MARKER]:
        _remove_quietly(os.path.join(root, n))


def clear_root(
    root: str,
    remove: Any = None,
    plan: Optional[Tuple[List[str], "_Record"]] = None,
    hand_off: bool = False,
) -> Tuple[int, Optional[str]]:
    """Clear a series root for an overwrite; refuses a non-empty folder that is not a series root. Returns
    ``(entries removed, the clear's id)``.

    It removes only what ``clear_plan`` names (the steps the record held when it looked, and old orphans), never the whole
    folder, then writes a record version that drops those steps and starts a new window (the old ``retain`` is not the new
    series'), and removes the root's documents and marker: the new series is written under its own settings. A step
    another write publishes meanwhile stays, in the folder and the record (the versions merge; the old steps are named
    deleted, so a version written from the old record does not bring them back). ``remove(root, names)`` removes the
    entries (the cluster does it for a big series); ``plan`` is the ``clear_plan`` the caller already made.

    The marker always stays (with no steps): it is replaced by the new write's ``begin``, never removed first, so a kill at
    any point after the deletes leaves a root that is still a series, which a rerun overwrite or an append accepts.

    ``hand_off`` is for a caller that clears now and writes later (the client, which clears on the cluster, then runs the
    write): it leaves a file named by the clear's id, and the writer that is handed the id (``prepare_root(cleared=...)``)
    does not clear again; the id is a file of its own, because a publish in between rewrites the marker.
    """
    if not os.path.isdir(root):
        return 0, None
    if plan is None and next(os.scandir(root), None) is None:
        return 0, None
    if not os.path.isfile(os.path.join(root, MARKER)):
        raise _refuse(
            f"{root} is not empty and not a GeoBrix tile series",
            "write to an empty or new folder",
        )
    names, rec = plan if plan is not None else clear_plan(root)
    if remove is not None:
        removed = remove(root, names)
    elif names:
        from databricks.labs.gbx import progress

        with progress.step(
            f"Clearing the {len(names):,} steps of the old series", beat=30
        ) as st:
            removed = _remove_entries(root, names)
            st.note(f"{removed:,} removed")
    else:
        removed = 0
    rev = None
    if rec.heads or rec.steps:
        # a new window: the old series' retain is not the new series' (a write that names none carries the record's)
        rev = _write_version(
            root, rec.heads, {}, None, rec.retain_n + 1, sorted(rec.steps), ""
        )
        _drop_versions(root, rec.heads + rec.merged)
    for n in sorted(_OWN_FILES - {MARKER}):
        _remove_quietly(os.path.join(root, n))
    write_json(os.path.join(root, MARKER), {**(read_marker(root) or {}), "steps": {}})
    if hand_off:
        rev = rev or uuid.uuid4().hex
        open(os.path.join(root, f"{_CLEARED}{rev}"), "w").close()
    return removed, rev


def _version() -> str:
    from databricks.labs.gbx import __version__

    return __version__
