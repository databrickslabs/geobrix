"""Status lines for long notebook cells.

A cell that runs for ten minutes with no output looks stuck. Wrap the slow part in :func:`step`,
or loop with :func:`each`, and the cell prints what is running, how long it has taken and how long
it may still take. Every line starts with ``...`` and goes to standard output.

>>> with step("Tessellating B02 to H3 res 7", expected="about 5 min", of=(3, 9)) as s:
...     n = 50565          # the slow work goes here
...     s.rows(n)
... [3/9] Tessellating B02 to H3 res 7 (expect about 5 min)
... [3/9] done in 4 min 52 s: 50,565 rows

A daemon thread prints a ``still running`` line every ``beat`` seconds. The thread makes no Spark
calls and only prints, so it works on Serverless and on Spark Connect. The helper never counts rows
itself: pass in a number you already have.

A heartbeat says more than the time. On a Spark Connect session (Serverless, or a cluster in
standard access mode) it also shows the live stage, tasks and bytes read, which the session reports to
a callback the helper registers for the block. Pass ``status=`` a function that returns text and each
beat appends it too; the function must not call Spark (listing a folder is fine). A beat also says
when the step has run past the upper bound of ``expected``:

>>> with step("Exporting the series", expected="1 to 5 min", status=series_status(root)):
...     gbx_tiles_to_pmtiles(spark, table, root, time="all")
... Exporting the series (expect 1 to 5 min)
...     still running (Exporting the series): 3 min 9 s - Spark: stage 156, 8 of 32 tasks, 8 running, 66.3 MB read; 2,919 of 8,760 steps written, 140.0 MB, ~6 min to the last step, then the root
...     still running (Exporting the series): 6 min 25 s (past the expected 1 to 5 min) - Spark: stage 155, 0 of 2 tasks, 66.3 MB read; 8,760 of 8,760 steps written, 417.2 MB, writing the root
"""

from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
from contextlib import contextmanager
from typing import Any, Callable, Dict, Iterable, Iterator, Optional, Tuple

__all__ = [
    "step",
    "each",
    "format_elapsed",
    "expected_upper",
    "series_status",
    "export_started",
    "export_phase",
    "export_finished",
    "say_notes",
]

_clock = time.monotonic  # replaced in tests
_print_lock = threading.Lock()


def format_elapsed(seconds: float) -> str:
    """Seconds as ``12 s``, ``4 min 52 s`` or ``1 h 3 min``. Rounds to the nearest second."""
    total = max(0, int(round(seconds)))
    if total < 60:
        return f"{total} s"
    minutes, secs = divmod(total, 60)
    if minutes < 60:
        return f"{minutes} min {secs} s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours} h {minutes} min"


def _approx(seconds: float) -> str:
    """A time left, rounded: ``40 s``, ``7 min`` or ``1 h 3 min``."""
    total = max(0, int(round(seconds)))
    if total < 60:
        return f"{total} s"
    if total < 3600:
        return f"{max(1, round(total / 60))} min"
    return format_elapsed(total - total % 60)


_UNIT_SECONDS = {
    "s": 1,
    "sec": 1,
    "secs": 1,
    "second": 1,
    "seconds": 1,
    "min": 60,
    "mins": 60,
    "minute": 60,
    "minutes": 60,
    "h": 3600,
    "hr": 3600,
    "hrs": 3600,
    "hour": 3600,
    "hours": 3600,
}
_EXPECTED = re.compile(
    r"(\d+(?:\.\d+)?)(?:\s*(?:to|-|\u2013)\s*(\d+(?:\.\d+)?))?\s*([a-z]+)\b",
    re.IGNORECASE,
)


def expected_upper(text: Optional[str]) -> Optional[float]:
    """The upper bound, in seconds, that an ``expected`` text states: ``"1 to 15 min"`` is 900, ``"about 5 min"`` is
    300, ``"25-85 s each"`` is 85. None when the text has no number and unit."""
    if not text:
        return None
    for m in _EXPECTED.finditer(text):
        unit = _UNIT_SECONDS.get(m.group(3).lower())
        if unit is not None:
            return float(m.group(2) or m.group(1)) * unit
    return None


def _size(n: float) -> str:
    """Bytes as ``900 B``, ``20.0 KB``, ``34.6 MB`` or ``3.1 GB`` (powers of 1000)."""
    n = max(0, n)
    if n < 1000:
        return f"{int(n)} B"
    for unit in ("KB", "MB", "GB"):
        n /= 1000.0
        if n < 1000:
            return f"{n:.1f} {unit}"
    return f"{n / 1000.0:.1f} TB"


def _beat_line(
    short: str,
    elapsed: float,
    expected: Optional[Tuple[str, Optional[float]]],
    status: str,
) -> str:
    """One heartbeat line: the time, a note once past the expected upper bound, then the step's own status text."""
    line = f"...     still running ({short}): {format_elapsed(elapsed)}"
    if expected is not None and expected[1] is not None and elapsed > expected[1]:
        line += f" (past the expected {expected[0]})"
    if status:
        line += f" - {status}"
    return line


class _StatusCall:
    """Runs a status function for a heartbeat: never raises, and never makes a beat wait more than ``timeout`` seconds.

    A status that lists a slow folder can take longer than a beat. It keeps running on its own thread, and a beat shows
    the latest text that finished, with its age once that is more than a beat or two old, rather than nothing. No second
    call starts while one is still running (calls must not pile up).
    """

    def __init__(self, fn: Callable[[], str], timeout: float) -> None:
        self._fn = fn
        self._timeout = timeout
        self._thread: Optional[threading.Thread] = None
        self._last = ""
        self._at = _clock()
        self._lock = threading.Lock()

    def _run(self) -> None:
        try:
            text = str(self._fn() or "")
        except (
            Exception
        ):  # noqa: BLE001 - a status must never stop the work it describes
            return
        with self._lock:
            self._last, self._at = text, _clock()

    def text(self) -> str:
        if self._thread is None or not self._thread.is_alive():
            self._thread = threading.Thread(
                target=self._run, name="gbx-progress-status", daemon=True
            )
            self._thread.start()
        self._thread.join(self._timeout)
        with self._lock:
            text, age = self._last, _clock() - self._at
        if text and age > 2 * self._timeout + 1:
            return f"{text} (as of {format_elapsed(age)} ago)"
        return text


STALL_AFTER = 300.0  # seconds with no finished task before a beat says so
STAT_PER_CALL = 128  # steps one ``series_status`` call measures (see there)
ETA_MIN_STEPS = 5  # steps, and
ETA_MIN_SECONDS = 20.0  # seconds since the first, before a status shows the time left
SETTLE_AFTER = (
    3.0  # seconds a step file must be unchanged before a status counts it as written
)
STALE_AFTER = 60.0  # seconds without a report from the session before a beat shows the report's age


class _SparkProgress:
    """The live Spark progress of a block, from the callback a Spark Connect session offers.

    ``spark.registerProgressHandler(handler)`` (pyspark 4.0, Spark Connect only) calls ``handler(stages, inflight_tasks,
    operation_id, done)`` on the client as the server reports. The handler only stores the latest snapshot, so a beat
    reads memory and makes no Spark call. A classic session has no such method: ``active`` is False and the Spark part
    of a beat is left out.
    """

    def __init__(self, spark: Any, stall_after: float = STALL_AFTER) -> None:
        self._spark = spark
        self._stall = stall_after
        self._lock = threading.Lock()
        self._ops: dict = (
            {}
        )  # operation id -> (stages, inflight, done) of its latest report
        self._finished = (
            0  # tasks finished across the operations seen, at the last change
        )
        self._moved = _clock()  # when that count last rose
        self._heard = _clock()  # when the session last reported
        self.active = False
        reg = getattr(spark, "registerProgressHandler", None)
        if callable(reg):
            try:
                reg(self._handler)
                self.active = True
            except (
                Exception
            ):  # noqa: BLE001 - progress is a courtesy; never stop the work
                self.active = False

    def _handler(self, stages, inflight_tasks, operation_id, done) -> None:
        try:
            stages = list(stages)
            finished = sum(
                s.num_completed_tasks for s in stages
            )  # before the store: a report that fails here is dropped
            with self._lock:
                self._ops[operation_id] = (stages, inflight_tasks, bool(done))
                self._heard = _clock()
                if finished != self._finished:
                    self._finished = finished
                    self._moved = _clock()
        except Exception:  # noqa: BLE001
            pass

    def close(self) -> None:
        if self.active:
            try:
                self._spark.removeProgressHandler(self._handler)
            except Exception:  # noqa: BLE001
                pass
            self.active = False

    def text(self) -> str:
        """``Spark: stage 41, 212 of 864 tasks, 8 running, 3.2 GB read`` for the latest running operation, or ''."""
        try:
            return self._text()
        except (
            Exception
        ):  # noqa: BLE001 - a report this version cannot read must not end the heartbeat
            return ""

    def _text(self) -> str:
        with self._lock:
            ops = [(s, i) for s, i, d in self._ops.values() if not d and s]
            moved, heard = self._moved, self._heard
        if not ops:
            return ""
        stages, inflight = ops[-1]
        text = _spark_text(stages, inflight, _clock() - moved, self._stall)
        silent = _clock() - heard
        if (
            silent >= STALE_AFTER
        ):  # the session reports while its stages run; after that the report is old
            text += f" (last report {format_elapsed(silent)} ago)"
        return text


def _spark_text(stages, inflight, quiet: float, stall_after: float) -> str:
    """The Spark part of a beat from one report. ``quiet`` is the seconds since a task last finished."""
    live = [s for s in stages if not s.done]
    # a stage that has run all its tasks is not the one still working, even when a report keeps it not-done
    working = [s for s in live if s.num_completed_tasks < s.num_tasks]
    s = max(working or live or list(stages), key=lambda x: x.stage_id)
    text = (
        f"Spark: stage {s.stage_id}, {s.num_completed_tasks:,} of {s.num_tasks:,} tasks"
    )
    if inflight:
        text += f", {int(inflight):,} running"
    read = sum(x.num_bytes_read for x in stages)
    if read:
        text += f", {_size(read)} read"
    if inflight and quiet >= stall_after:
        text += f", no task finished in the last {_approx(quiet)}"
    return text


def _say(text: str) -> None:
    with _print_lock:
        print(text, file=sys.stdout, flush=True)


class _Step:
    """What :func:`step` yields: set the row count and a note for the end line."""

    def __init__(self) -> None:
        self._rows: Optional[int] = None
        self._note: Optional[str] = None
        self._text: str = ""

    def rows(self, n: int) -> None:
        """Show ``n`` rows on the end line. Pass a count you already computed."""
        self._rows = int(n)

    def note(self, text: str) -> None:
        """Show ``text`` after the row count on the end line."""
        self._note = str(text)

    def status(self, text: str) -> None:
        """Set the text each heartbeat shows after the time, for a loop in the block that knows its own progress, for
        example ``"file 4 of 10"``. A ``status=`` function passed to :func:`step` wins when it returns text.
        """
        self._text = str(text)

    def _tail(self, named: bool = False) -> str:
        parts = []
        if self._rows is not None:
            parts.append(f"{self._rows:,} rows")
        if self._note:
            parts.append(self._note)
        if not parts:
            return ""
        return (", " if named else ": ") + ", ".join(parts)


def _active_session() -> Any:
    """The session the cell runs in, or None (no pyspark, or no active session). Spark Connect and classic alike."""
    try:
        from pyspark.sql import SparkSession

        return SparkSession.getActiveSession()
    except Exception:  # noqa: BLE001
        return None


@contextmanager
def step(
    name: str,
    expected: Optional[str] = None,
    of: Optional[Tuple[int, int]] = None,
    beat: Optional[float] = 60,
    status: Optional[Callable[[], str]] = None,
    expected_s: Optional[float] = None,
    status_timeout: float = 3.0,
    spark: Any = None,
):
    """Print a start line, a heartbeat while the block runs and an end line.

    ``expected`` is free text shown as given, for example ``"about 5 min"``. ``of=(3, 9)`` adds
    ``[3/9]``. ``beat`` is the seconds between ``still running`` lines; ``None`` turns them off.
    The block can call ``.rows(n)``, ``.note(text)`` and ``.status(text)`` on the yielded object.
    When the block raises, the end line says ``failed after ...`` and the error goes on up.

    Each beat shows the live Spark stage, tasks and bytes read when the session is Spark Connect
    (the session in use, or ``spark``); a classic session shows nothing of Spark. ``status`` is a
    function that returns text, appended after that; it runs on the heartbeat thread, so it must not
    call Spark. An error in it is ignored, and one that takes longer than ``status_timeout`` seconds
    is skipped for that beat. Once the block has run past the upper bound of ``expected`` (read from
    the text, for example ``"1 to 15 min"``, or ``expected_s`` in seconds), each beat says
    ``(past the expected ...)``.
    """
    tag = f"[{of[0]}/{of[1]}] " if of else ""
    ender = tag or f"{name}: "  # an end line names its step when no [k/n] does
    hint = f" (expect {expected})" if expected else ""
    _say(f"... {tag}{name}{hint}")
    t0 = _clock()
    handle = _Step()
    stop = threading.Event()
    thread = None
    short = (
        name if len(name) <= 40 else name[:37] + "..."
    )  # names the step in a heartbeat
    bound = (
        (expected, expected_s if expected_s is not None else expected_upper(expected))
        if expected
        else None
    )
    call = _StatusCall(status, status_timeout) if status is not None else None
    live: Optional[_SparkProgress] = None
    if beat:
        sess = spark if spark is not None else _active_session()
        if sess is not None:
            live = _SparkProgress(sess)
            if not live.active:
                live = None

        def _beat() -> None:
            while not stop.wait(beat):
                parts = [
                    live.text() if live is not None else "",
                    (call.text() if call is not None else "") or handle._text,
                ]
                _say(
                    _beat_line(
                        short, _clock() - t0, bound, "; ".join(p for p in parts if p)
                    )
                )

        thread = threading.Thread(target=_beat, name="gbx-progress", daemon=True)
        thread.start()
    try:
        yield handle
    except BaseException:
        _finish(stop, thread, live)
        _say(f"... {ender}failed after {format_elapsed(_clock() - t0)}")
        raise
    _finish(stop, thread, live)
    _say(
        f"... {ender}done in {format_elapsed(_clock() - t0)}{handle._tail(named=not tag)}"
    )


def _finish(
    stop: threading.Event,
    thread: Optional[threading.Thread],
    live: Optional[_SparkProgress] = None,
) -> None:
    stop.set()
    if thread is not None:
        thread.join()
    if live is not None:
        live.close()


def each(items: Iterable, label: str, expected_each: Optional[str] = None) -> Iterator:
    """Loop over ``items`` and print ``... <label> 11 of 18`` before each one.

    ``expected_each`` is free text such as ``"25-85 s each"``. From the third item on, the line also
    shows ``about 7 min left``, from the mean time of the items done so far. After the last item
    a summary prints, for example ``... 18 HLS scenes done in 21 min 4 s``. When ``items`` has no
    length, the lines read ``... <label> 11`` and show no total or time left.
    """
    try:
        total = len(items)  # type: ignore[arg-type]
    except TypeError:
        total = None
    t_start = _clock()
    done = 0
    for item in items:
        pos = f"{done + 1} of {total}" if total is not None else f"{done + 1}"
        hints = []
        if expected_each:
            hints.append(f"expect {expected_each}")
        if total is not None and done >= 2:
            left = (total - done) * (_clock() - t_start) / done
            hints.append(f"about {_approx(left)} left")
        suffix = f" ({', '.join(hints)})" if hints else ""
        _say(f"... {label} {pos}{suffix}")
        yield item
        done += 1
    plural = label if done == 1 else f"{label}s"
    _say(f"... {done} {plural} done in {format_elapsed(_clock() - t_start)}")


# ---- the counts of a series export: the writer records how many steps it will write, a status reads the folder ----

EXPORT_FILE = ".gbx-export-progress.json"  # a dot name: a series listing skips it (an export that names no id)
EXPORT_PREFIX = ".gbx-export-progress."  # ``.gbx-export-progress.{export id}.json``: one export's record


def _export_path(root: str, export: Optional[str]) -> str:
    """The record of the export ``export`` under ``root``: one file per export, so two exports to one series at once
    never write or remove each other's. An id that is no write id (hex) names the file of an export with no id.
    """
    from databricks.labs.gbx.tiles._series import safe_write

    if export is not None and safe_write(export):
        return os.path.join(root, f"{EXPORT_PREFIX}{export}.json")
    return os.path.join(root, EXPORT_FILE)


def _export_names(root: str) -> list:
    try:
        names = os.listdir(root)
    except OSError:
        return []
    return [
        n
        for n in names
        if n == EXPORT_FILE or (n.startswith(EXPORT_PREFIX) and n.endswith(".json"))
    ]


def export_started(
    root: str,
    total: int,
    layout: str,
    phase: Optional[str] = None,
    write: Optional[str] = None,
    note: Optional[str] = None,
    export: Optional[str] = None,
) -> None:
    """Record, under the series ``root``, that an export of ``total`` steps (``layout`` ``"pmtiles"`` or ``"folder"``)
    began now, and which steps the root held already. The series exporters call this before the write and
    :func:`export_finished` after it; :func:`export_phase` marks the stages in between. ``phase`` names the stage the
    export begins in (gathering tiles when not given). ``write`` is the id of the write whose tasks count their steps
    (:class:`TaskProgress`); a status reads only the counts that carry it. ``note`` is the id the caller gave the write
    for its notes (:func:`export_note`): the status reads the note file it names, which is not the write's own id.
    ``export`` names the record (``note``, else ``write``, when not given): another export to the same root at the same
    time keeps its own record, counts and notes, and this call removes none of them. What a killed export left goes
    with the series' other leftovers once it is a day old.
    """
    os.makedirs(root, exist_ok=True)
    names = os.listdir(root)
    for n in names:
        if n.startswith(WAITING):  # the mark of a write that was killed while it waited
            _live_wait(os.path.join(root, n))
    held = sorted(n for n in names if not n.startswith("."))
    now = time.time()
    doc = {
        "total": int(total),
        "layout": layout,
        "started": now,
        "held": held,
        "phases": [[phase or PHASE_GATHERING, now]],
        "write": write,
        "note": note,
    }
    _write_export(root, doc, export if export is not None else (note or write))


PHASE_GATHERING = "gathering tiles"
PHASE_ARCHIVES = "writing archives"
PHASE_ROOT = "writing the root"


def _write_export(root: str, doc: dict, export: Optional[str]) -> None:
    with open(_export_path(root, export), "w") as fh:
        json.dump(doc, fh)


def export_phase(root: str, name: str, export: Optional[str] = None) -> None:
    """Mark that the export ``export`` under ``root`` has reached the stage ``name`` (for example ``"writing archives"``).
    The status line names it, and the record keeps when each stage began. No error when no export is recorded. With no
    ``export``, the export that began last is marked, which may be another export's when two run at once: a writer
    names its own.
    """
    path = _record_path(root, export)
    doc = _read_record(path)
    if doc is None:
        return
    doc.setdefault("phases", []).append([name, time.time()])
    with open(path, "w") as fh:
        json.dump(doc, fh)


WAITING = ".gbx-export-waiting."  # ``.gbx-export-waiting.{write id}.json``: what a write's publish waits for
WAIT_PUBLISH = (
    "on another write's publish"  # another write published to the series meanwhile
)
WAIT_FILES = "for this write's steps to show"  # its own step files do not show on this cluster yet


def export_waiting(
    root: str, reason: Optional[str], write: Optional[str] = None
) -> None:
    """Mark that the publish of write ``write`` under ``root`` waits (``reason``, for example :data:`WAIT_PUBLISH`), or
    no longer does (``None``). The status line says so, with how long it has waited. The mark is a small file of its own
    (never a rewrite of the export record, so it cannot undo a stage :func:`export_phase` wrote meanwhile).
    """
    path = os.path.join(root, f"{WAITING}{write or 'write'}.json")
    if not reason:
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        return
    with open(path, "w") as fh:
        json.dump({"for": str(reason)}, fh)


def export_waiting_refresh(root: str, write: Optional[str] = None) -> None:
    """Touch the mark of the write that goes on waiting, so its age says how long since it last looked, not how long
    since it first waited: a live write is never taken for a dead one (see :func:`_live_wait`).
    """
    try:
        os.utime(os.path.join(root, f"{WAITING}{write or 'write'}.json"))
    except OSError:  # a status is a courtesy
        pass


NOTE = ".gbx-export-note."  # ``.gbx-export-note.{write id}.json``: something the user should know about a write


def export_note(root: str, text: str, write: Optional[str] = None) -> None:
    """Leave a note under ``root`` for the user: the export's status line carries it, and the call that wrote the series
    prints it into the cell (:func:`say_notes`). The writer runs on the cluster, where its log is not the notebook's, so a
    note is a small file of its own, like the waiting mark."""
    try:
        with open(os.path.join(root, f"{NOTE}{write or 'write'}.json"), "w") as fh:
            json.dump({"note": str(text)}, fh)
    except OSError:  # a note is a courtesy: never stop the write
        pass


def _read_notes(root: str, names: Optional[list] = None) -> list:
    notes = []
    for n in names if names is not None else _waiting_names(root):
        if not n.startswith(NOTE):
            continue
        try:
            with open(os.path.join(root, n)) as fh:
                notes.append(str(json.load(fh).get("note") or ""))
        except (OSError, ValueError):
            continue
    return [x for x in notes if x]


def say_notes(root: str, write: Optional[str]) -> None:
    """Print the notes of the write ``write`` under ``root`` in the cell, once, and remove them. The series writers'
    callers run this after a write, with the id they gave it; another write's note stays for its own caller, and no id
    reads none."""
    if not write:
        return
    name = f"{NOTE}{write}.json"
    for text in _read_notes(root, [name]):
        _say(f"... {text}")
    try:
        os.remove(os.path.join(root, name))
    except OSError:
        pass


WAIT_STALE_AFTER = 900.0  # a publish waits ten minutes at most (``_series.CHANGE_WAIT``): a mark older than that, and a margin for clocks, has no write behind it
WAIT_LIST_EVERY = 15.0  # seconds between the status's listings of the root for the marks of waiting writes


def _live_wait(path: str) -> bool:
    """False, and the file removed, when the mark at ``path`` is older than any publish waits (its write was killed);
    True when it is a live write's (or its age cannot be read)."""
    try:
        if time.time() - os.path.getmtime(path) <= WAIT_STALE_AFTER:
            return True
        os.remove(path)
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return False


def _waiting_names(root: str) -> list:
    """The marks under ``root``: the waiting files and the notes (one listing for both)."""
    try:
        return [n for n in os.listdir(root) if n.startswith((WAITING, NOTE))]
    except OSError:
        return []


def _waiting_for(
    root: str, write: Optional[str], names: Optional[list] = None
) -> Optional[str]:
    """What the publish of ``write`` (any write's, when the export names none) waits for, or None. ``names`` are the
    marks a caller listed earlier (a status lists them now and then, not on every beat); the mark of a write that is
    gone (see :func:`_live_wait`) is no wait."""
    if write:
        names = [f"{WAITING}{write}.json"]
    elif names is None:
        names = _waiting_names(root)
    for n in names:
        if not n.startswith(WAITING):
            continue
        path = os.path.join(root, n)
        if not _live_wait(path):
            continue
        try:
            with open(path) as fh:
                return str(json.load(fh).get("for") or WAIT_PUBLISH)
        except FileNotFoundError:
            continue
        except (OSError, ValueError):  # being written: it waits all the same
            return WAIT_PUBLISH
    return None


def export_finished(
    root: str, export: Optional[str] = None, write: Optional[str] = None
) -> None:
    """Remove the record :func:`export_started` wrote for the export ``export``, and the counts of its write's tasks
    (``write``, else the one the record names); no error when they are not there. Another export's record and counts
    stay. With no ``export``, the record of the export that began last is removed, which may be another export's when
    two run at once: a writer names its own."""
    from databricks.labs.gbx.tiles._series import safe_write

    path = _record_path(root, export)
    if write is None:
        write = (_read_record(path) or {}).get("write")
    try:
        os.remove(path)
    except FileNotFoundError:
        pass
    if not safe_write(write):
        return
    prefix = f"{TASK_PROGRESS}{write}."
    try:
        for n in os.listdir(root):
            if n.startswith(prefix):
                try:
                    os.remove(os.path.join(root, n))
                except OSError:
                    pass
    except OSError:
        pass


TASK_PROGRESS = ".gbx-progress."  # ``.gbx-progress.{write id}.{task tag}.json``: one task's count of its finished steps


class TaskProgress:
    """The steps one task has finished, kept in a small file of its own under the series root: a status adds the files up,
    so the line shows the steps whose archives are whole (a name in the listing may be a file still being written) and
    costs no ``stat`` of the archives. The file names each step (token and bytes), so a step two attempts of a task both
    wrote (a retry, a speculative copy) counts once. It is rewritten at most every ``every`` seconds and at the end.
    """

    def __init__(self, root: str, write: str, tag: str, every: float = 2.0) -> None:
        self._path = os.path.join(root, f"{TASK_PROGRESS}{write}.{tag}.json")
        self._every = every
        self._lock = threading.Lock()
        self.steps: Dict[str, int] = {}
        self._at = 0.0

    def step_done(self, token: str, nbytes: int) -> None:
        """The step ``token`` is whole on the Volume, ``nbytes`` long."""
        with self._lock:
            now = time.time()
            self.steps[token] = int(nbytes)
            if now - self._at >= self._every:
                self._write(now)

    def close(self) -> None:
        with self._lock:
            if self.steps:
                self._write(time.time())

    def _write(self, now: float) -> None:
        self._at = now
        try:
            with open(self._path, "w") as fh:
                json.dump({"steps": self.steps}, fh)
        except OSError:  # a count is a courtesy: never stop the write
            pass


def _read_record(path: str) -> Optional[dict]:
    try:
        with open(path) as fh:
            rec = json.load(fh)
    except (OSError, ValueError):
        return None
    if not isinstance(rec, dict):
        return None
    from databricks.labs.gbx.tiles._series import safe_write

    for key in ("write", "note"):
        if rec.get(key) is not None and not safe_write(rec[key]):
            rec[key] = None
    return rec


def _newest(root: str) -> Tuple[str, Optional[dict]]:
    """``(path, record)`` of the export under ``root`` that began last (``(EXPORT_FILE path, None)`` when there is none)."""
    best: Optional[Tuple[float, str, dict]] = None
    for n in _export_names(root):
        path = os.path.join(root, n)
        rec = _read_record(path)
        if rec is None:
            continue
        try:
            started = float(rec.get("started") or 0.0)
        except (TypeError, ValueError):
            started = 0.0
        if best is None or started > best[0]:
            best = (started, path, rec)
    if best is None:
        return os.path.join(root, EXPORT_FILE), None
    return best[1], best[2]


def _record_path(root: str, export: Optional[str]) -> str:
    """The record file of ``export``; with none, the record of the export that began last."""
    return _export_path(root, export) if export is not None else _newest(root)[0]


def read_export(root: str, export: Optional[str] = None) -> Optional[dict]:
    """The record of the running export ``export`` under ``root``, or None; with no ``export``, the record of the export
    that began last. The record is a file under the root: its ``write`` and ``note`` become part of file names, so a
    value that is no write id (hex, as the writers make them) is dropped here, before any path is built, and read as
    missing."""
    if export is not None:
        return _read_record(_export_path(root, export))
    return _newest(root)[1]


def series_status(
    root: str, now: Callable[[], float] = time.time, export: Optional[str] = None
) -> Callable[[], str]:
    """A ``status=`` function for :func:`step` around a series export (``gbx_tiles_to_pmtiles`` or
    ``gbx_tiles_to_folder``) into ``root``. When two exports write to ``root`` at once, it follows the one that began
    last, or the one ``export`` names.

    Each call reads the export's record and lists the folder, and returns for example
    ``"1,204 of 8,760 steps written, 3.1 GB, ~14 min to the last step, then the root"``. It counts the steps this export
    has created (names the root did not hold when it began), so a step an append replaces is not counted. The time comes
    from the steps counted since the first call that saw one, over the time since then, once that is five steps and 20
    seconds (``~14 min``). Before that it is ``about``: all the steps done over the time since ``series_status`` was
    called, so the gathering of the tiles is in it. Either is the time to the last step; the root is written after it,
    and the line says so. Every time is this process's clock. A step counts once its file has not changed for a few
    seconds, so one still being written is not counted. No Spark call.

    While the export waits on another write's publish to the same series, the line ends with ``waiting 12 s on another
    write's publish``, and ``waiting 12 s for this write's steps to show`` while its own files do not show on this
    cluster yet (the time since a call first saw it wait).

    A Volume answers a ``stat`` in tens of milliseconds, and a beat may find thousands of new steps, so a call stats
    at most ``STAT_PER_CALL`` of them. The others count once their name has been listed for a few seconds, and the
    bytes are then the mean of the steps measured, times the count (the line says ``about``).
    """
    count = _StepCount(root, now)
    # with no ``export``, the record found is followed by its path: the root is listed again only while none is found,
    # and at most every ``WAIT_LIST_EVERY`` seconds (a root of thousands of steps is not listed on every beat)
    found = {
        "path": _export_path(root, export) if export is not None else None,
        "listed": None,
    }

    def record() -> Optional[dict]:
        if found["path"] is not None:
            rec = _read_record(found["path"])
            if rec is not None or export is not None:
                return rec
        clock = now()
        if found["listed"] is not None and clock - found["listed"] < WAIT_LIST_EVERY:
            return None
        found["listed"] = clock
        path, rec = _newest(root)
        found["path"] = path if rec is not None else None
        return rec

    def status() -> str:
        rec = record()
        if rec is None:
            return ""
        text = count.text(rec)
        write = rec.get("write")
        key = (
            rec.get("note") or write
        )  # the note file is named by the caller's note id; the waiting mark by the write
        # an export that names no id reads the notes that name none
        names = [f"{NOTE}{key or 'write'}.json"]
        return text + "".join(f". Note: {x}" for x in _read_notes(root, names))

    return status


def _stat_of(root: str, name: str):
    try:
        st = os.stat(os.path.join(root, name))
        return name, (st.st_size, st.st_mtime)
    except OSError:
        return None


class _StepCount:
    """The steps a series export has written, from a listing of its root (see :func:`series_status`)."""

    def __init__(self, root: str, now: Callable[[], float]) -> None:
        self.root = root
        self.now = now
        self.seen: dict = {}  # name -> (size, mtime) of a step counted and measured
        self.listed: dict = (
            {}
        )  # name -> when it was first listed, of a step not yet counted
        self.unmeasured: set = set()  # names counted by the time they were listed
        self.held: Optional[set] = None
        self.counts: dict = {}  # task count file -> its last count that read
        self.mark: Optional[Tuple[float, int]] = (
            None  # (clock, steps) at the first count: the rate starts here
        )
        self.created = (
            now()
        )  # made as the step starts: the first beat's rate runs from here
        self.waiting: Optional[float] = (
            None  # this clock when a beat first saw the export waiting on another write
        )
        self.wait_names: Optional[list] = (
            None  # the waiting marks the root held when last listed (an export naming no write)
        )
        self.wait_listed = 0.0  # this clock then

    def _new_names(self, rec: dict, pm: bool, clock: float) -> list:
        try:
            names = [e.name for e in os.scandir(self.root) if pm or e.is_dir()]
        except OSError:
            return []
        look = sorted(
            n
            for n in names
            if not n.startswith(".")
            and n not in self.seen
            and n not in self.unmeasured
            and n not in (self.held or ())
            and (not pm or n.endswith(".pmtiles"))
        )
        for n in look:
            self.listed.setdefault(n, clock)
        for n in [n for n in self.listed if n not in look]:
            del self.listed[n]  # gone before it counted (a step another write replaced)
        return look

    def _measure(self, names: list, phase: str, clock: float) -> None:
        if len(names) > 16:
            from concurrent.futures import ThreadPoolExecutor

            with ThreadPoolExecutor(8) as pool:
                found = list(pool.map(lambda n: _stat_of(self.root, n), names))
        else:
            found = [_stat_of(self.root, n) for n in names]
        for f in found:
            if f is None:
                continue
            name, (size, mtime) = f
            # a file is a step once it has not changed for a few seconds (or the root is being written: no archive is
            # still being written then); until then it is looked at again, so its bytes are the final ones
            if phase == PHASE_ROOT or (size > 0 and clock - mtime >= SETTLE_AFTER):
                self.seen[name] = (size, mtime)
                del self.listed[name]

    def _tasks(self, write: Optional[str]) -> Optional[Tuple[int, int]]:
        """``(steps, bytes)`` over the task counts of ``write`` (a step two attempts wrote counts once), or None when no
        task has written one."""
        if not write:
            return None
        prefix = f"{TASK_PROGRESS}{write}."
        try:
            files = [n for n in os.listdir(self.root) if n.startswith(prefix)]
        except OSError:
            return None
        if not files:
            return None

        def read(name):
            try:
                with open(os.path.join(self.root, name)) as fh:
                    return name, json.load(fh)
            except (
                OSError,
                ValueError,
            ):  # being rewritten: the last count that read stays
                return name, None

        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(8) as pool:
            for name, doc in pool.map(read, files):
                if isinstance(doc, dict):
                    self.counts[name] = doc
        steps: Dict[str, int] = {}
        for n in files:
            doc = self.counts.get(n)
            if doc is not None:
                steps.update(doc.get("steps") or {})
        return len(steps), sum(int(v) for v in steps.values())

    def text(self, rec: dict) -> str:
        total = int(rec["total"])
        phase = (rec.get("phases") or [[PHASE_GATHERING, 0]])[-1][0]
        clock = self.now()
        tasks = self._tasks(rec.get("write"))
        if (
            tasks is not None
        ):  # the tasks count their finished steps: exact, and no stat
            done, nbytes = tasks
            size = _size(nbytes)
        else:
            done, size = self._from_listing(rec, phase, clock)
        if done == 0:
            return f"0 of {total:,} steps written yet ({phase})"
        if self.mark is None:
            self.mark = (
                clock,
                done,
            )  # where the rate starts: both numbers are this process's
        text = f"{done:,} of {total:,} steps written"
        if size:
            text += f", {size}"
        # The rate is the steps counted since this status first saw a count, over the time of this process's own clock
        # since then; a rate from a few steps in a few seconds is a guess, so it waits for enough of both. Until then the
        # time is ``about``: every step done over the time since the status was made (the gathering of the tiles is in
        # it). Both are the time to the last step: the root is written after it, so the line says so. Both come from
        # this process's clock alone.
        c0, d0 = self.mark
        if done < total:
            if done - d0 >= ETA_MIN_STEPS and clock - c0 >= ETA_MIN_SECONDS:
                left = (total - done) * (clock - c0) / (done - d0)
                text += f", ~{_approx(left)} to the last step, then the root"
            elif clock - self.created >= 1.0:
                left = (total - done) * (clock - self.created) / done
                text += f", about {_approx(left)} to the last step, then the root"
        if phase == PHASE_ROOT:
            text += f", {phase}"
        write = rec.get("write")
        if not write and (
            self.wait_names is None or clock - self.wait_listed >= WAIT_LIST_EVERY
        ):
            self.wait_names, self.wait_listed = _waiting_names(self.root), clock
        waits = _waiting_for(self.root, write, self.wait_names)
        if waits:
            if self.waiting is None:
                self.waiting = clock
            text += f", waiting {format_elapsed(clock - self.waiting)} {waits}"
        else:
            self.waiting = None
        return text

    def _from_listing(self, rec: dict, phase: str, clock: float):
        """``(steps, bytes text)`` from the listing of the root, for a write whose tasks keep no
        count. A name is a step when its file has not changed for a few seconds, which needs a ``stat``; a call
        measures ``STAT_PER_CALL`` of them, and the other new names count by name (a driver writes a few at a time, so
        few of them are still being written). The bytes are then an estimate and read ``about``.
        """
        if self.held is None:
            self.held = set(rec.get("held", ()))
        pm = rec.get("layout") == "pmtiles"
        look = self._new_names(rec, pm, clock)
        self._measure(look[:STAT_PER_CALL], phase, clock)
        for name in look[STAT_PER_CALL:]:
            if name in self.listed:
                self.unmeasured.add(name)
                del self.listed[name]
        done = len(self.seen) + len(self.unmeasured)
        size = ""
        if pm and self.seen:
            mean = sum(v[0] for v in self.seen.values()) / len(self.seen)
            size = f"{'about ' if self.unmeasured else ''}{_size(int(mean * done))}"
        return done, size
