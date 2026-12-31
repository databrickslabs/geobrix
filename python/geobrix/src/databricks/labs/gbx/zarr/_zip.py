"""The zip writer behind ``gbx_zarr_export(method="zip")`` (since 0.6.2).

A snapshot as one file: stored (not deflated) entries, because Zarr chunks are compressed already, written
to a stream that is never seeked. Python's ``zipfile`` writes a data descriptor after each entry when it
cannot seek, so the sizes need not be known when an entry starts. That is what a Volume mount wants
(``.claude/rules/uc-volumes.md``: sequential writes only); the file is complete only when its central
directory is written, last, so a reader never opens a half-written snapshot as a good one.

An entry is read in one of four forms. A local file path (a ``str``) is opened, sized with ``fstat`` and, up to
``INLINE`` bytes, read whole, all on a pool thread: nothing looks at the file in the thread that feeds the pool,
because on a Volume each look is a FUSE request (40-50 ms) and a serial one caps a many-object snapshot at about
20 objects a second. A zero-argument callable (or a ``Sized`` one, whose size is known) returns the bytes of an
object up to ``INLINE`` bytes and is read on the pool too. What the pool holds is bounded by the real bytes, not
by a count: half the memory budget (``_read._budget_bytes``), granted in entry order so the entry the writer
waits for is never starved by a later one. A ``Streamed`` object (a size and a function returning an iterator of
parts) and a local file above ``INLINE`` are written part by part, and the next part is read on a thread of its
own while the current one is written, so a large object is never in memory whole and its read overlaps the write.
Zip64 is forced (``force_zip64``) for
every streamed entry and file path, whatever its size estimate, and for an inline entry from
``zipfile.ZIP64_LIMIT``. That stdlib limit is 2 GiB less one byte, not 4 GiB: a stored entry above it that
was not forced raises, so forcing costs 20 bytes and is the safe default.
"""

from __future__ import annotations

import io
import os
import threading
import time
import zipfile
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Iterable, Iterator, NamedTuple

from databricks.labs.gbx.core._retry import _retry_transient

__all__ = [
    "INLINE",
    "MAX_AHEAD",
    "MIN_AHEAD",
    "NOMINAL_BYTES",
    "READ_THREADS",
    "ZIP64_LIMIT",
    "Sized",
    "Streamed",
    "local_entry",
    "write_zip",
]

ZIP64_LIMIT = 0xFFFFFFFF
INLINE = 32 << 20  # objects up to this many bytes are read whole, on the pool
_PART = 8 << 20  # bytes of a streamed entry written at a time
READ_THREADS = 32  # reader threads: a read is a FUSE request or a file read, I/O-bound and GIL-free, so more than the cores
MIN_AHEAD = 4  # entries read ahead, never fewer (Serverless's 64 MiB budget would otherwise leave one)
MAX_AHEAD = 64  # entries read ahead, never more (each is a task and a held handle)
NOMINAL_BYTES = (
    1 << 20
)  # what a callable of unknown size counts for against the budget (the documents, a few KB, are such)


class Streamed(NamedTuple):
    """An entry written part by part: ``size`` bytes (an estimate is allowed) from ``parts()``."""

    size: int
    parts: Callable[[], Iterable[bytes]]


class _Sequential(io.RawIOBase):
    """A write-only view of a file that says it cannot seek or tell, so ``zipfile`` writes data descriptors."""

    def __init__(self, f):
        super().__init__()
        self._f = f

    def writable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return False

    def tell(self):
        raise OSError("the snapshot is written as a stream")

    def write(self, b) -> int:
        self._f.write(b)
        return len(b)

    def flush(self) -> None:
        self._f.flush()


class Sized(NamedTuple):
    """An entry read whole on the pool whose size is known: ``read()`` returns ``size`` bytes."""

    size: int
    read: Callable[[], bytes]


class _Big(NamedTuple):
    """A local file found, on the pool, to be above ``INLINE``: the writer streams it."""

    path: str
    size: int


class _ByteGate:
    """Bytes held by the entries read ahead, against a limit, granted in the order the entries were submitted.

    A task asks for its bytes once it knows them; the grant waits for every earlier task to have been granted
    or passed over, and for room (or for nothing to be held, so one entry bigger than the limit still goes
    through alone). In-order grants mean the entry the writer is waiting for is never starved by a later one,
    which is what would deadlock a plain semaphore."""

    def __init__(self, limit: int):
        self._limit = max(1, int(limit))
        self._cond = threading.Condition()
        self._issued = self._serving = self._held = 0
        self._closed = False

    def ticket(self) -> int:
        with self._cond:
            self._issued += 1
            return self._issued - 1

    def acquire(self, ticket: int, n: int) -> None:
        with self._cond:
            self._cond.wait_for(
                lambda: self._closed
                or (
                    ticket == self._serving
                    and (self._held == 0 or self._held + n <= self._limit)
                )
            )
            if self._closed:
                raise RuntimeError("the zip write stopped")
            self._held += n
            self._serving += 1
            self._cond.notify_all()

    def skip(self, ticket: int) -> None:
        """A task that holds nothing (a big file, a failure) still passes its turn."""
        with self._cond:
            self._cond.wait_for(lambda: self._closed or ticket == self._serving)
            self._serving += 1
            self._cond.notify_all()

    def release(self, n: int) -> None:
        with self._cond:
            self._held -= n
            self._cond.notify_all()

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._cond.notify_all()


def _read_callable(reader, size: int, gate: _ByteGate, ticket: int):
    """A pool task: wait for ``size`` bytes of room, then read the object. Returns ``(bytes, bytes held)``."""
    gate.acquire(ticket, size)
    return reader(), size


def _read_path(path: str, gate: _ByteGate, ticket: int):
    """A pool task: open the file, size it with ``fstat``, and read it whole when it is up to ``INLINE``.
    Returns ``(bytes, bytes held)``, or ``(_Big, 0)`` for a file the writer streams."""
    turned = False
    try:
        f = _retry_transient(lambda: open(path, "rb"), attempts=3, backoff=0.2)
        with f:
            size = os.fstat(f.fileno()).st_size
            if size > INLINE:
                gate.skip(ticket)
                turned = True
                return _Big(path, size), 0
            gate.acquire(ticket, size)
            turned = True
            return (
                _retry_transient(
                    lambda: (f.seek(0), f.read())[1], attempts=3, backoff=0.2
                ),
                size,
            )
    finally:
        if not turned:
            gate.skip(ticket)


def local_entry(path: str) -> str:
    """The entry for the local file ``path``. It is the path itself: the pool sizes, opens and reads it (or, above
    ``INLINE``, the writer streams it), so making an entry looks at nothing."""
    return path


def _ahead(threads: int) -> int:
    """Entries read ahead: twice the threads, between ``MIN_AHEAD`` and ``MAX_AHEAD``. What they may hold is
    the gate's job, by real bytes."""
    return max(MIN_AHEAD, min(MAX_AHEAD, threads * 2))


def _byte_limit() -> int:
    """Bytes the entries read ahead may hold: half the task's memory budget (the writer holds the other half)."""
    from databricks.labs.gbx.zarr._read import _budget_bytes

    return _budget_bytes() // 2


def _parts_of(path: str) -> Iterator[bytes]:
    with open(path, "rb") as src:
        yield from iter(lambda: src.read(_PART), b"")


_END = object()


def _overlapped(parts: Iterable[bytes], reader: ThreadPoolExecutor) -> Iterator[bytes]:
    """``parts``, with the next one read on ``reader`` (a thread of its own, never one of the pool the gate can
    hold) while the caller writes the current one."""
    it = iter(parts)
    nxt = reader.submit(next, it, _END)
    try:
        while True:
            part = nxt.result()
            if part is _END:
                return
            nxt = reader.submit(next, it, _END)
            yield part
    finally:
        try:
            nxt.result()  # the generator is never closed while a read of it runs
        except (
            BaseException
        ):  # noqa: BLE001 - the error, if any, was or will be raised by the loop
            pass
        close = getattr(it, "close", None)
        if close:
            close()


def _put(z: zipfile.ZipFile, name: str, parts: Iterable[bytes], force: bool) -> int:
    info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
    info.compress_type = zipfile.ZIP_STORED
    n = 0
    with z.open(info, "w", force_zip64=force) as w:
        for part in parts:
            w.write(part)
            n += len(part)
    return n


def write_zip(
    to,
    entries: Iterable[tuple[str, Callable[[], bytes] | Sized | Streamed | str]],
    *,
    threads: int = READ_THREADS,
    timings: dict | None = None,
) -> tuple[int, int]:
    """Write ``entries`` (``(name, reader)`` in the order given) as stored members of a zip; return
    ``(entries written, bytes of their content)``.

    ``to`` is a path (created with ``"xb"``: an existing file is never opened) or a writable file object,
    which is never seeked (a seekable one is written through a view that refuses to). ``reader`` is one of:
    a zero-argument callable or a ``Sized`` (read whole on the pool); the path of a local file (the pool sizes
    it and reads it whole up to ``INLINE``, else it is streamed); a ``Streamed`` (streamed in parts). Reads run
    ahead on ``threads`` pool threads, within the bytes the memory budget allows; a streamed object's next part
    is read while the current one is written. Entries are always written in the order given. The caller owns
    a stream it passed; on an error nothing is cleaned up here.

    ``timings``, when a dict, gets ``read_wait_s`` (the writer blocked on a pool read: the time the reads are
    the limit), ``write_s`` (inside the zip write, which for a streamed object includes waiting for its next
    part) and ``close_s`` (finishing the zip: the central directory, the flush and the pool shutdown), so a slow
    export can be told apart by phase. The in-flight entries are at least ``MIN_AHEAD``
    unless the byte gate holds fewer: on a small budget a few large entries fill it.
    """
    if isinstance(to, (str, os.PathLike)):
        with open(to, "xb") as f:
            return write_zip(f, entries, threads=threads, timings=timings)
    if getattr(to, "seekable", lambda: False)():
        to = _Sequential(to)
    n = size = 0
    wait_s = write_s = 0.0
    window = _ahead(threads)
    gate = _ByteGate(_byte_limit())
    source = iter(entries)
    ahead: deque = deque()
    with (
        zipfile.ZipFile(to, "w", compression=zipfile.ZIP_STORED, allowZip64=True) as z,
        ThreadPoolExecutor(max_workers=threads) as pool,
        ThreadPoolExecutor(max_workers=1) as streamer,
    ):

        def submit(reader):
            """The future of a pool read (None: nothing is read ahead)."""
            if isinstance(reader, str):
                return pool.submit(_read_path, reader, gate, gate.ticket())
            if isinstance(reader, Sized):
                return pool.submit(
                    _read_callable, reader.read, reader.size, gate, gate.ticket()
                )
            if callable(reader):
                return pool.submit(
                    _read_callable, reader, NOMINAL_BYTES, gate, gate.ticket()
                )
            return None

        def fill() -> None:
            while len(ahead) < window:
                nxt = next(source, None)
                if nxt is None:
                    return
                name, reader = nxt
                ahead.append((name, reader, submit(reader)))

        try:
            fill()
            while ahead:
                name, reader, fut = ahead.popleft()
                fill()  # keep the pool busy while this one is written
                if fut is not None:
                    t0 = time.perf_counter()
                    result = fut.result()
                    fut = None  # the Future holds its result: let go of it so the bytes are freed with `data`
                    wait_s += time.perf_counter() - t0
                    data, held = result
                    del result
                    t0 = time.perf_counter()
                    if isinstance(data, _Big):
                        size += _put(
                            z, name, _overlapped(_parts_of(data.path), streamer), True
                        )
                    else:
                        size += _put(z, name, (data,), len(data) >= zipfile.ZIP64_LIMIT)
                        del data
                        gate.release(held)
                    write_s += time.perf_counter() - t0
                else:
                    t0 = time.perf_counter()
                    size += _put(z, name, _overlapped(reader.parts(), streamer), True)
                    write_s += time.perf_counter() - t0
                n += 1
            t_loop_end = time.perf_counter()
        except BaseException:
            gate.close()  # a task waiting for room must not outlive the write
            for _, _, fut in ahead:
                if fut is not None:
                    fut.cancel()
            raise
    if timings is not None:
        timings.update(
            read_wait_s=round(wait_s, 3),
            write_s=round(write_s, 3),
            close_s=round(time.perf_counter() - t_loop_end, 3),
        )
    return n, size
