"""The zip writer behind ``gbx_zarr_export(method="zip")`` (since 0.6.2).

A snapshot as one file: stored (not deflated) entries, because Zarr chunks are compressed already, written
to a stream that is never seeked. Python's ``zipfile`` writes a data descriptor after each entry when it
cannot seek, so the sizes need not be known when an entry starts. That is what a Volume mount wants
(``.claude/rules/uc-volumes.md``: sequential writes only); the file is complete only when its central
directory is written, last, so a reader never opens a half-written snapshot as a good one.

An entry is read in one of three forms. A zero-argument callable returns the bytes of an object up to
``INLINE`` bytes; these are read ahead on a thread pool while the writer is busy with the entry before,
and the read-ahead is bounded by the memory budget (``_read._budget_bytes``). A ``Streamed`` object (a
size and a function returning an iterator of parts) and a local file path (a ``str``) are written part by
part in turn, so an object of any size is never in memory whole. Zip64 is forced (``force_zip64``) for
every streamed entry and file path, whatever its size estimate, and for an inline entry from
``zipfile.ZIP64_LIMIT``. That stdlib limit is 2 GiB less one byte, not 4 GiB: a stored entry above it that
was not forced raises, so forcing costs 20 bytes and is the safe default.
"""

from __future__ import annotations

import io
import os
import zipfile
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Iterable, Iterator, NamedTuple

from databricks.labs.gbx.core._retry import _retry_transient

__all__ = ["INLINE", "ZIP64_LIMIT", "Streamed", "local_entry", "write_zip"]

ZIP64_LIMIT = 0xFFFFFFFF
INLINE = 32 << 20  # objects up to this many bytes are read whole, on the pool
_PART = 8 << 20  # bytes of a streamed entry written at a time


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


def _read_object(reader: Callable[[], bytes]) -> bytes:
    """The bytes of one object (a pool task)."""
    return reader()


def _slurp(path: str) -> bytes:
    def read() -> bytes:
        with open(path, "rb") as f:
            return f.read()

    return _retry_transient(read, attempts=3, backoff=0.2)


def local_entry(path: str):
    """The entry for the local file ``path``: its bytes when it is up to ``INLINE``, else the path (streamed)."""
    if os.path.getsize(path) > INLINE:
        return path
    return lambda: _slurp(path)


def _window(threads: int) -> int:
    """Objects read ahead: at most ``2 x threads``, and no more than the budget holds at ``INLINE`` apiece (half)."""
    from databricks.labs.gbx.zarr._read import _budget_bytes

    return max(1, min(threads * 2, _budget_bytes() // (2 * INLINE)))


def _parts_of(path: str) -> Iterator[bytes]:
    with open(path, "rb") as src:
        yield from iter(lambda: src.read(_PART), b"")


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
    entries: Iterable[tuple[str, Callable[[], bytes] | Streamed | str]],
    *,
    threads: int = 8,
) -> tuple[int, int]:
    """Write ``entries`` (``(name, reader)`` in the order given) as stored members of a zip; return
    ``(entries written, bytes of their content)``.

    ``to`` is a path (created with ``"xb"``: an existing file is never opened) or a writable file object,
    which is never seeked (a seekable one is written through a view that refuses to). ``reader`` is a zero-argument callable returning the bytes, a ``Streamed``, or the path of a local
    file (streamed in 8 MiB parts). Callables are read ahead on ``threads`` pool threads; entries are always
    written in the order given. The caller owns a stream it passed; on an error nothing is cleaned up here.
    """
    if isinstance(to, (str, os.PathLike)):
        with open(to, "xb") as f:
            return write_zip(f, entries, threads=threads)
    if getattr(to, "seekable", lambda: False)():
        to = _Sequential(to)
    n = size = 0
    window = _window(threads)
    source = iter(entries)
    ahead: deque = deque()
    with (
        zipfile.ZipFile(to, "w", compression=zipfile.ZIP_STORED, allowZip64=True) as z,
        ThreadPoolExecutor(max_workers=threads) as pool,
    ):

        def fill() -> None:
            while len(ahead) < window:
                nxt = next(source, None)
                if nxt is None:
                    return
                name, reader = nxt
                fut = pool.submit(_read_object, reader) if callable(reader) else None
                ahead.append((name, reader, fut))

        try:
            fill()
            while ahead:
                name, reader, fut = ahead.popleft()
                fill()  # keep the pool busy while this one is written
                if fut is not None:
                    data = fut.result()
                    size += _put(z, name, (data,), len(data) >= zipfile.ZIP64_LIMIT)
                elif isinstance(reader, Streamed):
                    size += _put(z, name, reader.parts(), True)
                else:
                    size += _put(z, name, _parts_of(reader), True)
                n += 1
        except BaseException:
            for _, _, fut in ahead:
                if fut is not None:
                    fut.cancel()
            raise
    return n, size
