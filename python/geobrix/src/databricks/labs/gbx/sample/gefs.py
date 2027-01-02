"""NOAA GEFS ensemble forecast GRIB2 messages, fetched as byte ranges: one small GRIB2 file per run, member and lead.

GEFS (the Global Ensemble Forecast System) is on the public ``noaa-gefs-pds`` bucket, in the NOAA Open Data
Dissemination program. Each ``pgrb2a`` 0.5 degree file is about 15 MB and holds about 80 messages (a variable at a
level). Beside it, ``<file>.idx`` lists each message with its byte offset. ``download`` reads that index, asks the server
for the byte range of each wanted message only (kilobytes a message), and joins the pieces into one GRIB2 file. The file
is a valid GRIB2 stream, because a GRIB2 file is a sequence of whole messages.

Every request goes through ``core._http``: the host is checked against the bucket's host, and each range is fetched by
``_http.fetch_range``, which refuses a server that answers a range with the whole file, a length that is not the
range, and a stream that runs past it. It runs on the driver.
"""

import json
import os
import re
import shutil
import threading
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Callable, List, Optional, Sequence, Tuple

from databricks.labs.gbx.core import _http
from databricks.labs.gbx.core._http import redact_urls
from databricks.labs.gbx.ds._listing import to_local_path
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
from databricks.labs.gbx.sample._volume_io import publish_file

BUCKET = "noaa-gefs-pds"
IDX_MAX_BYTES = (
    8 * 1024 * 1024
)  # an index is tens of kilobytes; a body larger than this is not one
_BUCKET = re.compile(r"^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$")
_MEMBER = re.compile(r"^(gec00|gep\d{2})$")
_RANGE = re.compile(r"^bytes=(\d+)-(\d*)$")
_RUN_HOURS = (0, 6, 12, 18)


class GefsDownloader:
    """Fetch chosen GEFS messages of chosen runs, members and leads as one GRIB2 file each.

    ``_get`` replaces the fetch, ``(url, headers) -> bytes``, for offline tests. The downloader sends it the index URL
    with no ``Range`` header and each message with a ``Range: bytes=<first>-<last>`` header (``bytes=<first>-`` for the
    last message of a file).
    """

    MESSAGES = (
        ("TMP", "2 m above ground"),
        ("UGRD", "10 m above ground"),
        ("VGRD", "10 m above ground"),
        ("PRMSL", "mean sea level"),
    )

    def __init__(self, *, bucket: str = BUCKET, _get: Optional[Callable] = None):
        if not _BUCKET.match(bucket):
            raise ValueError(
                f"bucket {bucket!r} is not an S3 bucket name. Fix: pass a name of lower-case letters, digits and '-'."
            )
        self.bucket = bucket
        self._host = f"{bucket}.s3.amazonaws.com"
        self._hosts = (self._host,)
        self._sizes = {}
        self._lock = threading.Lock()
        self._get = _get or self._default_get

    # ----- the index -----

    @staticmethod
    def idx_ranges(
        idx_text: str, messages: Sequence[Tuple[str, str]]
    ) -> List[Tuple[int, Optional[int]]]:
        """The byte range ``(first, last)`` of each of ``messages`` (``(variable, level)`` pairs), in the order asked.

        A message ends one byte before the next message of the index begins. The last message of the file has no
        next one, so its ``last`` is ``None``: read to the end of the file. A message the index does not list, or
        lists twice with the same variable and level, raises ``ValueError``: a cube built without it, or from either
        of two, would be wrong without saying so.
        """
        entries = []  # (offset, variable, level)
        for line in idx_text.splitlines():
            f = line.strip().split(":")
            if len(f) >= 5 and f[0].isdigit() and f[1].isdigit():
                entries.append((int(f[1]), f[3], f[4]))
        if not entries:
            raise ValueError(
                "the index holds no message lines (<n>:<offset>:d=<date>:<variable>:<level>:...). "
                "Fix: check the run and the lead; the file may not be on the bucket yet."
            )
        offsets = sorted({o for o, _, _ in entries})
        out: List[Tuple[int, Optional[int]]] = []
        for var, level in messages:
            hits = [o for o, v, lv in entries if v == var and lv == level]
            if not hits:
                have = sorted({f"{v}:{lv}" for _, v, lv in entries})
                raise ValueError(
                    f"the message {var}:{level} is not in the index (it lists {len(have)} messages, for example "
                    f"{', '.join(have[:4])}). Fix: name a message as the index does, as (variable, level)."
                )
            if len(hits) > 1:
                raise ValueError(
                    f"the message {var}:{level} is listed twice in the index, at offsets {hits}. "
                    "Fix: the variable and level do not pick one message; narrow the request."
                )
            start = hits[0]
            i = bisect_right(offsets, start)
            out.append((start, None if i == len(offsets) else offsets[i] - 1))
        return out

    # ----- the fetch -----

    def _default_get(self, url: str, headers: Optional[dict] = None) -> bytes:
        """The checked fetch: the index as a capped download, a message as one ``_http.fetch_range``."""
        rng = (headers or {}).get("Range")
        if rng is None:
            local = new_local_temp_dir("gbx_gefs_idx_")
            try:
                path = os.path.join(local, "idx")
                _http.download(url, path, self._hosts, max_bytes=IDX_MAX_BYTES)
                with open(path, "rb") as fh:
                    return fh.read()
            finally:
                shutil.rmtree(local, ignore_errors=True)
        m = _RANGE.match(rng)
        if m is None:
            raise ValueError(
                f"Range {rng!r} is not 'bytes=<first>-[<last>]'. Fix: pass a range as idx_ranges gives it."
            )
        size = self._size(url)
        first = int(m.group(1))
        last = int(m.group(2)) if m.group(2) else size - 1
        try:
            return _http.fetch_range(url, first, last, size, self._hosts)
        except Exception:
            with (
                self._lock
            ):  # a rewritten run has another size: the next try asks for it again
                self._sizes.pop(url, None)
            raise

    def _size(self, url: str) -> int:
        """The file's size from a one-byte probe, kept for the next range of the same file."""
        with self._lock:
            size = self._sizes.get(url)
        if size is None:
            probe = _http.probe_range(url, self._hosts)
            if not probe.supports_range or probe.size is None:
                raise OSError(
                    f"{url!r}: the server does not serve byte ranges, or did not say the size. "
                    "Fix: a range is the point of this download; check the bucket and the run."
                )
            size = probe.size
            with self._lock:
                self._sizes[url] = size
        return size

    # ----- the download -----

    def url(self, run: datetime, member: str, lead: int) -> str:
        hh = f"{run.hour:02d}"
        return (
            f"https://{self._host}/gefs.{run:%Y%m%d}/{hh}/atmos/pgrb2ap5/"
            f"{member}.t{hh}z.pgrb2a.0p50.f{lead:03d}"
        )

    @staticmethod
    def file_name(run: datetime, member: str, lead: int) -> str:
        return f"gefs_{run:%Y%m%d%H}_{member}_f{lead:03d}.grib2"

    def download(
        self,
        out_dir: str,
        *,
        runs: Sequence[datetime],
        members: Sequence[str],
        leads: Sequence[int],
        messages: Sequence[Tuple[str, str]] = MESSAGES,
        workers: int = 8,
    ) -> List[str]:
        """Write one GRIB2 file for each run, member and lead; return the paths in that order (runs outermost).

        A file already there is kept when it is whole (it starts with ``GRIB`` and ends with ``7777``) and its stamp
        says it was built from these ``messages``, in this order, of this bucket, and has the size the stamp saw. The stamp is a hidden
        file beside it, ``.<name>.stamp``, written after the file lands, so a write that was cut off is never kept.
        Both are written in place, with no scratch folder or rename: on a Volume those are slow metadata steps.
        A changed list of ``messages`` builds the file again.
        """
        runs_utc = [_utc_run(r) for r in runs]
        members = list(members)
        for mb in members:
            if not _MEMBER.match(str(mb)):
                raise ValueError(
                    f"member {mb!r} is not a GEFS member. Fix: use 'gec00' (the control) or 'gepNN', such as 'gep01'."
                )
        lead_list = [int(x) for x in leads]
        if any(x < 0 for x in lead_list):
            raise ValueError(
                "a lead is a number of hours from the run, 0 or more. Fix: pass leads such as range(0, 121, 6)."
            )
        messages = [(str(v), str(lv)) for v, lv in messages]
        if not messages:
            raise ValueError(
                "messages is empty. Fix: name at least one (variable, level)."
            )
        out_dir = to_local_path(out_dir)
        os.makedirs(out_dir, exist_ok=True)
        with self._lock:
            self._sizes.clear()  # a run may have been rewritten since the last call
        jobs = list(
            dict.fromkeys(
                (r, mb, ld) for r in runs_utc for mb in members for ld in lead_list
            )
        )
        paths = [os.path.join(out_dir, self.file_name(*j)) for j in jobs]

        # set by the first file that fails: each file not yet started checks it, so the workers stop at once and
        # do not depend on the main thread cancelling the pending files after it sees the error
        stop = threading.Event()

        def one(i: int) -> str:
            run, mb, ld = jobs[i]
            dest = paths[i]
            if stop.is_set():
                return dest  # not started: a file has failed, and that error is the one raised
            if _kept(dest, messages, self.bucket):
                return dest
            where = f"GEFS {run:%Y-%m-%d %Hz} {mb} f{ld:03d}"
            try:
                self._fetch_file(self.url(run, mb, ld), messages, dest)
            except (
                ValueError
            ) as exc:  # an index that lacks a message, a range off the file
                stop.set()
                raise ValueError(f"{where}: {redact_urls(exc)}") from exc
            except OSError as exc:
                stop.set()
                raise OSError(
                    f"{where}: {redact_urls(exc)}. Fix: check that the run is on the "
                    f"bucket ({self._host}), then run download again into the same folder: each file that was written "
                    "whole, with its stamp, is kept, and only the others are fetched."
                ) from exc
            except BaseException:
                stop.set()
                raise
            return dest

        if jobs:
            with ThreadPoolExecutor(max(1, min(workers, len(jobs)))) as pool:
                done = list(pool.map(one, range(len(jobs))))
        else:
            done = []
        print(f"... GEFS: {len(done)} files in {out_dir}", flush=True)
        return done

    def _fetch_file(self, url: str, messages, dest: str) -> None:
        """The index, then each wanted message as its byte range, joined and written whole."""
        idx = self._get(url + ".idx", None).decode("utf-8", "replace")
        pieces = []
        for first, last in self.idx_ranges(idx, messages):
            rng = f"bytes={first}-{'' if last is None else last}"
            piece = bytes(self._get(url, {"Range": rng}))
            if not (piece[:4] == b"GRIB" and piece[-4:] == b"7777"):
                raise OSError(
                    f"{url}: {rng} is not a whole GRIB message (it must start with GRIB and end with 7777). "
                    "Fix: the index and the file disagree; the run may be rewriting, so try again later."
                )
            # a GRIB2 message gives its own total length in section 0 (bytes 8 to 15): the piece must be exactly that
            if len(piece) >= 16 and piece[7] == 2:
                total = int.from_bytes(piece[8:16], "big")
                if total != len(piece):
                    raise OSError(
                        f"{url}: {rng} is {len(piece)} bytes, and its GRIB section 0 gives a total length of {total}. "
                        "Fix: the index and the file disagree; the run may be rewriting, so try again later."
                    )
            pieces.append(piece)
        local = new_local_temp_dir("gbx_gefs_")
        try:
            tmp = os.path.join(local, os.path.basename(dest))
            with open(tmp, "wb") as fh:
                for p in pieces:
                    fh.write(p)
            _drop_stamp(
                dest
            )  # the old build's stamp goes first: a cut-off rewrite must not leave it vouching
            # in place: the stamp, written after it, says the file is whole, and a scratch folder and a rename per
            # file serialise on a Volume
            publish_file(tmp, dest, in_place=True)
            _write_stamp(
                dest, messages, self.bucket
            )  # last: a file with no stamp is built again
        finally:
            shutil.rmtree(local, ignore_errors=True)


def _utc_run(run: datetime) -> datetime:
    if not isinstance(run, datetime):
        raise ValueError(
            f"run {run!r} is not a datetime. Fix: pass datetime(2024, 9, 24, 0) for the 00Z run."
        )
    if run.tzinfo is not None:
        run = run.astimezone(timezone.utc).replace(tzinfo=None)
    if run.hour not in _RUN_HOURS or run.minute or run.second or run.microsecond:
        raise ValueError(
            f"run {run:%Y-%m-%d %H:%M} is not a GEFS cycle. Fix: runs start at 00, 06, 12 or 18 UTC."
        )
    return run


def _stamp_path(path: str) -> str:
    return os.path.join(os.path.dirname(path), f".{os.path.basename(path)}.stamp")


def _drop_stamp(path: str) -> None:
    try:
        os.remove(_stamp_path(path))
    except FileNotFoundError:
        pass


def _write_stamp(path: str, messages, bucket: str) -> None:
    """Record what ``path`` was built from: the bucket, the messages in order, and its size. Written whole, after the
    file."""
    local = new_local_temp_dir("gbx_gefs_stamp_")
    try:
        tmp = os.path.join(local, "stamp")
        with open(tmp, "w") as fh:
            json.dump(
                {
                    "bucket": bucket,
                    "messages": [list(m) for m in messages],
                    "size": os.path.getsize(path),
                },
                fh,
            )
        publish_file(
            tmp, _stamp_path(path), in_place=True
        )  # a stamp cut off part way is not JSON, so it keeps nothing
    finally:
        shutil.rmtree(local, ignore_errors=True)


def _kept(path: str, messages, bucket: str) -> bool:
    """The file is whole and its stamp says it was built from ``messages`` of ``bucket`` and has the size it has now."""
    if not _grib_whole(path):
        return False
    try:
        with open(_stamp_path(path)) as fh:
            stamp = json.load(fh)
        return (
            stamp["bucket"] == bucket
            and stamp["messages"] == [list(m) for m in messages]
            and stamp["size"] == os.path.getsize(path)
        )
    except (OSError, ValueError, KeyError, TypeError):
        return False


def _grib_whole(path: str) -> bool:
    """A file that starts with the GRIB marker and ends with the GRIB2 end marker (``7777``)."""
    try:
        size = os.path.getsize(path)
        if size < 8:
            return False
        with open(path, "rb") as fh:
            head = fh.read(4)
            fh.seek(size - 4)
            return head == b"GRIB" and fh.read(4) == b"7777"
    except OSError:
        return False
