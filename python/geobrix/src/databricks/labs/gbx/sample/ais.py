"""NOAA and BOEM MarineCadastre AIS vessel points for one day, cut to a box and vessel types and thinned per vessel.

The US Coast Guard Navigation Center collects Automatic Identification System (AIS) reports. NOAA's Office for Coastal
Management and BOEM publish them on MarineCadastre.gov, one file for each day, on two hosts:

- the current host, ``noaaocm.blob.core.windows.net``, which the NOAA InPort record names: a zstd-compressed CSV
  (``csv<YYYY>/ais-<YYYY>-<MM>-<DD>.csv.zst``, 190 to 260 MB, snake_case columns);
- the legacy host, ``coast.noaa.gov``, a zip of a CSV (``<YYYY>/AIS_<YYYY>_<MM>_<DD>.zip``, 0.3 to 0.4 GB), which
  lacks some days, and is the fallback for a day the current host does not hold (a 404).

``download`` copies the day's file to the driver's local disk as byte ranges on threads, reads the CSV in batches, keeps
the points inside ``bbox`` whose ``VesselType`` is wanted, keeps the first point of each vessel in each ``thin_minutes``
bin, and writes one Parquet file to the output folder. It runs on the driver.

RUST-REVISIT: NO CANDIDATE. The row work is Arrow C++ (CSV parse, compare, filter, sort) over whole columns, with a
numpy pass for the bin boundaries; no step touches a row in Python. See the Rust register.
"""

import json
import numbers
import os
import shutil
import zipfile
from datetime import date, datetime
from typing import Callable, Iterable, Optional, Sequence, Tuple
from urllib.parse import urlsplit

from databricks.labs.gbx.core import _http
from databricks.labs.gbx.core._http import redact_urls
from databricks.labs.gbx.ds._listing import to_local_path
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
from databricks.labs.gbx.sample._volume_io import (
    publish_file,
    space_needed,
    wait_for_space,
)

BASE = "https://noaaocm.blob.core.windows.net/ais/csv2"
LEGACY_BASE = "https://coast.noaa.gov/htdata/CMSP/AISDataHandler"
MAX_ZIP_BYTES = (
    2 * 1024**3
)  # a day is 0.2-0.4 GB compressed; a file above this is refused
# Sized from real days (2024-06-15, the largest seen: 9,983,533 reports, 1.01 GB of CSV once decoded; the legacy zip's CSV
# is about 1.5 GB), with headroom. A stream past any of them is not a day of AIS.
MAX_CSV_BYTES = 4 * 1024**3  # the CSV as decoded, whatever the file says it holds
MAX_REPORTS = 50_000_000  # reports read (a real day is about 10 million)
MAX_KEPT_ROWS = 25_000_000  # points kept before the final thinning (a real day keeps about 0.1 million in the default box)
PART_BYTES = 32 * 1024 * 1024  # each byte range of the zip
_BLOCK_BYTES = 64 * 1024 * 1024  # the CSV is read in batches of about this size
COLUMNS = ("MMSI", "BaseDateTime", "LAT", "LON", "SOG", "COG", "Heading", "VesselType")
# the CSV columns of each format, in the order of COLUMNS
_SOURCE_COLUMNS = {
    "zip": COLUMNS,
    "zst": (
        "mmsi",
        "base_date_time",
        "latitude",
        "longitude",
        "sog",
        "cog",
        "heading",
        "vessel_type",
    ),
}
_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"
_META_KEY = b"gbx:ais"


class AisDownloader:
    """One day of MarineCadastre AIS points as a Parquet file.

    ``base`` is the folder of the current host's yearly folders and ``legacy_base`` the legacy host's; ``legacy_base=None``
    turns the fallback off. ``_get`` replaces the fetch, ``(url, headers) -> bytes`` of the day's file, for offline tests;
    an error that carries ``response.status_code == 404`` is an absent day.
    """

    def __init__(
        self,
        *,
        base: str = BASE,
        legacy_base: Optional[str] = LEGACY_BASE,
        _get: Optional[Callable] = None,
    ):
        self.base = base.rstrip("/")
        self.legacy_base = legacy_base.rstrip("/") if legacy_base else None
        self._get = _get

    def url(self, day: date) -> str:
        """The day's file on the current host."""
        return f"{self.base}/csv{day.year}/ais-{day:%Y-%m-%d}.csv.zst"

    def legacy_url(self, day: date) -> Optional[str]:
        """The day's zip on the legacy host, or None when there is no fallback."""
        if self.legacy_base is None:
            return None
        return f"{self.legacy_base}/{day.year}/AIS_{day:%Y_%m_%d}.zip"

    @staticmethod
    def file_name(day: date) -> str:
        return f"ais_{day:%Y_%m_%d}.parquet"

    def download(
        self,
        day: date,
        out_dir: str,
        *,
        bbox: Tuple[float, float, float, float] = (-98.0, 18.0, -80.0, 31.0),
        vessel_types: Iterable[int] = range(70, 90),
        thin_minutes: int = 10,
    ) -> str:
        """Write ``<out_dir>/ais_<YYYY_MM_DD>.parquet`` and return its path.

        ``bbox`` is ``(west, south, east, north)`` in degrees, edges included. ``vessel_types`` are AIS ship type codes
        (70 to 89 are cargo ships and tankers). ``thin_minutes`` keeps, for each vessel, the first point of each
        bin of that many minutes, counted from the Unix epoch in UTC (a length that divides 1440, such as 10, starts
        its bins on the clock; another length shifts them from day to day); 0 keeps every point. The columns are ``MMSI``, ``BaseDateTime``
        (a timestamp with no zone, UTC), ``LAT``, ``LON``, ``SOG``, ``COG``, ``Heading``, ``VesselType`` and ``geom``
        (WKT ``POINT (lon lat)``), sorted by ``MMSI`` and time. A day with no such point gives a file with the columns
        and no rows. A file already there for the same options is kept.
        """
        day = _as_day(day)
        box = _check_bbox(bbox)
        types = _check_types(vessel_types)
        thin = _check_thin(thin_minutes)
        meta = json.dumps({"bbox": box, "vessel_types": types, "thin_minutes": thin})
        out_dir = to_local_path(out_dir)
        os.makedirs(out_dir, exist_ok=True)
        dest = os.path.join(out_dir, self.file_name(day))
        if _built_for(dest, meta):
            return dest
        urls = [u for u in (self.url(day), self.legacy_url(day)) if u]
        local = new_local_temp_dir("gbx_ais_")
        try:
            src, kind = self._fetch_day(day, urls, local)
            table, n_read = _points(src, kind, box, types, thin)
            table = table.replace_schema_metadata({_META_KEY: meta.encode()})
            print(
                f"... AIS {day}: {n_read:,} reports read, {len(table):,} points kept"
                + (
                    "; no points in the box for these vessel types"
                    if len(table) == 0
                    else ""
                ),
                flush=True,
            )
            tmp = os.path.join(local, os.path.basename(dest))
            import pyarrow.parquet as pq

            pq.write_table(table, tmp)
            publish_file(tmp, dest)
        finally:
            shutil.rmtree(local, ignore_errors=True)
        return dest

    def _fetch_day(self, day: date, urls, local: str):
        """``(local path, kind)`` of the day's file: the first of ``urls`` that holds it. Only an absent day (a 404) moves
        on to the next; any other error stops the run."""
        tried = []
        for i, url in enumerate(urls):
            kind = "zst" if url.endswith(".zst") else "zip"
            path = os.path.join(local, os.path.basename(url))
            tried.append(url)
            try:
                self._fetch_file(url, path, kind)
                return path, kind
            except OSError as exc:
                if os.path.exists(path):
                    os.remove(path)
                if _is_absent(exc) and i + 1 < len(urls):
                    print(
                        f"... AIS {day}: not at {urlsplit(url).hostname}; trying {urlsplit(urls[i + 1]).hostname}",
                        flush=True,
                    )
                    continue
                raise OSError(
                    f"AIS {day}: {redact_urls(exc)} (tried {', '.join(redact_urls(u) for u in tried)}). "
                    "Fix: check that the day is published (MarineCadastre lists the days), then run it again."
                ) from exc
        raise OSError(
            f"AIS {day}: no URL to fetch. Fix: pass a base URL."
        )  # pragma: no cover

    def _fetch_file(self, url: str, path: str, kind: str) -> None:
        """The day's file on local disk: the injected fetch, or the checked ranged download on the URL's own host."""
        if self._get is not None:
            body = self._get(url, None)
            with open(path, "wb") as fh:
                fh.write(body)
        else:
            hosts = (urlsplit(url).hostname or "",)
            probe = _http.probe_range(url, hosts)
            if probe.size is not None and probe.size > MAX_ZIP_BYTES:
                raise OSError(
                    f"{redact_urls(url)!r}: the file is {probe.size} bytes, over the {MAX_ZIP_BYTES}-byte limit. "
                    "Fix: check the day and the base URL."
                )
            wait_for_space(space_needed(probe.size), wait_s=0)
            _http.download_ranges(
                url,
                path,
                hosts,
                expected_size=probe.size,
                expected_etag=probe.etag,
                max_bytes=MAX_ZIP_BYTES,
                part_bytes=PART_BYTES,
            )
        if kind == "zip" and not zipfile.is_zipfile(path):
            raise OSError(
                f"{redact_urls(url)!r}: the answer is not a zip file. "
                "Fix: check the day and the base URL; a page from the server is not data."
            )
        if kind == "zst":
            with open(path, "rb") as fh:
                magic = fh.read(4)
            if magic != _ZSTD_MAGIC:
                raise OSError(
                    f"{redact_urls(url)!r}: the answer is not a zstd file. "
                    "Fix: check the day and the base URL; a page from the server is not data."
                )


def _is_absent(exc: BaseException) -> bool:
    """A 404: requests' ``HTTPError`` (and the injected test error) carry the response."""
    return getattr(getattr(exc, "response", None), "status_code", None) == 404


# ----- the arguments -----


def _as_day(day) -> date:
    if isinstance(day, datetime):
        return day.date()
    if isinstance(day, date):
        return day
    raise ValueError(
        f"day {day!r} is not a date. Fix: pass datetime.date(2024, 9, 26)."
    )


def _check_bbox(bbox: Sequence[float]) -> list:
    try:
        w, s, e, n = (float(v) for v in bbox)
    except (TypeError, ValueError):
        raise ValueError(
            f"bbox {bbox!r} is not four numbers. Fix: pass (west, south, east, north) in degrees."
        ) from None
    if not (-180 <= w < e <= 180 and -90 <= s < n <= 90):
        raise ValueError(
            f"bbox {bbox!r} is not (west, south, east, north) with west < east and south < north, in degrees. "
            "Fix: split a box that crosses the antimeridian into two."
        )
    return [w, s, e, n]


def _check_types(vessel_types: Iterable[int]) -> list:
    types = sorted({int(t) for t in vessel_types})
    if not types:
        raise ValueError(
            "vessel_types is empty. Fix: pass the AIS ship type codes to keep, such as range(70, 90)."
        )
    if types[0] < 0 or types[-1] > 2**31 - 1:
        raise ValueError(
            f"vessel_types {types[0]}..{types[-1]} is outside 0 to {2**31 - 1}. "
            "Fix: pass the AIS ship type codes to keep, such as range(70, 90)."
        )
    return types


def _check_thin(thin_minutes) -> int:
    if (
        isinstance(thin_minutes, bool)
        or not isinstance(thin_minutes, numbers.Integral)
        or thin_minutes < 0
    ):
        raise ValueError(
            f"thin_minutes {thin_minutes!r} is not a whole number of minutes, 0 or more. "
            "Fix: pass 10 for a point every 10 minutes, or 0 to keep every point."
        )
    return int(thin_minutes)


# ----- a file already built -----


def _built_for(path: str, meta: str) -> bool:
    """The file is Parquet and was built for these options (recorded in its schema metadata)."""
    if not os.path.exists(path):
        return False
    try:
        import pyarrow.parquet as pq

        got = (pq.read_schema(path).metadata or {}).get(_META_KEY)
        return got is not None and json.loads(got) == json.loads(meta)
    except Exception:  # noqa: BLE001 - an unreadable file is built again
        return False


# ----- reading, filtering and thinning -----


def _schema():
    import pyarrow as pa

    return pa.schema(
        [
            ("MMSI", pa.int64()),
            ("BaseDateTime", pa.timestamp("us")),
            ("LAT", pa.float64()),
            ("LON", pa.float64()),
            ("SOG", pa.float64()),
            ("COG", pa.float64()),
            ("Heading", pa.float64()),
            ("VesselType", pa.int32()),
            ("geom", pa.string()),
        ]
    )


def _source_types(kind: str):
    """The types the CSV columns are read as, by source name (the time in seconds, as the file holds it)."""
    import pyarrow as pa

    types = (
        pa.int64(),
        pa.timestamp("s"),
        pa.float64(),
        pa.float64(),
        pa.float64(),
        pa.float64(),
        pa.float64(),
        pa.int32(),
    )
    return dict(zip(_SOURCE_COLUMNS[kind], types))


class _CappedStream:
    """A read-only wrapper that counts the bytes read and raises ``OSError`` past ``cap``, so a small compressed file
    cannot decode without bound (a zstd stream can expand more than 10,000 to 1)."""

    closed = False

    def __init__(self, inner, cap: int, name: str):
        self._inner, self._cap, self._name, self.total = inner, cap, name, 0

    def readable(self):
        return True

    def seekable(self):
        return False

    def writable(self):
        return False

    def read(self, n=-1):
        data = self._inner.read(_BLOCK_BYTES if n is None or n < 0 else n)
        self.total += len(data)
        if self.total > self._cap:
            raise OSError(
                f"{self._name}: more than {self._cap} bytes of CSV after decoding; the stream was cut off. "
                "Fix: check the day and the base URL; a day of AIS is about 1 GB of CSV."
            )
        return data

    def close(self):
        self.closed = True


def _open_reader(stream, kind: str, name: str):
    """The streaming CSV reader over ``stream``; a CSV that lacks a wanted column is refused with a Fix."""
    import pyarrow as pa
    import pyarrow.csv as pacsv

    try:
        return pacsv.open_csv(
            pa.PythonFile(_CappedStream(stream, MAX_CSV_BYTES, name), mode="r"),
            read_options=pacsv.ReadOptions(block_size=_BLOCK_BYTES),
            convert_options=pacsv.ConvertOptions(
                include_columns=list(_SOURCE_COLUMNS[kind]),
                column_types=_source_types(kind),
            ),
        )
    except (pa.ArrowInvalid, pa.ArrowKeyError) as exc:
        raise ValueError(
            f"{name}: the CSV lacks a column of {', '.join(_SOURCE_COLUMNS[kind])} ({exc}). "
            "Fix: check the day and the base URL."
        ) from exc


def _csv_member(zf, src: str):
    members = [
        m
        for m in zf.infolist()
        if not m.is_dir() and m.filename.lower().endswith(".csv")
    ]
    if not members:
        raise ValueError(
            f"{os.path.basename(src)}: no .csv file inside (it holds {[m.filename for m in zf.infolist()][:3]}). "
            "Fix: check the day and the base URL."
        )
    member = members[0]
    if member.file_size > MAX_CSV_BYTES:
        raise OSError(
            f"{member.filename}: {member.file_size} bytes uncompressed, over the {MAX_CSV_BYTES}-byte limit. "
            "Fix: check the day and the base URL."
        )
    return member


def _points(src: str, kind: str, box, types, thin_minutes: int):
    """``(table, reports read)``: the wanted points of the day's CSV, thinned, with ``geom``, in the output schema."""
    import contextlib

    import pyarrow as pa
    import pyarrow.compute as pc

    w, s, e, n = box
    wanted = pa.array(types, pa.int32())
    kept = []
    n_read = 0
    n_kept = 0
    name = os.path.basename(src)
    with contextlib.ExitStack() as stack:
        if (
            kind == "zst"
        ):  # Arrow decodes the zstd stream as the CSV reader pulls from it
            stream = stack.enter_context(
                pa.CompressedInputStream(pa.OSFile(src, "rb"), "zstd")
            )
            empty = False
        else:
            zf = stack.enter_context(zipfile.ZipFile(src))
            member = _csv_member(zf, src)
            stream, empty = stack.enter_context(zf.open(member)), member.file_size == 0
        reader = (
            [] if empty else _open_reader(stream, kind, name)
        )  # an empty file holds no reports
        for batch in reader:  # vectorscan: ok (streamed Arrow batches of the CSV)
            n_read += batch.num_rows
            if n_read > MAX_REPORTS:
                raise OSError(
                    f"{name}: more than {MAX_REPORTS} reports; the stream was cut off. "
                    "Fix: check the day and the base URL."
                )
            t = pa.Table.from_batches([batch]).rename_columns(list(COLUMNS))
            lon, lat = t["LON"], t["LAT"]
            mask = pc.and_(
                pc.and_(pc.greater_equal(lon, w), pc.less_equal(lon, e)),
                pc.and_(pc.greater_equal(lat, s), pc.less_equal(lat, n)),
            )
            mask = pc.and_(mask, pc.is_in(t["VesselType"], value_set=wanted))
            mask = pc.and_(
                mask, pc.and_(pc.is_valid(t["MMSI"]), pc.is_valid(t["BaseDateTime"]))
            )
            t = t.filter(mask)
            h = t[
                "Heading"
            ]  # 511 is AIS for "no heading"; the current file leaves it empty
            t = t.set_column(
                6,
                "Heading",
                pc.if_else(pc.equal(h, 511.0), pa.scalar(None, pa.float64()), h),
            )
            if len(t):
                kept.append(
                    _thin(t, thin_minutes)
                )  # a batch keeps its first points only
                n_kept += len(kept[-1])
                if n_kept > MAX_KEPT_ROWS:
                    raise OSError(
                        f"{name}: more than {MAX_KEPT_ROWS} points kept. "
                        "Fix: narrow bbox or vessel_types, or raise thin_minutes."
                    )
    if kept:
        t = _thin(pa.concat_tables(kept), thin_minutes)
    else:
        t = pa.table(
            {k: pa.array([], v) for k, v in zip(COLUMNS, _source_types("zip").values())}
        )
    return _with_geom(t), n_read


def _thin(t, thin_minutes: int):
    """``t`` sorted by vessel and time, with only the first point of each vessel in each epoch-aligned bin."""
    import numpy as np
    import pyarrow as pa

    t = t.sort_by([("MMSI", "ascending"), ("BaseDateTime", "ascending")])
    if thin_minutes == 0 or len(t) < 2:
        return t
    mmsi = t["MMSI"].combine_chunks().to_numpy(zero_copy_only=False)
    secs = (
        t["BaseDateTime"]
        .cast(pa.int64())
        .combine_chunks()
        .to_numpy(zero_copy_only=False)
    )
    bins = secs // (thin_minutes * 60)
    keep = np.ones(len(t), dtype=bool)
    keep[1:] = (mmsi[1:] != mmsi[:-1]) | (bins[1:] != bins[:-1])
    return t.filter(pa.array(keep))


def _fixed(col):
    """A degree column as text with up to 7 decimals and no exponent: 1e-7 is ``0.0000001``, 27.0 is ``27``, and a value
    that rounds to zero has no sign. Vectorised: scaled to whole 1e-7 units, then split into its digits.
    """
    import pyarrow as pa
    import pyarrow.compute as pc

    units = pc.cast(pc.round(pc.multiply(col, 1e7)), pa.int64())
    mag = pc.abs(units)
    whole = pc.divide(mag, pa.scalar(10**7, pa.int64()))
    frac = pc.subtract(mag, pc.multiply(whole, pa.scalar(10**7, pa.int64())))
    frac_txt = pc.utf8_rtrim(pc.utf8_lpad(pc.cast(frac, pa.string()), 7, "0"), "0")
    whole_txt = pc.cast(whole, pa.string())
    text = pc.if_else(
        pc.equal(frac_txt, ""),
        whole_txt,
        pc.binary_join_element_wise(whole_txt, frac_txt, pa.scalar(".")),
    )
    return pc.if_else(
        pc.less(units, 0),
        pc.binary_join_element_wise(pa.scalar("-"), text, pa.scalar("")),
        text,
    )


def _with_geom(t):
    """The output schema: ``BaseDateTime`` in microseconds, and ``geom`` as WKT ``POINT (lon lat)``."""
    import pyarrow as pa
    import pyarrow.compute as pc

    wkt = pc.binary_join_element_wise(
        pa.scalar("POINT ("),
        _fixed(t["LON"]),
        pa.scalar(" "),
        _fixed(t["LAT"]),
        pa.scalar(")"),
        pa.scalar(""),
    )
    t = t.append_column("geom", wkt)
    t = t.set_column(1, "BaseDateTime", pc.cast(t["BaseDateTime"], pa.timestamp("us")))
    return t.cast(_schema())
