"""NOAA and BOEM MarineCadastre AIS vessel points for one day, cut to a box and vessel types and thinned per vessel.

The US Coast Guard Navigation Center collects Automatic Identification System (AIS) reports. NOAA's Office for Coastal
Management and BOEM publish them on MarineCadastre.gov as one zip of a CSV for each day (``AIS_<YYYY>_<MM>_<DD>.zip``,
about 0.3 to 0.4 GB, millions of rows). ``download`` copies the zip to the driver's local disk as byte ranges on
threads, reads the CSV in batches, keeps the points inside ``bbox`` whose ``VesselType`` is wanted, keeps the first point
of each vessel in each ``thin_minutes`` bin, and writes one Parquet file to the output folder. It runs on the driver.

RUST-REVISIT: NO CANDIDATE. The row work is Arrow C++ (CSV parse, compare, filter, sort) over whole columns, with a
numpy pass for the bin boundaries; no step touches a row in Python. See the Rust register.
"""

import json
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

BASE = "https://coast.noaa.gov/htdata/CMSP/AISDataHandler"
MAX_ZIP_BYTES = 2 * 1024**3  # a day is 0.3-0.4 GB; a zip above this is refused
MAX_CSV_BYTES = 16 * 1024**3  # the CSV inside, uncompressed (about 1.5 GB a day)
PART_BYTES = 32 * 1024 * 1024  # each byte range of the zip
_BLOCK_BYTES = 64 * 1024 * 1024  # the CSV is read in batches of about this size
COLUMNS = ("MMSI", "BaseDateTime", "LAT", "LON", "SOG", "COG", "Heading", "VesselType")
_META_KEY = b"gbx:ais"


class AisDownloader:
    """One day of MarineCadastre AIS points as a Parquet file.

    ``_get`` replaces the fetch, ``(url, headers) -> bytes`` of the day's zip, for offline tests.
    """

    def __init__(self, *, base: str = BASE, _get: Optional[Callable] = None):
        self.base = base.rstrip("/")
        self._host = urlsplit(self.base).hostname or ""
        self._get = _get

    def url(self, day: date) -> str:
        return f"{self.base}/{day.year}/AIS_{day:%Y_%m_%d}.zip"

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
        clock-aligned bin of that many minutes (UTC); 0 keeps every point. The columns are ``MMSI``, ``BaseDateTime``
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
        url = self.url(day)
        local = new_local_temp_dir("gbx_ais_")
        try:
            zip_path = os.path.join(local, os.path.basename(url))
            try:
                self._fetch_zip(url, zip_path)
            except OSError as exc:
                raise OSError(
                    f"AIS {day}: {redact_urls(exc)}. Fix: check that the day is published at {self._host} "
                    "(MarineCadastre lists the days), then run it again."
                ) from exc
            table, n_read = _points(zip_path, box, types, thin)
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

    def _fetch_zip(self, url: str, path: str) -> None:
        """The day's zip on local disk: the injected fetch, or the checked ranged download."""
        if self._get is not None:
            with open(path, "wb") as fh:
                fh.write(self._get(url, None))
        else:
            hosts = (self._host,)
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
        if not zipfile.is_zipfile(path):
            raise OSError(
                f"{redact_urls(url)!r}: the answer is not a zip file. "
                "Fix: check the day and the base URL; a page from the server is not data."
            )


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
    return types


def _check_thin(thin_minutes) -> int:
    if (
        isinstance(thin_minutes, bool)
        or not isinstance(thin_minutes, int)
        or thin_minutes < 0
    ):
        raise ValueError(
            f"thin_minutes {thin_minutes!r} is not a whole number of minutes, 0 or more. "
            "Fix: pass 10 for a point every 10 minutes, or 0 to keep every point."
        )
    return thin_minutes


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


def _source_types():
    """The types the CSV columns are read as (the time in seconds, as the file holds it)."""
    import pyarrow as pa

    return {
        "MMSI": pa.int64(),
        "BaseDateTime": pa.timestamp("s"),
        "LAT": pa.float64(),
        "LON": pa.float64(),
        "SOG": pa.float64(),
        "COG": pa.float64(),
        "Heading": pa.float64(),
        "VesselType": pa.int32(),
    }


def _points(zip_path: str, box, types, thin_minutes: int):
    """``(table, rows read)``: the wanted points of the zip's CSV, thinned, with ``geom``, in the output schema."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.csv as pacsv

    w, s, e, n = box
    wanted = pa.array(types, pa.int32())
    kept = []
    n_read = 0
    with zipfile.ZipFile(zip_path) as zf:
        members = [
            m
            for m in zf.infolist()
            if not m.is_dir() and m.filename.lower().endswith(".csv")
        ]
        if not members:
            raise ValueError(
                f"{os.path.basename(zip_path)}: no .csv file inside (it holds {[m.filename for m in zf.infolist()][:3]}). "
                "Fix: check the day and the base URL."
            )
        member = members[0]
        if member.file_size > MAX_CSV_BYTES:
            raise OSError(
                f"{member.filename}: {member.file_size} bytes uncompressed, over the {MAX_CSV_BYTES}-byte limit. "
                "Fix: check the day and the base URL."
            )
        if member.file_size > 0:
            with zf.open(member) as fh:
                try:
                    reader = pacsv.open_csv(
                        fh,
                        read_options=pacsv.ReadOptions(block_size=_BLOCK_BYTES),
                        convert_options=pacsv.ConvertOptions(
                            include_columns=list(COLUMNS), column_types=_source_types()
                        ),
                    )
                except (pa.ArrowInvalid, pa.ArrowKeyError) as exc:
                    raise ValueError(
                        f"{member.filename}: the CSV lacks a column of {', '.join(COLUMNS)} ({exc}). "
                        "Fix: check the day and the base URL."
                    ) from exc
                for (
                    batch
                ) in reader:  # vectorscan: ok (streamed Arrow batches of the CSV)
                    n_read += batch.num_rows
                    t = pa.Table.from_batches([batch])
                    lon, lat = t["LON"], t["LAT"]
                    mask = pc.and_(
                        pc.and_(pc.greater_equal(lon, w), pc.less_equal(lon, e)),
                        pc.and_(pc.greater_equal(lat, s), pc.less_equal(lat, n)),
                    )
                    mask = pc.and_(mask, pc.is_in(t["VesselType"], value_set=wanted))
                    mask = pc.and_(
                        mask,
                        pc.and_(pc.is_valid(t["MMSI"]), pc.is_valid(t["BaseDateTime"])),
                    )
                    t = t.filter(mask)
                    if len(t):
                        kept.append(
                            _thin(t, thin_minutes)
                        )  # a batch keeps its first points only
    if kept:
        t = _thin(pa.concat_tables(kept), thin_minutes)
    else:
        t = pa.table({k: pa.array([], v) for k, v in _source_types().items()})
    return _with_geom(t), n_read


def _thin(t, thin_minutes: int):
    """``t`` sorted by vessel and time, with only the first point of each vessel in each clock-aligned bin."""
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


def _with_geom(t):
    """The output schema: ``BaseDateTime`` in microseconds, and ``geom`` as WKT ``POINT (lon lat)``."""
    import pyarrow as pa
    import pyarrow.compute as pc

    as_text = lambda name: pc.cast(t[name], pa.string())  # noqa: E731
    wkt = pc.binary_join_element_wise(
        pa.scalar("POINT ("),
        as_text("LON"),
        pa.scalar(" "),
        as_text("LAT"),
        pa.scalar(")"),
        pa.scalar(""),
    )
    t = t.append_column("geom", wkt)
    t = t.set_column(1, "BaseDateTime", pc.cast(t["BaseDateTime"], pa.timestamp("us")))
    return t.cast(_schema())
