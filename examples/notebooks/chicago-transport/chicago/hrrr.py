"""NOAA HRRR surface fields by byte range: only the fields you name, as one small GRIB2 file.

HRRR (High-Resolution Rapid Refresh) is a NOAA model on the public `noaa-hrrr-bdp-pds` bucket, free, no key. Each
analysis or forecast file is about 140 MB, but its `.idx` sidecar lists where every field starts, so seven fields come
down as about 9 MB and one as under 1 MB. Credit "NOAA" (`attribution.NOAA_HRRR`).

`wanted` entries are the idx's `VAR:level` text, for example `"TMP:2 m above ground"`. Accumulated precipitation
(`APCP:surface`) is empty in the analysis (`fxx=0`); ask for it from `fxx=1`.
"""

import os

from . import _cache, _http

BASE = "https://noaa-hrrr-bdp-pds.s3.amazonaws.com"

DEFAULT_FIELDS = (
    "TMP:2 m above ground",
    "GUST:surface",
    "UGRD:10 m above ground",
    "VGRD:10 m above ground",
    "CSNOW:surface",
    "SNOD:surface",
    "VIS:surface",
)


def grib_url(t, fxx=0):
    """The surface file of the run at datetime `t` (UTC, whole hours) and forecast hour `fxx`."""
    return f"{BASE}/hrrr.{t:%Y%m%d}/conus/hrrr.t{t:%H}z.wrfsfcf{fxx:02d}.grib2"


def idx_ranges(idx_text, wanted):
    """Byte ranges for the `wanted` fields: a list of `(start, end, name)` in file order.

    An idx line is `msg:offset:d=YYYYMMDDHH:VAR:level:forecast:`. A field ends one byte before the next line's offset; the
    last field in the file has no next line, so its `end` is None (an open range: to the end of the file). A wanted name
    that is not in the file raises, so a typo is never a silently missing field.
    """
    lines = [ln.split(":") for ln in idx_text.splitlines() if ln.strip()]
    offsets = [int(p[1]) for p in lines]
    out = []
    for name in wanted:
        hits = [i for i, p in enumerate(lines) if f"{p[3]}:{p[4]}" == name]
        if not hits:
            raise KeyError(f"{name!r} is not in this idx")
        for i in hits:
            out.append((offsets[i], offsets[i + 1] - 1 if i + 1 < len(lines) else None, name))
    return sorted(out)


def _valid_grib(path):
    try:
        size = os.path.getsize(path)
        with open(path, "rb") as f:
            head = f.read(4)
            f.seek(max(size - 4, 0))
            tail = f.read(4)
        return size > 8 and head == b"GRIB" and tail == b"7777"
    except OSError:
        return False


def fetch_fields(t, wanted, out_dir, fxx=0, _get=None):
    """Download the `wanted` fields of one HRRR file by byte range into one GRIB2 file. Returns its path.

    The file is `out_dir/hrrr_<YYYYMMDDHH>_f<fxx>.grib2`; one already there that is a whole GRIB file is reused when it holds the same fields.
    """
    _get = _get or _http.get
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"hrrr_{t:%Y%m%d%H}_f{fxx:02d}.grib2")
    request_key = _cache.key(fields=sorted(wanted))
    if _valid_grib(path) and _cache.valid(path, request_key):
        return path
    url = grib_url(t, fxx)
    ranges = idx_ranges(_get(url + ".idx").decode(), wanted)
    with open(path + ".part", "wb") as f:
        for start, end, name in ranges:
            rng = f"bytes={start}-{end}" if end is not None else f"bytes={start}-"
            f.write(_get(url, headers={"Range": rng}))
    if not _valid_grib(path + ".part"):
        raise IOError(f"{url}: the joined byte ranges are not a GRIB2 file")
    os.replace(path + ".part", path)
    _cache.stamp(path, request_key)
    print(f"HRRR {t:%Y-%m-%d %H}Z f{fxx:02d}: {len(ranges)} fields, {os.path.getsize(path):,} bytes")
    return path
