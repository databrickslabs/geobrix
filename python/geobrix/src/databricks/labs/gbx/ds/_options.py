"""Reader option parsing that needs no GDAL, rasterio or pyproj: the helpers ``netcdf_gbx``, ``raster_gbx`` and
``zarr_gbx`` share. ``zarr_gbx`` parses its options in each read task, a fresh Python process on Serverless, so the
helpers live where importing them imports nothing else (``ds.netcdf`` imports rasterio through ``core.crs``).
"""

from __future__ import annotations

import warnings
from typing import Dict, List


def _option(options: "object", name: str, default: str = "") -> str:
    """Option ``name`` of a reader, whatever the case of the key.

    Spark hands a Python reader its options case-insensitively: ``dict(options)`` of
    them has lowercase keys (``dimindex``), while the option names here are camel case
    (``dimIndex``). A plain dict (a test, a direct call) keeps the case it was given.
    """
    want = name.lower()
    for key, value in dict(options).items():
        if str(key).lower() == want:
            return value
    return default


def _parse_dim_index(raw: str) -> Dict[str, int]:
    """Parse the ``dimIndex`` option string (e.g. ``"time=2,level=1"``) into a
    mapping of dim name → integer index.

    Emits a ``UserWarning`` for duplicate dim names (last value wins).

    Raises:
        ValueError: if any entry is malformed or the index is not a valid integer.
    """
    result: Dict[str, int] = {}
    seen: set = set()
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if "=" not in part:
            raise ValueError(
                f"netcdf_gbx: dimIndex entry {part!r} is invalid; expected 'dim=index'."
            )
        k, _, v = part.partition("=")
        k, v = k.strip(), v.strip()
        try:
            idx = int(v)
        except ValueError:
            raise ValueError(
                f"netcdf_gbx: dimIndex dim {k!r}: {v!r} is not a valid integer index."
            )
        if k in seen:
            warnings.warn(
                f"netcdf_gbx: dimIndex has duplicate dim {k!r}; "
                f"using the last value ({idx}).",
                UserWarning,
                stacklevel=2,
            )
        seen.add(k)
        result[k] = idx
    return result


def _parse_fanout(raw: str) -> List[str]:
    """Parse the ``fanout`` option string (e.g. ``"time,level"``) into a list of
    dim names.
    """
    return [s.strip() for s in raw.split(",") if s.strip()]


def _as_tile_size(val):
    """Parse a tileSize option ("w,h" or bare "n" -> (n,n)) to (w,h) or None."""
    if val is None or val == "":
        return None
    if isinstance(val, (tuple, list)) and len(val) == 2:
        w, h = int(val[0]), int(val[1])
    else:
        parts = [p for p in str(val).split(",") if p.strip() != ""]
        if len(parts) == 1:
            w = h = int(parts[0])
        elif len(parts) == 2:
            w, h = int(parts[0]), int(parts[1])
        else:
            raise ValueError(
                f"raster_gbx: 'tileSize' must be 'w,h' or a single int; got {val!r}"
            )
    if w <= 0 or h <= 0:
        raise ValueError(f"raster_gbx: 'tileSize' must be positive; got {val!r}")
    return (w, h)
