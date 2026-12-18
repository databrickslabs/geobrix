"""The footer patch of a GeoParquet write, run in one Spark task per part file.

Spark writes the Parquet logical types, the crs strings and the geospatial statistics itself, but no ``geo`` key
(design probe A). The patch adds the ``geo`` key (GeoParquet 2.0: "MUST include a geo key") and, for a GEOGRAPHY
column with non-spherical edges, the edge algorithm. It first checks that Spark wrote the crs GeoBrix expects. The
new file is the old body, byte for byte, plus a new footer: data pages are never read or rewritten.
"""

import json
import os
import shutil
import struct
from dataclasses import asdict, dataclass
from typing import Dict, List, Optional, Tuple

from databricks.labs.gbx.geoparquet import _footer as F
from databricks.labs.gbx.geoparquet._model import facts_from_fmd

VERSION_20 = "2.0.0"
VERSION_11 = "1.1.0"
ALGORITHMS = {"spherical": 0, "vincenty": 1, "thomas": 2, "andoyer": 3, "karney": 4}
_DIMS = {0: "", 1: " Z", 2: " M", 3: " ZM"}
# The statistics of a covering sub-field: a DOUBLE holds 8 bytes, a FLOAT 4 (both widen exactly to a double).
_STAT_FORMAT = {8: "<d", 4: "<f"}


class PatchError(ValueError):
    """A part file Spark wrote that does not match the write plan."""


@dataclass(frozen=True)
class WriteColumn:
    name: str
    kind: (
        str  # how Spark wrote it: "GEOMETRY" / "GEOGRAPHY" (2.0) or "BINARY" (1.1 WKB)
    )
    srid: int
    logical_crs: Optional[str] = None  # the logical crs Spark must have written (2.0)
    logical_crs_set: Optional[str] = (
        None  # a logical crs to write instead (Settled decision 1); None keeps Spark's
    )
    geo_crs: Optional[dict] = None  # the geo crs (PROJJSON); None writes null
    edges: str = "planar"
    algorithm: Optional[int] = (
        None  # the GEOGRAPHY algorithm to set; None leaves Spark's (SPHERICAL)
    )
    orientation: Optional[str] = None
    covering: Optional[str] = None
    geometry_types: Optional[Tuple[str, ...]] = (
        None  # 1.1: from the driver's aggregate; None: the statistics
    )


@dataclass(frozen=True)
class PatchSpec:
    version: str
    columns: Tuple[WriteColumn, ...]
    cap_bytes: int

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    @staticmethod
    def from_json(text: str) -> "PatchSpec":
        d = json.loads(text)
        cols = []
        for c in d["columns"]:
            types = c.get("geometry_types")
            cols.append(
                WriteColumn(
                    **{**c, "geometry_types": None if types is None else tuple(types)}
                )
            )
        return PatchSpec(d["version"], tuple(cols), int(d["cap_bytes"]))


def geometry_type_name(code: int) -> str:
    """A Parquet / ISO geometry type code (``1003``) as a GeoParquet ``geometry_types`` name (``Polygon Z``)."""
    return F.GEO_TYPE.get(code % 1000, f"Unknown{code}") + _DIMS.get(code // 1000, "")


def _numbers(raw) -> List[float]:
    """The values of covering statistics: 8-byte (DOUBLE) and 4-byte (FLOAT) little-endian numbers."""
    return [
        struct.unpack(_STAT_FORMAT[len(b)], b)[0]
        for b in raw
        if b is not None and len(b) in _STAT_FORMAT
    ]


def _covering_bbox(facts, cov) -> Optional[List[float]]:
    if cov is None:
        return None
    out = []
    for k, pick in (("xmin", min), ("ymin", min), ("xmax", max), ("ymax", max)):
        chunks = facts.chunks_of(cov, k)
        nums = _numbers(
            [ch.stats_min if pick is min else ch.stats_max for ch in chunks]
        )
        if not nums:
            return None
        out.append(pick(nums))
    return out


def _stats(facts, col) -> Tuple[List[str], Optional[List[float]]]:
    if col.geometry_types is not None:  # 1.1: BINARY has no geospatial statistics
        return list(col.geometry_types), _covering_bbox(facts, col.covering)
    chunks = facts.chunks_of(col.name)
    codes = sorted({c for ch in chunks for c in ch.geo_types})
    boxes = [ch.geo_bbox for ch in chunks if ch.geo_bbox is not None]
    if not boxes:
        return [geometry_type_name(c) for c in codes], None
    bbox = [
        min(b[0] for b in boxes),
        min(b[1] for b in boxes),
        max(b[2] for b in boxes),
        max(b[3] for b in boxes),
    ]
    return [geometry_type_name(c) for c in codes], bbox


def build_geo(spec: PatchSpec, facts) -> dict:
    """The ``geo`` key of one part file (design 5.3); ``bbox`` and ``geometry_types`` are that file's own."""
    columns: Dict[str, dict] = {}
    for c in spec.columns:
        types, bbox = _stats(facts, c)
        entry = {"encoding": "WKB", "geometry_types": types, "crs": c.geo_crs}
        if c.edges != "planar":
            entry["edges"] = c.edges
        if c.orientation:
            entry["orientation"] = c.orientation
        if bbox is not None:
            entry["bbox"] = bbox
        if c.covering:
            entry["covering"] = {
                "bbox": {k: [c.covering, k] for k in ("xmin", "ymin", "xmax", "ymax")}
            }
        columns[c.name] = entry
    return {
        "version": spec.version,
        "primary_column": spec.columns[0].name,
        "columns": columns,
    }


def check_written(facts, spec: PatchSpec) -> None:
    top = {n.name: n for n in facts.top_level}
    for c in spec.columns:
        n = top.get(c.name)
        if n is None:
            raise PatchError(
                f"{facts.path}: column {c.name} is missing from the file Spark wrote"
            )
        if c.kind == "BINARY":
            if n.physical != 6 or n.logical is not None:
                raise PatchError(
                    f"{facts.path}: column {c.name}: Spark did not write BINARY WKB"
                )
            continue
        want = F.LOGICAL_GEOMETRY if c.kind == "GEOMETRY" else F.LOGICAL_GEOGRAPHY
        if n.logical is None or n.logical[0] != want:
            raise PatchError(
                f"{facts.path}: column {c.name}: Spark did not write a {c.kind} logical type"
            )
        raw = n.logical[1].get(1)
        got = None if raw is None else raw.decode("utf-8", errors="replace")
        if got != c.logical_crs and not (got is None and c.logical_crs == "OGC:CRS84"):
            raise PatchError(
                f"{facts.path}: column {c.name}: Spark wrote crs {got!r}, not {c.logical_crs!r}"
            )


def patch_footer(fmd, spec: PatchSpec, facts):
    check_written(facts, spec)
    F.set_key_value(
        fmd, "geo", json.dumps(build_geo(spec, facts), separators=(",", ":"))
    )
    for c in spec.columns:
        if c.logical_crs_set is not None:
            alg = c.algorithm if c.kind == "GEOGRAPHY" else None
            F.set_geo_logical(fmd, c.name, c.kind.lower(), c.logical_crs_set, alg)
        elif c.kind == "GEOGRAPHY" and c.algorithm:
            F.set_geography_algorithm(fmd, c.name, c.algorithm)
    return fmd


def remove_quietly(path: str) -> None:
    """Remove ``path``; a file that is gone or cannot be removed is no error (cleanup only)."""
    try:
        os.remove(path)
    except OSError:
        pass


def _copy_verified(src: str, dst: str) -> int:
    """``shutil.copyfile`` ``src`` to ``dst`` and check the copy's size against the source; a short copy (a FUSE write
    can return without landing every byte) is copied once more, then removed and refused. Returns the size.
    """
    from databricks.labs.gbx.core._retry import _retry_transient

    want = os.path.getsize(src)
    got = -1
    for _ in range(2):
        _retry_transient(lambda: shutil.copyfile(src, dst), path=dst)
        got = os.path.getsize(dst) if os.path.exists(dst) else -1
        if got == want:
            return got
    remove_quietly(dst)
    raise PatchError(
        f"{dst}: the copy has {max(got, 0)} bytes, the patched file has {want}. Fix: run the write again; "
        "if it repeats, check the free space of the Volume"
    )


def patch_file(src: str, dst: str, spec: PatchSpec) -> Dict[str, int]:
    """Copy ``src`` to local temp (sequential), patch its footer in place, copy it to ``dst`` (sequential). Both
    copies are size-checked; ``bytes`` is the size of ``dst``.

    DEVIATION (uc-volumes rule "prefer shutil.copy from a temp file"): the copy is ``shutil.copyfile``. ``shutil.copy``
    would also copy permission bits, and a Volume FUSE mount can refuse that chmod after the bytes landed.
    """
    from databricks.labs.gbx.geoparquet._files import read_footer_from
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_file

    tmp = new_local_temp_file(suffix=".parquet", prefix="gbx_gpq_")
    try:
        _copy_verified(src, tmp)
        size = os.path.getsize(tmp)
        with open(tmp, "r+b") as fh:
            footer = read_footer_from(fh, size, spec.cap_bytes, src)
            fmd = F.decode_footer(footer, src)
            facts = facts_from_fmd(src, fmd)
            new = F.encode_footer(patch_footer(fmd, spec, facts))
            fh.seek(size - 8 - len(footer))
            fh.write(new + struct.pack("<I", len(new)) + F.MAGIC)
            fh.truncate()
        written = _copy_verified(tmp, dst)
        return {
            "name": os.path.basename(dst),
            "bytes": written,
            "rows": int(facts.num_rows),
        }
    finally:
        remove_quietly(tmp)
