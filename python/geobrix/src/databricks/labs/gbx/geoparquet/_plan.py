"""The read plan of a GeoParquet path, shared by gbx_geoparquet_read and gbx_geoparquet_evaluate so both agree.

Steps (design 4.2): list the files; read ``sample_files`` footers (all when the folder has at most that many, else
that many spread evenly, the first and last included); find the geometry columns (a GEOMETRY / GEOGRAPHY logical
type, or a ``geo`` entry); refuse a folder whose sampled footers disagree for a column; decide each column (CRS, edges,
encoding, covering, output type, ``to_crs``); build the read schema as DDL text. A data problem becomes a finding (the
evaluator lists them, the reader raises the first error); a bad argument raises GeoParquetError at once.
"""

import json
import re
from dataclasses import dataclass, replace
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from databricks.labs.gbx.geoparquet import _crs, _schema
from databricks.labs.gbx.geoparquet._findings import Finding
from databricks.labs.gbx.geoparquet._footer import (
    GEO_TYPE,
    LOGICAL_GEOGRAPHY,
    LOGICAL_GEOMETRY,
    FooterError,
)
from databricks.labs.gbx.geoparquet._model import FooterFacts, read_facts
from databricks.labs.gbx.geoparquet.errors import GeoParquetError

GEOARROW_ENCODINGS = (
    "point",
    "linestring",
    "polygon",
    "multipoint",
    "multilinestring",
    "multipolygon",
)
GEOGRAPHY_SRIDS = (4326, 4269, 4267)
# The type of an unselected logical-type column whose CRS Spark refuses (Task 1 of the plan measured it).
UNSELECTED_FALLBACK_TYPE = "BINARY"
_ALG_EDGES = {0: "spherical", 1: "vincenty", 2: "thomas", 3: "andoyer", 4: "karney"}
_DIMS = {0: "", 1: " Z", 2: " M", 3: " ZM"}
_BAD_FILE_FIX = "Remove the file, or pass filter_regex to skip it"
_BAD_GEO_FIX = "Repair the file metadata, or pass filter_regex to skip it"
# the Fix of each folder disagreement: split the folder, or read one part at a time
_SPLIT = "Split the folder so each part has {what}, or pass filter_regex to read {each}"
_DISAGREE_FIX = {
    "types": _SPLIT.format(
        what="one encoding for the column", each="one part at a time"
    ),
    "edge kinds": _SPLIT.format(
        what="one edge kind for the column", each="one part at a time"
    ),
    "CRSs": _SPLIT.format(what="one CRS for the column", each="one CRS at a time")
    + "; source_crs cannot merge them",
}


@dataclass(frozen=True)
class ReadOptions:
    drop_crs_col: bool = False
    to_crs: object = None
    drop_bbox: bool = False
    source_crs: object = None
    as_geography: bool = False
    geometry_cols: Optional[Tuple[str, ...]] = None
    filter_regex: str = ".*"
    sample_files: int = 64
    stream: bool = False
    schema_location: Optional[str] = None

    def validate(self) -> "ReadOptions":
        """The options with every argument checked and ``geometry_cols`` a tuple; raises GeoParquetError."""
        k = self.sample_files
        if isinstance(k, bool) or not isinstance(k, int) or not (k == -1 or k >= 1):
            raise GeoParquetError(
                f"sample_files={k!r}. Fix: pass -1 (every footer) or a count of 1 or more"
            )
        if not isinstance(self.filter_regex, str):
            raise GeoParquetError(
                f"filter_regex={self.filter_regex!r} is no regex. Fix: pass a regex as text"
            )
        try:
            re.compile(self.filter_regex)
        except re.error as e:
            raise GeoParquetError(
                f"filter_regex={self.filter_regex!r} is no regex ({e}). Fix: pass a regex"
            ) from None
        if self.schema_location is not None and not self.stream:
            raise GeoParquetError(
                "schema_location is for stream=True only. Fix: omit it, or pass stream=True"
            )
        cols = geometry_cols_tuple(self.geometry_cols)
        _check_crs_arguments(self)
        return replace(self, geometry_cols=cols)


def geometry_cols_tuple(value) -> Optional[Tuple[str, ...]]:
    """``geometry_cols`` as a tuple of names: one name, or any iterable of names (list, tuple, set); None stays None.
    Raises GeoParquetError for an empty one, a non-iterable and a non-text name."""
    if value is None:
        return None
    try:
        cols = (value,) if isinstance(value, str) else tuple(value)
    except TypeError:
        cols = ()
    if not cols or not all(isinstance(c, str) and c for c in cols):
        raise GeoParquetError(
            f"geometry_cols={value!r} is no list of names. "
            "Fix: omit it, or name the geometry columns as text"
        )
    return cols


class _AnyCaps:
    """Capabilities that accept every SRID: argument forms are checked before any runtime is asked."""

    def geometry_ok(self, srid) -> bool:
        return True


def _check_crs_arguments(options) -> None:
    """Refuse a ``source_crs`` or ``to_crs`` of a form GeoBrix does not take, before any file is read."""
    values = options.source_crs
    try:
        if isinstance(values, Mapping):
            for column, value in values.items():
                if value is None:
                    raise GeoParquetError(
                        f"source_crs[{column!r}] is None. "
                        "Fix: pass a CRS for the column, or leave the column out of the dict"
                    )
                _crs.column_source_crs(values, column)
        else:
            _crs.column_source_crs(values, "")
        if options.to_crs is not None:
            _crs.parse_to_crs(options.to_crs, _AnyCaps())
    except _crs.CrsError as e:
        raise GeoParquetError(str(e)) from None


@dataclass(frozen=True)
class GeoSource:
    name: str
    # "logical" | "wkb" | "geoarrow" | "unknown"
    form: str
    # "GEOMETRY" | "GEOGRAPHY" | None
    logical: Optional[str]
    crs_state: str
    crs_text: Optional[str]
    edges: str
    # "WKB" or the GeoArrow name
    encoding: str
    orientation: Optional[str]
    covering: Optional[str]
    geometry_types: Tuple[str, ...]
    # the geo entry's crs (None: no entry), for the 2.0 agreement check
    geo_crs_state: Optional[str]
    geo_crs_text: Optional[str]
    # the covering's (role, sub-field name) pairs: ("xmin", "minx"), ...; empty when there is no usable covering
    covering_bbox: Tuple[Tuple[str, str], ...] = ()


@dataclass(frozen=True)
class PlannedColumn:
    name: str
    form: str
    source_kind: Optional[str]
    encoding: str
    crs: _crs.ColumnCrs
    edges: str
    orientation: Optional[str]
    covering: Optional[str]
    geometry_types: Tuple[str, ...]
    version: Optional[str]
    selected: bool
    # "GEOMETRY" | "GEOGRAPHY"
    out_kind: str
    out_srid: int
    # the field type in the read DDL; None keeps the footer's own (GeoArrow)
    read_type: Optional[str]
    to_crs: Optional[_crs.TargetCrs]
    covering_bbox: Tuple[Tuple[str, str], ...] = ()

    @property
    def transforms(self) -> bool:
        """True when ``to_crs`` names another SRID than the column has, so the geometry moves. A ``to_crs`` equal to
        the column's own SRID is applied (the type is the CRS, so no ``<g>_srid_proj``) but moves nothing.
        """
        return self.to_crs is not None and self.to_crs.srid != self.crs.srid


@dataclass(frozen=True)
class ReadPlan:
    path: str
    files: Tuple[str, ...]
    facts: Tuple[FooterFacts, ...]
    fields: Tuple[Tuple[str, str], ...]
    schema_source: str
    columns: Tuple[PlannedColumn, ...]
    findings: Tuple[Finding, ...]
    spark_version: str

    @property
    def first(self) -> Optional[FooterFacts]:
        return self.facts[0] if self.facts else None

    @property
    def ddl(self) -> str:
        return _schema.ddl_of(self.fields)

    def errors(self) -> List[Finding]:
        return [f for f in self.findings if f.severity == "error"]


def sample_paths(files: Sequence[str], k: int) -> Tuple[str, ...]:
    """Every file when there are at most ``k`` (or ``k == -1``), else ``k`` spread evenly, first and last included."""
    n = len(files)
    if k == -1 or n <= k:
        return tuple(files)
    if k == 1:
        return (files[0],)
    return tuple(
        files[i] for i in sorted({round(i * (n - 1) / (k - 1)) for i in range(k)})
    )


# ---- geometry sources of one footer --------------------------------------------------------------------------------
def _text(v) -> str:
    return v.decode("utf-8", errors="replace") if isinstance(v, bytes) else str(v)


def _geo_crs(entry) -> Tuple[str, Optional[str]]:
    if "crs" not in entry:
        return _crs.STATE_ABSENT, None
    v = entry["crs"]
    if v is None:
        return _crs.STATE_NULL, None
    return _crs.STATE_VALUE, (
        json.dumps(v, separators=(",", ":")) if isinstance(v, dict) else str(v)
    )


def _type_name(code: int) -> str:
    return GEO_TYPE.get(code % 1000, f"type {code}") + _DIMS.get(code // 1000, "")


def _types_of(facts, name, entry) -> Tuple[str, ...]:
    listed = entry.get("geometry_types")
    if isinstance(listed, list) and listed:
        return tuple(str(t) for t in listed)
    return tuple(
        _type_name(c)
        for c in sorted({c for ch in facts.chunks_of(name) for c in ch.geo_types})
    )


def _covering(entry, names) -> Optional[str]:
    ref = ((entry.get("covering") or {}).get("bbox") or {}).get("xmin")
    return ref[0] if isinstance(ref, list) and ref and ref[0] in names else None


def _covering_bbox(entry, name) -> Tuple[Tuple[str, str], ...]:
    """The (role, sub-field) pairs of a covering whose references all name ``name`` (the covering column): xmin, ymin,
    xmax, ymax, and zmin / zmax when the file has both (GeoParquet 1.1: both or neither).
    """
    bbox = (entry.get("covering") or {}).get("bbox") or {}
    roles = ("xmin", "ymin", "xmax", "ymax")
    if "zmin" in bbox or "zmax" in bbox:
        roles = ("xmin", "ymin", "zmin", "xmax", "ymax", "zmax")
    pairs = []
    for role in roles:
        ref = bbox.get(role)
        if not (
            isinstance(ref, list)
            and len(ref) == 2
            and ref[0] == name
            and isinstance(ref[1], str)
        ):
            return ()
        pairs.append((role, ref[1]))
    return tuple(pairs)


def _source(n, fid, entry, in_geo, facts, names) -> GeoSource:
    geo_state, geo_text = _geo_crs(entry) if in_geo else (None, None)
    common = dict(
        orientation=entry.get("orientation"),
        covering=_covering(entry, names),
        geometry_types=_types_of(facts, n.name, entry),
        geo_crs_state=geo_state,
        geo_crs_text=geo_text,
    )
    cov = common["covering"]
    common["covering_bbox"] = _covering_bbox(entry, cov) if cov else ()
    if fid in (LOGICAL_GEOMETRY, LOGICAL_GEOGRAPHY):
        val = n.logical[1]
        crs = val.get(1)
        state, text = (
            (_crs.STATE_ABSENT, None) if crs is None else (_crs.STATE_VALUE, _text(crs))
        )
        default = (
            _ALG_EDGES.get(val.get(2) or 0, "spherical")
            if fid == LOGICAL_GEOGRAPHY
            else "planar"
        )
        kind = "GEOGRAPHY" if fid == LOGICAL_GEOGRAPHY else "GEOMETRY"
        edges = str(entry.get("edges") or default).lower()
        return GeoSource(n.name, "logical", kind, state, text, edges, "WKB", **common)
    enc = str(entry.get("encoding") or "WKB")
    if enc.upper() == "WKB":
        form, enc = "wkb", "WKB"
    elif enc.lower() in GEOARROW_ENCODINGS:
        form, enc = "geoarrow", enc.lower()
    else:
        form = "unknown"
    edges = str(entry.get("edges") or "planar").lower()
    return GeoSource(n.name, form, None, geo_state, geo_text, edges, enc, **common)


def geo_shape_problem(geo) -> Optional[str]:
    """Why the parsed ``geo`` key cannot be read (a part that is not an object), or None. The reader trusts the shape
    of ``columns``, each entry, ``covering`` and ``covering.bbox`` only after this."""
    columns = geo.get("columns")
    if columns is not None and not isinstance(columns, dict):
        return "columns is not an object"
    for name, entry in (columns or {}).items():
        if not isinstance(entry, dict):
            return f"the entry of column {name} is not an object"
        covering = entry.get("covering")
        if covering is not None and not isinstance(covering, dict):
            return f"covering of column {name} is not an object"
        bbox = (covering or {}).get("bbox")
        if bbox is not None and not isinstance(bbox, dict):
            return f"covering.bbox of column {name} is not an object"
    return None


def geo_sources(facts: FooterFacts) -> Dict[str, GeoSource]:
    """The top-level geometry columns of one footer, in file order."""
    geo_cols = (facts.geo or {}).get("columns") or {}
    names = {n.name for n in facts.top_level}
    out = {}
    for n in facts.top_level:
        fid = n.logical[0] if n.logical else None
        if fid not in (LOGICAL_GEOMETRY, LOGICAL_GEOGRAPHY) and n.name not in geo_cols:
            continue
        entry = geo_cols.get(n.name)
        out[n.name] = _source(
            n,
            fid,
            entry if isinstance(entry, dict) else {},
            n.name in geo_cols,
            facts,
            names,
        )
    return out


def _restored(facts: FooterFacts, name: str) -> Tuple[Optional[str], Optional[str]]:
    """(the CRS text, why the row metadata cannot be read). Spark wrote the key, but a damaged or hand-edited one can
    be any JSON, so each level is checked before it is read."""
    rm = facts.row_metadata
    if rm is None:
        return None, None
    fields = rm.get("fields") if isinstance(rm, dict) else None
    if fields is not None and not (
        isinstance(fields, list) and all(isinstance(f, dict) for f in fields)
    ):
        return None, "its fields are not a list of objects"
    for f in fields or []:
        if f.get("name") != name:
            continue
        meta = f.get("metadata")
        if meta is not None and not isinstance(meta, dict):
            return None, f"the metadata of {name} is not an object"
        gp = (meta or {}).get("geoparquet")
        if gp is not None and not isinstance(gp, dict):
            return None, f"the geoparquet metadata of {name} is not an object"
        t = (gp or {}).get("crs")
        return (t if isinstance(t, str) and t.strip() else None), None
    return None, None


def restored_crs_text(facts: FooterFacts, name: str) -> Optional[str]:
    """The CRS text GeoBrix's writer left in the Spark row metadata for an SRID-0 column (design 5.4), or None (also
    when the row metadata has a shape GeoBrix cannot read: ``_column_crs`` says so)."""
    return _restored(facts, name)[0]


# ---- the folder check ----------------------------------------------------------------------------------------------
def _crs_signature(src, facts, caps):
    """What CRS the column has, for the folder check. An SRID-0 column with no CRS text in the footer takes the text
    GeoBrix's writer left in the Spark row metadata (``_restored``), as the read does, so two files that differ only
    there are two CRSs."""
    try:
        c = _crs.decide_crs(
            src.name, src.crs_state, src.crs_text, key_values=facts.kv, caps=caps
        )
    except _crs.CrsError:
        sig = ("text", 0, src.crs_text)
    else:
        sig = (
            ("srid", c.srid)
            if c.identified and c.srid > 0
            else ("text", c.srid, c.crs_text or src.crs_text)
        )
    if sig[0] == "text" and sig[1] == 0 and not sig[2]:
        restored = restored_crs_text(facts, src.name)
        if restored:
            sig = ("text", 0, restored)
    return sig


def _same_crs(a, b) -> bool:
    """Two CRS signatures name one CRS: the same SRID, or the same unidentified definition (compared by meaning, so a
    PROJJSON with its keys in another order, or the same CRS as WKT, is the same CRS).
    """
    if a == b:
        return True
    if a[0] == "text" and b[0] == "text" and a[1] == b[1]:
        from databricks.labs.gbx.core.crs import crs_equal

        return crs_equal(a[2], b[2])
    return False


def _distinct(items, same) -> list:
    """The first (value, file) of each distinct value in ``items``, by ``same``."""
    out = []
    for value, path in items:
        if not any(same(value, v) for v, _ in out):
            out.append((value, path))
    return out


def _consistency(names, facts, sources, total, caps) -> List[Finding]:
    out = []
    read = len(facts)
    for name in names:
        present = [(s[name], f) for s, f in zip(sources, facts) if name in s]
        if len(present) != read:
            msg = f"column {name}: present in {len(present)} of {read} footers read ({total:,} files)"
            fix = f"Every file needs column {name}: split the folder, or pass filter_regex to read the files that have it"
            out.append(Finding("error", "consistency", msg, fix))
        groups = (
            ("types", lambda s, f: (s.form, s.logical, s.encoding), None),
            ("edge kinds", lambda s, f: s.edges, None),
            ("CRSs", lambda s, f: _crs_signature(s, f, caps), _same_crs),
        )
        for label, key, same in groups:
            seen = _distinct(
                [(key(s, f), f.path) for s, f in present], same or (lambda a, b: a == b)
            )
            if len(seen) > 1:
                msg = (
                    f"column {name}: {len(seen)} {label} in {read} of {total:,} footers read; "
                    f"{seen[0][1]} and {seen[1][1]} differ"
                )
                out.append(Finding("error", "consistency", msg, _DISAGREE_FIX[label]))
    return out


def _file_findings(facts) -> List[Finding]:
    first = facts[0]
    if first.geo:
        out = [
            Finding(
                "info",
                "spec_version",
                f"GeoParquet {first.geo.get('version', '(no version)')}",
            )
        ]
    else:
        out = [
            Finding(
                "info",
                "spec_version",
                "Parquet GEOMETRY / GEOGRAPHY logical types, no geo key",
            )
        ]
    if first.kv.get("stac-geoparquet"):
        out.append(
            Finding(
                "info", "stac", f"stac-geoparquet {first.kv['stac-geoparquet'][:80]}"
            )
        )
    return out


# ---- one column ------------------------------------------------------------------------------------------------------
def _encoding_findings(src) -> List[Finding]:
    n, fix = src.name, "gbx_geoparquet_read converts it to GEOMETRY"
    if src.form == "wkb":
        return [
            Finding(
                "info",
                "encoding",
                f"column {n}: WKB; Databricks reads it as BINARY",
                fix,
            )
        ]
    if src.form == "geoarrow":
        msg = f"column {n}: GeoArrow {src.encoding} encoding; Databricks reads it as a nested column"
        return [Finding("warn", "encoding", msg, fix)]
    if src.form == "logical":
        return [
            Finding(
                "info", "encoding", f"column {n}: Parquet {src.logical} logical type"
            )
        ]
    msg = f"column {n}: encoding {src.encoding!r} is not WKB or a GeoArrow name"
    return [Finding("error", "encoding", msg, "Rewrite the file with WKB geometries")]


def _short(text) -> str:
    t = str(text)
    if t.lstrip().startswith("{"):
        return "PROJJSON"
    if re.match(r"^[A-Za-z][A-Za-z0-9_]*\s*\[", t):
        return "WKT"
    return t if len(t) <= 40 else t[:37] + "..."


def _agree(a, b) -> bool:
    if a.identified and b.identified:
        return a.srid == b.srid
    if a.crs_text and b.crs_text:
        from databricks.labs.gbx.core.crs import crs_equal

        return crs_equal(a.crs_text, b.crs_text)
    # a CRS that is null or empty says nothing, so it agrees with SRID 0: GeoBrix's writer leaves exactly that pair
    # (logical SRID:0, geo crs null) when it has no PROJJSON for the CRS
    if "unknown" in (a.kind, b.kind):
        return a.srid == b.srid == 0
    return (a.srid, a.kind) == (b.srid, b.kind)


def _agreement(src, c, first, caps) -> List[Finding]:
    if src.form != "logical" or src.geo_crs_state is None:
        return []
    try:
        other = _crs.decide_crs(
            src.name,
            src.geo_crs_state,
            src.geo_crs_text,
            key_values=first.kv,
            caps=caps,
        )
    except _crs.CrsError:
        return []
    if _agree(c, other):
        return []
    logical = _short(src.crs_text) if src.crs_text else "CRS absent"
    geo = _short(src.geo_crs_text) if src.geo_crs_text else f"crs {src.geo_crs_state}"
    msg = f"column {src.name}: logical {logical}, geo {geo}"
    return [
        Finding(
            "warn", "crs_agreement", msg, "The logical type wins; check the producer"
        )
    ]


def _override_crs(n, override, first, caps) -> Tuple[_crs.ColumnCrs, List[Finding]]:
    try:
        c = _crs.decide_crs(
            n, _crs.STATE_VALUE, override, key_values=first.kv, caps=caps
        )
    except _crs.CrsError as e:
        # the argument is the cause, not the file metadata
        raise GeoParquetError(
            f"column {n}: source_crs={override!r} names no key of the file. "
            "Fix: name a key the file has, or pass 'EPSG:<n>' or the CRS text"
        ) from e
    return replace(c, meta_crs=override), list(c.findings)


def _column_crs(src, first, options, caps) -> Tuple[_crs.ColumnCrs, List[Finding]]:
    n = src.name
    try:
        override = _crs.column_source_crs(options.source_crs, n)
    except _crs.CrsError as e:
        raise GeoParquetError(str(e)) from None
    if override is not None:
        return _override_crs(n, override, first, caps)
    try:
        c = _crs.decide_crs(
            n, src.crs_state, src.crs_text, key_values=first.kv, caps=caps
        )
        restored, problem = _restored(first, n)
        unread = []
        if c.srid == 0 and c.crs_text is None and problem:
            unread.append(
                Finding(
                    "warn",
                    "crs",
                    f"column {n}: the Spark row metadata of {first.path} cannot be read ({problem}); "
                    "no CRS text is restored from it",
                    "Pass source_crs, or rewrite the file",
                )
            )
        if c.srid == 0 and c.crs_text is None and restored:
            d = _crs.decide_crs(
                n, _crs.STATE_VALUE, restored, key_values=first.kv, caps=caps
            )
            note = Finding(
                "info",
                "crs",
                f"column {n}: SRID 0; the CRS text comes from GeoBrix field metadata",
            )
            c = replace(
                d,
                meta_crs=restored,
                findings=(note,) + tuple(f for f in d.findings if f.check != "crs"),
            )
        return c, list(c.findings) + unread + _agreement(src, c, first, caps)
    except _crs.CrsError as e:
        fallback = _crs.ColumnCrs(0, "full", None, src.crs_text, False)
        return fallback, [
            Finding("error", "crs_key", str(e), "Repair the file metadata")
        ]


def _geo_findings(src, crs, caps, non_planar, out_kind) -> List[Finding]:
    n, out = src.name, []
    # said only when the column loads as GEOMETRY: with as_geography it loads as GEOGRAPHY
    if non_planar and out_kind == "GEOMETRY":
        msg = f"column {n}: {src.edges.upper()} edges; loads as GEOMETRY({crs.srid})"
        out.append(
            Finding(
                "info",
                "geography",
                msg,
                "Pass as_geography=true for GEOGRAPHY (spherical only)",
            )
        )
        if crs.srid in (4269, 4267) and not caps.geography_ok(crs.srid):
            msg = f"column {n}: GEOGRAPHY({crs.srid}) needs DBR 19 or Serverless environment 6"
            out.append(Finding("info", "geography", msg))
    if src.covering:
        msg = f"column {n}: bbox covering in column {src.covering}"
        out.append(Finding("info", "bbox", msg, "drop_bbox=true removes it"))
    if src.geometry_types:
        out.append(
            Finding(
                "info", "geometry_types", f"column {n}: {', '.join(src.geometry_types)}"
            )
        )
    return out


def _out_kind(src, crs, options, caps, applies) -> Tuple[str, List[Finding]]:
    if not (options.as_geography and applies):
        return "GEOMETRY", []
    n = src.name
    if crs.srid not in GEOGRAPHY_SRIDS:
        msg = f"column {n}: GEOGRAPHY takes 4326, 4269 or 4267; the column has SRID {crs.srid}"
        return "GEOMETRY", [Finding("error", "options", msg, "Omit as_geography")]
    if not caps.geography_ok(crs.srid):
        msg = f"column {n}: this runtime refuses GEOGRAPHY({crs.srid})"
        fix = "Run on DBR 19 or Serverless environment 6, or omit as_geography"
        return "GEOMETRY", [Finding("error", "options", msg, fix)]
    if src.edges != "spherical":
        msg = f"column {n}: {src.edges.upper()} edges loaded as spherical"
        fix = "Omit as_geography to keep GEOMETRY and the edges in the field metadata"
        return "GEOGRAPHY", [Finding("warn", "geography", msg, fix)]
    return "GEOGRAPHY", []


def _read_type(src, crs, caps, selected, out_kind) -> Optional[str]:
    if src.form == "logical":
        if selected:
            return f"{out_kind}({crs.srid})"
        spark_takes = src.logical == "GEOMETRY" or caps.geography_ok(crs.srid)
        return (
            f"{src.logical}({crs.srid})"
            if crs.identified and spark_takes
            else UNSELECTED_FALLBACK_TYPE
        )
    if src.form == "wkb":
        return "BINARY"
    return None


def _target(
    src, crs, options, caps, selected, out_kind
) -> Tuple[Optional[_crs.TargetCrs], List[Finding]]:
    if not selected or options.to_crs is None:
        return None, []
    try:
        t = _crs.parse_to_crs(options.to_crs, caps)
    except _crs.CrsError as e:
        raise GeoParquetError(str(e)) from None
    n = src.name
    if out_kind == "GEOGRAPHY":
        return None, [
            Finding(
                "error",
                "options",
                f"column {n}: to_crs does not transform GEOGRAPHY",
                "Omit as_geography",
            )
        ]
    if crs.srid == 0 and not crs.crs_text:
        msg = f"column {n}: the CRS is unknown, so to_crs has nothing to transform from"
        return None, [Finding("error", "options", msg, "Pass source_crs")]
    return t, []


def plan_column(src, first, options, caps) -> Tuple[PlannedColumn, List[Finding]]:
    found = _encoding_findings(src)
    crs, more = _column_crs(src, first, options, caps)
    found += more
    non_planar = src.logical == "GEOGRAPHY" or src.edges != "planar"
    selected = options.geometry_cols is None or src.name in options.geometry_cols
    out_kind, more = _out_kind(src, crs, options, caps, non_planar and selected)
    found += more
    found += _geo_findings(src, crs, caps, non_planar, out_kind)
    target, more = _target(src, crs, options, caps, selected, out_kind)
    found += more
    version = first.geo.get("version") if first.geo else None
    col = PlannedColumn(
        src.name, src.form, src.logical, src.encoding, crs, src.edges, src.orientation, src.covering,
        src.geometry_types, version, selected, out_kind, crs.srid, _read_type(src, crs, caps, selected, out_kind),
        target, src.covering_bbox,
    )  # fmt: skip
    return col, found


# ---- the plan --------------------------------------------------------------------------------------------------------
def _check_arguments(options, names, path) -> None:
    unknown = [c for c in (options.geometry_cols or ()) if c not in names]
    if unknown:
        raise GeoParquetError(
            f"geometry_cols names {', '.join(unknown)}, which is no geometry column of {path}; the geometry columns "
            f"are {', '.join(names)}. Fix: pass names from that list"
        )
    if isinstance(options.source_crs, Mapping):
        unknown = [c for c in options.source_crs if c not in names]
        if unknown:
            raise GeoParquetError(
                f"source_crs names {', '.join(unknown)}, which is no geometry column of {path}. "
                f"Fix: key the dict by geometry column ({', '.join(names)})"
            )


def adds_srid_proj(col, options) -> bool:
    """True when the reader adds ``<g>_srid_proj`` after ``col``: a selected column with a CRS text, no ``to_crs``
    (the output CRS is then the code in the type), and no ``drop_crs_col``."""
    return bool(
        col.selected
        and col.crs.crs_text
        and not options.drop_crs_col
        and col.to_crs is None
    )


def _read_fields(base, columns, options) -> Tuple[List[Tuple[str, str]], List[Finding]]:
    by_name = {c.name: c for c in columns}
    names = {n for n, _ in base}
    found = []
    for c in columns:
        if adds_srid_proj(c, options) and f"{c.name}_srid_proj" in names:
            msg = f"column {c.name}_srid_proj is already in the file, and the reader would add it"
            found.append(
                Finding(
                    "error",
                    "options",
                    msg,
                    "Pass drop_crs_col=true, or rename that column",
                )
            )
    fields = [
        (n, by_name[n].read_type if n in by_name and by_name[n].read_type else t)
        for n, t in base
    ]
    return fields, found


def _split_fix(path, e, default_fix, check="format") -> Finding:
    """An error finding from the message of ``e``: the message names ``path`` once, and its own Fix (capitalised) is
    kept; ``default_fix`` is the Fix when the message has none."""
    msg, _, fix = str(e).partition(". Fix: ")
    if not msg.startswith(path):
        msg = f"{path}: {msg}"
    return Finding(
        "error", check, msg, (fix[:1].upper() + fix[1:]) if fix else default_fix
    )


def _schema_error(path, e) -> Finding:
    return _split_fix(path, e, "Rewrite the file, or read it with spark.read.parquet")


def _io_errors() -> tuple:
    """The errors of reading a path: the OS's, and pyarrow's (a cloud store that refuses access)."""
    try:
        from pyarrow.lib import ArrowException
    except ImportError:
        return (OSError,)
    return (OSError, ArrowException)


def _list_files(path, options) -> Tuple[List[str], List[Finding]]:
    from databricks.labs.gbx.geoparquet._files import list_parquet_files

    try:
        return list_parquet_files(path, options.filter_regex), []
    except FileNotFoundError:
        msg = f"{path}: no file matches filter_regex {options.filter_regex!r}"
        fix = "Check the path, or pass another filter_regex"
        return [], [Finding("error", "format", msg, fix)]
    except ValueError as e:
        # a path scheme GeoBrix cannot list: the message ends with a Fix of its own
        return [], [_split_fix(path, e, "Use a Volume path (/Volumes/...)")]
    except _io_errors() as e:
        msg = f"{path}: cannot list the path ({type(e).__name__}: {e})"
        return [], [Finding("error", "format", msg, "Check access to the path")]


def _read_footers(files, options, cap_bytes) -> Tuple[List[FooterFacts], List[Finding]]:
    """The footers of the sampled files. A file that is no Parquet file, cannot be read, or has a ``geo`` key that
    cannot be read becomes one finding naming it, and the plan goes on with the other files.
    """
    facts, found = [], []
    for p in sample_paths(files, options.sample_files):
        try:
            one = read_facts(p, cap_bytes=cap_bytes)
        except FooterError as e:
            found.append(_split_fix(p, e, _BAD_FILE_FIX))
            continue
        except _io_errors() as e:
            msg = f"{p}: cannot read the file ({type(e).__name__}: {e})"
            found.append(
                Finding(
                    "error",
                    "format",
                    msg,
                    "Check access to the file, or pass filter_regex to skip it",
                )
            )
            continue
        problem = one.geo_error or _geo_problem(one)
        if problem:
            found.append(Finding("error", "format", problem, _BAD_GEO_FIX))
        else:
            facts.append(one)
    return facts, found


def _geo_problem(one) -> Optional[str]:
    why = geo_shape_problem(one.geo) if one.geo else None
    return (
        f"{one.path}: the geo key has a shape GeoBrix cannot read ({why})"
        if why
        else None
    )


def _spark_opens(sources) -> bool:
    """False when a logical-type column carries a full CRS definition: Spark refuses such a file at schema inference
    (``ST_INVALID_CRS_VALUE``), so asking it would cost one failed job before the footer map runs.
    """
    return not any(
        s.form == "logical"
        and s.crs_text is not None
        and _short(s.crs_text) in ("PROJJSON", "WKT")
        for s in sources.values()
    )


_NO_GEO_TYPES_FIX = (
    "Use Databricks Runtime 18 or later, or Serverless environment 5 or later"
)


def build_plan(spark, path, options, *, caps, cap_bytes, files=None) -> ReadPlan:
    """The plan of ``path`` (see the module note). ``spark=None`` skips Spark's own inference (tests)."""
    # arguments first: a bad one fails at once, whatever the files hold
    options = options.validate()
    found: List[Finding] = []
    if files is None:
        files, found = _list_files(path, options)
    elif not files:
        found.append(
            Finding(
                "error", "format", f"{path}: no files to read", "Pass at least one file"
            )
        )
    files = tuple(files)
    facts, more = _read_footers(files, options, cap_bytes)
    found += more
    plan = ReadPlan(path, files, tuple(facts), (), "none", (), (), caps.spark_version)
    if not facts:
        return replace(plan, findings=tuple(found))
    sources = [geo_sources(f) for f in facts]
    names = list(dict.fromkeys(n for s in sources for n in s))
    if not names:
        msg = f"{facts[0].path}: no geometry column"
        found.append(
            Finding(
                "error", "spec_version", msg, "Pass a file that has a geometry column"
            )
        )
        return replace(plan, findings=tuple(found))
    found += _file_findings(facts)
    # a runtime with no GEOMETRY type refuses every SRID, so ask this before any per-SRID decision
    if not caps.geo_types_ok():
        found.append(
            Finding(
                "error",
                "runtime",
                "this runtime has no GEOMETRY type",
                _NO_GEO_TYPES_FIX,
            )
        )
        return replace(plan, findings=tuple(found))
    _check_arguments(options, names, path)
    found += _consistency(names, facts, sources, len(files), caps)
    columns = []
    for name in names:
        col, more = plan_column(
            next(s[name] for s in sources if name in s), facts[0], options, caps
        )
        columns.append(col)
        found += more
    try:
        base, source = _schema.base_fields(
            facts[0], spark if _spark_opens(sources[0]) else None
        )
    except _schema.SchemaMapError as e:
        found.append(_schema_error(facts[0].path, e))
        return replace(plan, columns=tuple(columns), findings=tuple(found))
    fields, more = _read_fields(base, columns, options)
    found += more
    return replace(
        plan,
        fields=tuple(fields),
        schema_source=source,
        columns=tuple(columns),
        findings=tuple(found),
    )
