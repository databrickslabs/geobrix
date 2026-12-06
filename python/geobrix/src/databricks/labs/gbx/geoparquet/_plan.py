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
from typing import Dict, List, Optional, Sequence, Tuple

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
_ONE_SRID = "Read the files separately; one column takes one SRID"
_BAD_FILE_FIX = "Remove the file, or pass filter_regex to skip it"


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
        k = self.sample_files
        if isinstance(k, bool) or not isinstance(k, int) or not (k == -1 or k >= 1):
            raise GeoParquetError(
                f"sample_files={k!r}. Fix: pass -1 (every footer) or a count of 1 or more"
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
        if self.geometry_cols is not None and not self.geometry_cols:
            raise GeoParquetError(
                "geometry_cols is empty. Fix: omit it, or name a geometry column"
            )
        return self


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


def _source(n, fid, entry, in_geo, facts, names) -> GeoSource:
    geo_state, geo_text = _geo_crs(entry) if in_geo else (None, None)
    common = dict(
        orientation=entry.get("orientation"),
        covering=_covering(entry, names),
        geometry_types=_types_of(facts, n.name, entry),
        geo_crs_state=geo_state,
        geo_crs_text=geo_text,
    )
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


def restored_crs_text(facts: FooterFacts, name: str) -> Optional[str]:
    """The CRS text GeoBrix's writer left in the Spark row metadata for an SRID-0 column (design 5.4), or None."""
    for f in (facts.row_metadata or {}).get("fields") or []:
        if f.get("name") == name:
            t = ((f.get("metadata") or {}).get("geoparquet") or {}).get("crs")
            return t if isinstance(t, str) and t.strip() else None
    return None


# ---- the folder check ----------------------------------------------------------------------------------------------
def _crs_signature(src, kv, caps):
    try:
        c = _crs.decide_crs(
            src.name, src.crs_state, src.crs_text, key_values=kv, caps=caps
        )
    except _crs.CrsError:
        return ("text", src.crs_text)
    return (
        ("srid", c.srid)
        if c.identified and c.srid > 0
        else ("text", c.srid, c.crs_text or src.crs_text)
    )


def _consistency(names, facts, sources, total, caps) -> List[Finding]:
    out = []
    read = len(facts)
    for name in names:
        present = [(s[name], f) for s, f in zip(sources, facts) if name in s]
        if len(present) != read:
            msg = f"column {name}: present in {len(present)} of {read} footers read ({total:,} files)"
            out.append(Finding("error", "consistency", msg, _ONE_SRID))
        groups = (
            ("types", {(s.form, s.logical, s.encoding) for s, _ in present}),
            ("edge kinds", {s.edges for s, _ in present}),
            ("CRSs", {_crs_signature(s, f.kv, caps) for s, f in present}),
        )
        for label, values in groups:
            if len(values) > 1:
                msg = f"column {name}: {len(values)} {label} in {read} of {total:,} footers read"
                out.append(Finding("error", "consistency", msg, _ONE_SRID))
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
            Finding("info", "spec_version", "Parquet GEOMETRY logical type, no geo key")
        ]
    for f in facts:
        if f.geo_error:
            msg = f"{f.path}: the geo key is not JSON ({f.geo_error})"
            out.append(
                Finding(
                    "error",
                    "format",
                    msg,
                    "Repair the file metadata, or pass filter_regex to skip it",
                )
            )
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


def _column_crs(src, first, options, caps) -> Tuple[_crs.ColumnCrs, List[Finding]]:
    n = src.name
    try:
        override = _crs.column_source_crs(options.source_crs, n)
    except _crs.CrsError as e:
        raise GeoParquetError(str(e)) from None
    try:
        if override is not None:
            c = _crs.decide_crs(
                n, _crs.STATE_VALUE, override, key_values=first.kv, caps=caps
            )
            return replace(c, meta_crs=override), list(c.findings)
        c = _crs.decide_crs(
            n, src.crs_state, src.crs_text, key_values=first.kv, caps=caps
        )
        restored = restored_crs_text(first, n)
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
        return c, list(c.findings) + _agreement(src, c, first, caps)
    except _crs.CrsError as e:
        fallback = _crs.ColumnCrs(0, "full", None, src.crs_text, False)
        return fallback, [
            Finding("error", "crs_key", str(e), "Repair the file metadata")
        ]


def _geo_findings(src, crs, caps, non_planar) -> List[Finding]:
    n, out = src.name, []
    if non_planar:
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
    return (None if t.srid == crs.srid else t), []


def plan_column(src, first, options, caps) -> Tuple[PlannedColumn, List[Finding]]:
    found = _encoding_findings(src)
    crs, more = _column_crs(src, first, options, caps)
    found += more
    non_planar = src.logical == "GEOGRAPHY" or src.edges != "planar"
    found += _geo_findings(src, crs, caps, non_planar)
    selected = options.geometry_cols is None or src.name in options.geometry_cols
    out_kind, more = _out_kind(src, crs, options, caps, non_planar and selected)
    found += more
    target, more = _target(src, crs, options, caps, selected, out_kind)
    found += more
    version = first.geo.get("version") if first.geo else None
    col = PlannedColumn(
        src.name, src.form, src.logical, src.encoding, crs, src.edges, src.orientation, src.covering,
        src.geometry_types, version, selected, out_kind, crs.srid, _read_type(src, crs, caps, selected, out_kind),
        target,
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
    if isinstance(options.source_crs, dict):
        unknown = [c for c in options.source_crs if c not in names]
        if unknown:
            raise GeoParquetError(
                f"source_crs names {', '.join(unknown)}, which is no geometry column of {path}. "
                f"Fix: key the dict by geometry column ({', '.join(names)})"
            )


def _read_fields(base, columns, options) -> Tuple[List[Tuple[str, str]], List[Finding]]:
    by_name = {c.name: c for c in columns}
    names = {n for n, _ in base}
    found = []
    for c in columns:
        adds_crs_col = (
            c.selected
            and c.crs.crs_text
            and not options.drop_crs_col
            and c.to_crs is None
        )
        if adds_crs_col and f"{c.name}_srid_proj" in names:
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


def _schema_error(path, e) -> Finding:
    msg, _, fix = str(e).partition(". Fix: ")
    return Finding(
        "error",
        "format",
        f"{path}: {msg}",
        fix or "Rewrite the file, or read it with spark.read.parquet",
    )


def _list_files(path, options) -> Tuple[List[str], List[Finding]]:
    from databricks.labs.gbx.geoparquet._files import list_parquet_files

    try:
        return list_parquet_files(path, options.filter_regex), []
    except FileNotFoundError:
        msg = f"{path}: no file matches filter_regex {options.filter_regex!r}"
        return [], [
            Finding(
                "error", "format", msg, "Check the path, or pass another filter_regex"
            )
        ]
    except ValueError as e:
        # a path scheme GeoBrix cannot list: the message already ends with a Fix
        return [], [_schema_error(path, e)]


def _read_footers(files, options, cap_bytes) -> Tuple[List[FooterFacts], List[Finding]]:
    """The footers of the sampled files; a file that is no Parquet file becomes one named finding."""
    facts, found = [], []
    for p in sample_paths(files, options.sample_files):
        try:
            facts.append(read_facts(p, cap_bytes=cap_bytes))
        except FooterError as e:
            found.append(Finding("error", "format", str(e), _BAD_FILE_FIX))
    return facts, found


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
    found: List[Finding] = []
    if files is None:
        files, found = _list_files(path, options)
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
