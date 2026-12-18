"""What GeoBrix knows of ArcGIS's Parquet limits (design 5.6; Esri ParquetLayer sample and API reference), for the
``profile='arcgis'`` writer and the ``target='arcgis'`` evaluator. A light compatibility mode: iterate on feedback.

- Codecs: GZIP, Snappy or none (no zstd). CRS: WGS84 (4326) or Web Mercator (3857).
- One geometry type per layer, counted by Esri class (Polygon and MultiPolygon are one polygon layer).
- No DATE and no nested (struct, array, map) column, so no covering column either.

Rust assessment (standing guidance): NO CANDIDATE. This module reads footers only (the evaluator) and names SQL
(the writer, through ``_write``); Python touches no row.
"""

from typing import Dict, List

from databricks.labs.gbx.geoparquet._findings import Finding
from databricks.labs.gbx.geoparquet._plan import _types_of

ARCGIS_SRIDS = (4326, 3857)
ARCGIS_COMPRESSIONS = ("snappy", "gzip", "none")
ARCGIS_CODECS = ("SNAPPY", "GZIP", "UNCOMPRESSED")
ESRI_CLASS = {
    "Point": "point",
    "MultiPoint": "multipoint",
    "LineString": "polyline",
    "MultiLineString": "polyline",
    "Polygon": "polygon",
    "MultiPolygon": "polygon",
    "GeometryCollection": "geometry collection",
}
FIX = "Write with gbx_geoparquet_write(..., profile='arcgis')"
# The writer refuses these four, so its Fix names what to change first.
_AFTER = f", then {FIX[0].lower()}{FIX[1:]}"
_TYPES_FIX = "Filter to one geometry type per folder" + _AFTER
_DATE_FIX = "Cast the column to TIMESTAMP" + _AFTER
_NESTED_FIX = "Flatten or drop the column" + _AFTER
_COVERING_FIX = (
    FIX.replace("Write with", "Rewrite with")
    + "; the profile writes no covering column"
)
_COLUMNS_FIX = "Keep one geometry column" + _AFTER
# Parquet: LogicalType union field 6 and ConvertedType 6 are both DATE.
_DATE = 6


def esri_class(type_name: str) -> str:
    """The Esri geometry class of a GeoParquet geometry type name (``Polygon Z`` -> ``polygon``)."""
    return ESRI_CLASS.get(type_name.split(" ")[0], type_name)


def _is_date(node) -> bool:
    return (
        node.logical is not None and node.logical[0] == _DATE
    ) or node.converted == _DATE


def _geo_findings(plan) -> List[Finding]:
    without = sum(1 for f in plan.facts if not f.geo)
    if not without:
        return []
    msg = (
        "arcgis: the files have no geo key"
        if without == len(plan.facts)
        else f"arcgis: {without} of {len(plan.facts)} sampled files have no geo key"
    )
    return [Finding("warn", "arcgis_geo", msg, FIX)]


def _codec_findings(plan) -> List[Finding]:
    codecs = sorted(
        {c.codec for f in plan.facts for c in f.chunks} - set(ARCGIS_CODECS)
    )
    if not codecs:
        return []
    return [
        Finding(
            "warn",
            "arcgis_codec",
            f"arcgis: column chunks use {', '.join(codecs)}",
            FIX,
        )
    ]


def _declared_types(plan, name: str) -> List[str]:
    """The geometry types of column ``name`` over every sampled footer (the plan keeps the first footer's only)."""
    types: List[str] = []
    for facts in plan.facts:
        entry = ((facts.geo or {}).get("columns") or {}).get(name)
        types += _types_of(facts, name, entry if isinstance(entry, dict) else {})
    return types


def _geometry_findings(plan) -> List[Finding]:
    out: List[Finding] = []
    if len(plan.columns) > 1:
        msg = f"arcgis: {len(plan.columns)} geometry columns; an ArcGIS layer has one"
        out.append(Finding("warn", "arcgis_columns", msg, _COLUMNS_FIX))
    for c in plan.columns:
        if c.crs.srid not in ARCGIS_SRIDS:
            msg = f"arcgis: column {c.name} has SRID {c.crs.srid}; ArcGIS takes 4326 or 3857"
            out.append(Finding("warn", "arcgis_crs", msg, FIX))
        classes = sorted({esri_class(t) for t in _declared_types(plan, c.name)})
        if len(classes) > 1:
            msg = f"arcgis: column {c.name} has {len(classes)} geometry types ({', '.join(classes)})"
            out.append(Finding("warn", "arcgis_types", msg, _TYPES_FIX))
    return out


def _attribute_findings(plan) -> List[Finding]:
    """DATE and nested columns of every sampled footer, once per column. A covering struct is a nested column."""
    geometry = {c.name for c in plan.columns}
    coverings = {c.covering for c in plan.columns if c.covering}
    found: Dict[str, Finding] = {}
    for facts in plan.facts:
        for n in facts.top_level:
            if n.name in geometry or n.name in found:
                continue
            if n.is_group or n.repetition == 2:
                fix = _COVERING_FIX if n.name in coverings else _NESTED_FIX
                found[n.name] = Finding(
                    "warn", "arcgis_columns", f"arcgis: column {n.name} is nested", fix
                )
            elif _is_date(n):
                found[n.name] = Finding(
                    "warn",
                    "arcgis_columns",
                    f"arcgis: column {n.name} is a DATE",
                    _DATE_FIX,
                )
    return list(found.values())


def arcgis_findings(plan) -> List[Finding]:
    """The ``target='arcgis'`` findings of a read plan, each a warn: what ArcGIS would not read as the files are."""
    if not plan.facts:
        return []
    return (
        _codec_findings(plan)
        + _geo_findings(plan)
        + _geometry_findings(plan)
        + _attribute_findings(plan)
    )
