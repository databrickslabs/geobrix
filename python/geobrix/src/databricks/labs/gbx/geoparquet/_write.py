"""gbx_geoparquet_write: write a table or DataFrame as GeoParquet part files (design section 5).

Flow: resolve the input (a table name or Delta path, with time travel, or a DataFrame); refuse what no Parquet file
holds (``GEOMETRY(ANY)``, an untagged ``bbox`` column) before any write; run one aggregate for what the plan needs
(the SRID of a WKB frame, a CRS-text column, the geometry types of a 1.1 file); prepare the columns (edge casts, the
covering struct, the field metadata last); let Spark write the part files to ``<dest>/.gbx_scratch/<uuid>``; patch each
footer in its own task (``_patch.py``) and copy it to ``<dest>``; publish, then remove the scratch folder. The output
holds part files only (no ``_SUCCESS``).

Every geometry function the plan calls is a product ``st_*`` function (``_sql``), which exists on every measured
runtime, so the plan registers no UDF (``WritePlan.needs`` is empty) except one case: ``profile="arcgis"`` on a column
of SRID 0 with a CRS text, which the transform UDF of the reader takes to 4326.
"""

import json
import logging
import os
import re
import shutil
from dataclasses import dataclass, replace
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from databricks.labs.gbx.geoparquet import _sql, _udfs
from databricks.labs.gbx.geoparquet._arcgis import (
    ARCGIS_COMPRESSIONS,
    ARCGIS_SRIDS,
    esri_class,
)
from databricks.labs.gbx.geoparquet._patch import (
    ALGORITHMS,
    VERSION_11,
    VERSION_20,
    PatchSpec,
    WriteColumn,
    geometry_type_name,
    remove_quietly,
)
from databricks.labs.gbx.geoparquet._schema import (
    SchemaMapError,
    parse_spark_geo_type,
    quote,
)
from databricks.labs.gbx.geoparquet.errors import GeoParquetError

_LOG = logging.getLogger("databricks.labs.gbx.geoparquet")
VERSIONS = {"2.0": VERSION_20, "1.1": VERSION_11}
COMPRESSIONS = ("snappy", "zstd", "gzip", "none")
MODES = ("errorifexists", "overwrite")
PROFILES = (None, "arcgis")
BBOX_TYPES = ("double", "float")
_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.\-]*:")
_GEOGRAPHY_SRIDS = (4326, 4269, 4267)
_BBOX_ROLES = ("xmin", "ymin", "xmax", "ymax")


@dataclass(frozen=True)
class FieldInfo:
    name: str
    type_text: str  # Spark's simpleString: "geometry(4326)", "binary", "struct<...>"
    metadata: dict
    nested: bool = False
    is_date: bool = False


def fields_of(schema) -> List[FieldInfo]:
    from pyspark.sql.types import ArrayType, DateType, MapType, StructType

    return [
        FieldInfo(f.name, f.dataType.simpleString(), dict(f.metadata or {}),
                  isinstance(f.dataType, (ArrayType, MapType, StructType)), isinstance(f.dataType, DateType))
        for f in schema.fields
    ]  # fmt: skip


@dataclass(frozen=True)
class WriteOptions:
    version: Optional[str] = None
    profile: Optional[str] = None
    mode: str = "errorifexists"
    bbox: bool = True
    compression: str = "snappy"
    geometry_cols: Optional[Tuple[str, ...]] = None
    crs_cols: Optional[Mapping[str, str]] = None
    sort_col: Optional[str] = None
    max_records_per_file: Optional[int] = None
    row_group_bytes: Optional[int] = None
    # The covering's value type. DOUBLE is exact; FLOAT rounds each bound outward (ruling GP-J) so it holds its geometry.
    bbox_type: str = "double"


def _positive(name, value) -> None:
    if value is not None and (
        isinstance(value, bool) or not isinstance(value, int) or value < 1
    ):
        raise GeoParquetError(
            f"{name}={value!r}. Fix: pass a whole number of 1 or more, or omit it"
        )


def validate_options(o: WriteOptions) -> None:
    if o.compression not in COMPRESSIONS:
        raise GeoParquetError(
            f"compression={o.compression!r}. Fix: pass one of {', '.join(COMPRESSIONS)}"
        )
    if o.mode not in MODES:
        raise GeoParquetError(
            f"mode={o.mode!r}. Fix: pass 'errorifexists' or 'overwrite'"
        )
    if o.profile not in PROFILES:
        raise GeoParquetError(
            f"profile={o.profile!r}. Fix: pass one of {', '.join(repr(p) for p in PROFILES)}"
        )
    if o.bbox_type not in BBOX_TYPES:
        raise GeoParquetError(
            f"bbox_type={o.bbox_type!r}. Fix: pass one of {', '.join(BBOX_TYPES)}"
        )
    _positive("max_records_per_file", o.max_records_per_file)
    _positive("row_group_bytes", o.row_group_bytes)
    # the version names are checked with the other arguments, before the destination or the source is touched
    resolve_version(o.version, o.profile)


def resolve_version(version, profile) -> str:
    """``version`` as a ``geo`` version. None means "2.0", or "1.1" for ``profile="arcgis"`` (ArcGIS reads 1.x or 2.x
    by release; 1.1 is the safer default). The keyword defaults to None so an explicit "2.0" can be told from the
    default."""
    if version is None:
        version = "1.1" if profile == "arcgis" else "2.0"
    v = str(version)
    if v not in VERSIONS:
        raise GeoParquetError(
            f"version={version!r}. Fix: pass one of {', '.join(repr(k) for k in VERSIONS)}"
        )
    return VERSIONS[v]


def srid0_crs_policy(
    crs_text: Optional[str], version: str = VERSION_20
) -> Tuple[Optional[dict], Optional[str], Optional[str]]:
    """Settled decision 1 (SRID 0 with a known CRS text), in this one place: (the ``geo`` crs, a logical crs to write
    instead of Spark's ``SRID:0``, a note for the writer's ``notes``).

    - No CRS text: ``SRID:0`` and a null ``geo`` crs, no note.
    - A text with a PROJJSON form (``core.crs.crs_to_projjson``): the inline PROJJSON in the ``geo`` crs and, for 2.0,
      in the logical crs too (GeoParquet 2.0: the two must agree). Databricks' own reader opens such a file as
      GEOMETRY(0) and drops the CRS (measured on DBR 18, DBR 19 and Serverless environment 6; a file with this logical
      crs and no Spark row metadata is refused with ``ST_INVALID_CRS_VALUE``); gbx_geoparquet_read restores the CRS.
      A 1.1 file has no logical type.
    - A text with no PROJJSON form: ``SRID:0`` and a null ``geo`` crs, with a note.

    The caller keeps the text as given in the field metadata (Spark's row metadata) in every case; the reader uses
    it only when the file holds no CRS text.
    """
    if crs_text is None or not crs_text.strip():
        return None, None, None
    from databricks.labs.gbx.core.crs import crs_to_projjson

    try:
        pj = crs_to_projjson(crs_text)
    except ValueError:
        return (
            None,
            None,
            (
                "SRID 0; its CRS text has no PROJJSON form, so the file holds SRID:0 and a null geo crs. "
                "The text stays in the field metadata, where gbx_geoparquet_read finds it"
            ),
        )
    if version != VERSION_20:
        return pj, None, "SRID 0; the geo crs is the inline PROJJSON of its CRS text"
    note = (
        "SRID 0; the file holds the inline PROJJSON of its CRS text. Databricks' own Parquet reader opens it as "
        "GEOMETRY(0), without the CRS; gbx_geoparquet_read restores the CRS"
    )
    return pj, json.dumps(pj, separators=(",", ":")), note


# ---- the geometry columns -----------------------------------------------------------------------------------------
@dataclass(frozen=True)
class GeoField:
    name: str
    kind: str  # "GEOMETRY" | "GEOGRAPHY"
    srid: Optional[int]  # None = ANY
    meta: dict  # the field's {"geoparquet": {...}} entry; {} when absent (a derived column)
    source: str  # SQL that gives the geometry
    carrier: Optional[str]  # the CRS-text column consumed for it


def _carrier(name, by_name, options) -> Optional[str]:
    given = (options.crs_cols or {}).get(name)
    if given is not None:
        if given not in by_name:
            raise GeoParquetError(
                f"crs_cols names {given}, which is no column. Fix: pass an existing column"
            )
        return given
    conv = f"{name}_srid_proj"
    return conv if conv in by_name and by_name[conv].type_text == "string" else None


def _wkb_base(fields, by_name) -> Optional[str]:
    for f in fields:
        base = f.name[: -len("_srid")] if f.name.endswith("_srid") else None
        if base and base in by_name and by_name[base].type_text == "binary":
            return base
    return None


def geo_fields(fields, options, agg) -> Tuple[List[GeoField], List[str]]:
    """The geometry columns (a GEOMETRY / GEOGRAPHY type, else the X / X_srid WKB frame) and the consumed columns."""
    by_name = {f.name: f for f in fields}
    out, consumed = [], []
    for f in fields:
        try:
            t = parse_spark_geo_type(f.type_text)
        except SchemaMapError as e:
            raise GeoParquetError(
                f"column {f.name}: {e}. Fix: st_transform it to an EPSG code first"
            ) from None
        if t is None:
            continue
        carrier = _carrier(f.name, by_name, options)
        meta = (f.metadata or {}).get("geoparquet") or {}
        out.append(
            GeoField(
                f.name,
                t.kind,
                t.srid,
                meta if "covering_of" not in meta else {},
                quote(f.name),
                carrier,
            )
        )
        consumed += [carrier] if carrier else []
    if out:
        return out, consumed
    base = _wkb_base(fields, by_name)
    if base is None or f"wkb_n:{base}" not in agg:
        return [], []
    n = int(agg[f"wkb_n:{base}"] or 0)
    if n > 1:
        raise GeoParquetError(
            f"column {base}_srid holds {n} SRIDs; one column takes one SRID. "
            f"Fix: write one SRID at a time (filter on {base}_srid)"
        )
    srid = int(agg.get(f"wkb_v:{base}") or 0)
    carrier = _carrier(base, by_name, options)
    g = GeoField(
        base, "GEOMETRY", srid, {}, _sql.geom_from_wkb(quote(base), srid), carrier
    )
    return [g], [f"{base}_srid"] + ([carrier] if carrier else [])


def _types_request(source: str) -> str:
    return f"collect_set({_sql.wkb_type_code(_sql.as_binary(source))})"


def _bound_source(g) -> str:
    """The SQL of ``g`` that a bound function (``st_xmin``) accepts: those take GEOMETRY only, so a GEOGRAPHY column
    is cast to GEOMETRY(srid) first (the cast the arcgis profile writes the column with).
    """
    if g.kind == "GEOGRAPHY":
        return _sql.cast(g.source, f"GEOMETRY({g.srid})")
    return g.source


def _non_empty_collections_request(source: str, bounded: Optional[str] = None) -> str:
    """Rows holding a non-empty GeometryCollection (ISO codes 7, 1007, 2007, 3007); an empty one is ignored like a
    NULL (``st_xmin`` is NULL for an empty or NULL geometry). ``bounded`` is ``source`` as a GEOMETRY for ``st_xmin``
    (a GEOGRAPHY column cast); the type code reads the bytes of ``source`` itself."""
    code = _sql.wkb_type_code(_sql.as_binary(source))
    return f"count_if(({code}) % 1000 = 7 AND {_sql.ST_BBOX[0]}({bounded or source}) IS NOT NULL)"


def aggregate_requests(fields, options, version) -> Dict[str, str]:
    """The one aggregate the plan needs: alias -> SQL."""
    by_name = {f.name: f for f in fields}
    needs_types = version != VERSION_20 or options.profile == "arcgis"
    req: Dict[str, str] = {}
    geos, _ = geo_fields(fields, options, {})
    if geos:
        targets = [(g.name, g.carrier, g.source, _bound_source(g)) for g in geos]
    else:
        base = _wkb_base(fields, by_name)
        if base is None:
            return {}
        req[f"wkb_n:{base}"] = f"count(DISTINCT {quote(base + '_srid')})"
        req[f"wkb_v:{base}"] = f"first({quote(base + '_srid')}, true)"
        source = f"{_sql.ST_GEOMFROMWKB}({quote(base)})"
        targets = [(base, _carrier(base, by_name, options), source, source)]
    for name, carrier, source, bounded in targets:
        if carrier:
            req[f"crs_n:{name}"] = f"count(DISTINCT {quote(carrier)})"
            req[f"crs_v:{name}"] = f"first({quote(carrier)}, true)"
        if needs_types:
            req[f"types:{name}"] = _types_request(source)
        if options.profile == "arcgis":
            req[f"gc:{name}"] = _non_empty_collections_request(source, bounded)
    return req


# ---- the plan ------------------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class WritePlan:
    version: str
    columns: Tuple[WriteColumn, ...]
    select: Tuple[
        Tuple[str, str, Optional[dict]], ...
    ]  # (output name, SQL, field metadata), in output order
    needs: Tuple[object, ...]  # _read.UdfNeed: UDFs the select calls
    notes: Tuple[str, ...]
    compression: str


def _edges_of(g) -> str:
    edges = str(
        g.meta.get("edges") or ("spherical" if g.kind == "GEOGRAPHY" else "planar")
    ).lower()
    if g.kind == "GEOGRAPHY" and edges == "planar":
        edges = "spherical"  # the type says spherical; planar metadata on GEOGRAPHY cannot hold
    if edges != "planar" and edges not in ALGORITHMS:
        raise GeoParquetError(
            f"column {g.name}: edges {edges!r} in its field metadata. Fix: repair the metadata"
        )
    return edges


def edges_for_v11(column: str, edges: str) -> str:
    """The edges a 1.1 ``geo`` key can hold: the GeoParquet 1.1.0 schema allows only ``planar`` and ``spherical``.
    This plan's decision (the design is silent): refuse the other algorithms rather than write them as spherical.
    """
    if edges in ("planar", "spherical"):
        return edges
    raise GeoParquetError(
        f"column {column}: GeoParquet 1.1 has only planar and spherical edges; the column has {edges}. "
        f"Fix: write version='2.0', which keeps {edges}, or write planar edges (select the column through a function)"
    )


def _edges_plan(g, edges, caps) -> Tuple[str, str, Optional[int]]:
    """(SQL, the kind Spark writes, the GEOGRAPHY algorithm to patch) for one geometry column (design 5.4).

    The cast to GEOGRAPHY(n) exists only where the runtime accepts that type (ruling GP-E: DBR 18 and 17.3 take 4326
    only), so it is asked of ``caps`` (a probe query), never read off the version.
    """
    if g.kind == "GEOGRAPHY":
        return g.source, "GEOGRAPHY", ALGORITHMS[edges] or None
    if edges == "planar":
        return g.source, "GEOMETRY", None
    if g.srid not in _GEOGRAPHY_SRIDS:
        raise GeoParquetError(
            f"column {g.name}: edges {edges} need GEOGRAPHY, which takes SRID 4326, 4269 or 4267; the column has "
            f"SRID {g.srid}. Fix: write planar edges (select the column through a function, which drops the metadata)"
        )
    if not caps.geography_ok(g.srid):
        raise GeoParquetError(
            f"column {g.name}: edges {edges} need GEOGRAPHY({g.srid}), which this runtime refuses. "
            "Fix: run on DBR 19 or Serverless environment 6, or write planar edges"
        )
    return (
        _sql.cast(g.source, f"GEOGRAPHY({g.srid})"),
        "GEOGRAPHY",
        ALGORITHMS[edges] or None,
    )


def _crs_text(g, agg) -> Optional[str]:
    if g.srid != 0:
        return None
    if g.carrier:
        n = int(agg.get(f"crs_n:{g.name}") or 0)
        if n > 1:
            raise GeoParquetError(
                f"column {g.carrier} holds {n} CRS texts for {g.name}; one column takes one CRS. "
                "Fix: write one CRS at a time"
            )
        v = agg.get(f"crs_v:{g.name}")
        if v:
            return str(v)
    t = g.meta.get("crs")
    return t if isinstance(t, str) and t.strip() else None


def _bbox_fields(bbox_type: str) -> tuple:
    return tuple((r, r, bbox_type.upper()) for r in _BBOX_ROLES)


_ORIENTATIONS = (
    None,
    "counterclockwise",
)  # GeoParquet 2.0 schema: orientation is the constant "counterclockwise"


def _orientation_of(g) -> Optional[str]:
    value = g.meta.get("orientation")
    if value not in _ORIENTATIONS:
        raise GeoParquetError(
            f"column {g.name}: orientation {value!r} in its field metadata is not one GeoParquet 2.0 allows. "
            "Fix: set it to 'counterclockwise' or remove it, or select the column through a function, which drops it"
        )
    return value


def _crs_forms(g, version) -> Tuple[Optional[dict], str]:
    """(the PROJJSON of an SRID, the logical crs Spark writes) for ``g``; SRID 0 has neither (its text is separate)."""
    from databricks.labs.gbx.core.crs import crs_to_projjson, parquet_crs_code

    try:
        return (crs_to_projjson(g.srid) if g.srid != 0 else None), parquet_crs_code(
            g.srid
        )
    except ValueError:
        raise GeoParquetError(
            f"column {g.name}: SRID {g.srid} is no EPSG or ESRI code, so no Parquet crs names it. "
            f"Fix: st_transform({g.name}, <EPSG code>) first"
        ) from None


def _v11_types(g, agg) -> Tuple[str, ...]:
    """The one geometry type of the dataset aggregate, else ``()`` (GeoParquet: an empty list is "not known")."""
    codes = sorted(
        {int(c) for c in (agg.get(f"types:{g.name}") or []) if c is not None}
    )
    return (geometry_type_name(codes[0]),) if len(codes) == 1 else ()


def _column_plan(g, index, options, version, agg, caps):
    """(WriteColumn, select items, notes) for one geometry column of a 2.0 or 1.1 write."""
    edges = _edges_of(g)
    if version == VERSION_11:
        edges = edges_for_v11(g.name, edges)
    orientation = _orientation_of(g)
    pj, logical = _crs_forms(g, version)
    notes = (
        []
        if g.meta
        else [f"column {g.name}: no geoparquet field metadata; it writes {edges} edges"]
    )
    text = _crs_text(g, agg)
    geo_crs, logical_set, crs_note = (
        srid0_crs_policy(text, version) if g.srid == 0 else (pj, None, None)
    )
    notes += [f"column {g.name}: {crs_note}"] if crs_note else []
    covering = (
        ("bbox" if index == 0 else f"{g.name}_bbox")
        if options.bbox and edges == "planar"
        else None
    )
    meta_crs = text if g.srid == 0 else logical
    meta = {"geoparquet": {"version": version, "edges": edges, "crs": meta_crs, "orientation": orientation,
                           "encoding": "WKB"}}  # fmt: skip
    if version == VERSION_11:
        # BINARY WKB has no logical type, so no logical crs and no algorithm: only the geo key carries them.
        expr, kind, algorithm, types = (
            _sql.as_binary(g.source),
            "BINARY",
            None,
            _v11_types(g, agg),
        )
        logical = None
    else:
        expr, kind, algorithm = _edges_plan(g, edges, caps)
        types = None
    col = WriteColumn(g.name, kind, g.srid, logical_crs=logical, logical_crs_set=logical_set,
                      geo_crs=geo_crs, edges=edges, algorithm=algorithm, orientation=orientation,
                      covering=covering, geometry_types=types)  # fmt: skip
    items = [(g.name, expr, meta)]
    if covering:
        items.append(
            (
                covering,
                _sql.bbox_struct(g.source, _bbox_fields(options.bbox_type)),
                None,
            )
        )
    return col, items, notes


def _selected(geos, options) -> List[GeoField]:
    if not options.geometry_cols:
        return geos
    names = [g.name for g in geos]
    unknown = [c for c in options.geometry_cols if c not in names]
    if unknown:
        raise GeoParquetError(
            f"geometry_cols names {', '.join(unknown)}, which is no geometry column; the geometry columns are "
            f"{', '.join(names) or 'none'}. Fix: pass names from that list"
        )
    return [g for g in geos if g.name in options.geometry_cols]


def refuse_any(geos) -> None:
    """GEOMETRY(ANY) has no Parquet form: Parquet, Delta and Iceberg take one literal SRID. Needs the schema only."""
    for g in geos:
        if g.srid is None:
            raise GeoParquetError(
                f"column {g.name} is GEOMETRY(ANY); Parquet, Delta and Iceberg take one literal SRID. "
                f"Fix: st_setsrid({g.name}, <n>) or st_transform({g.name}, <n>) with a literal n, "
                f"or vectorx.helpers.fix_srid(df, {g.name!r}) for a column of one SRID"
            )


def _arcgis_attributes(fields, geos) -> None:
    geometry = {g.name for g in geos}
    for f in fields:
        if f.name in geometry or ((f.metadata or {}).get("geoparquet") or {}).get(
            "covering_of"
        ):
            continue
        if f.is_date:
            raise GeoParquetError(
                f"arcgis: column {f.name} is a DATE; ArcGIS refuses DATE columns. Fix: CAST({quote(f.name)} AS TIMESTAMP)"
            )
        if f.nested:
            raise GeoParquetError(
                f"arcgis: column {f.name} is nested ({f.type_text}); ArcGIS refuses nested columns. "
                "Fix: flatten or drop it"
            )
        if parse_spark_geo_type(f.type_text) is not None:
            raise GeoParquetError(
                f"arcgis: column {f.name} is a second geometry column; an ArcGIS layer has one. "
                "Fix: drop it, or write it to a folder of its own"
            )


def arcgis_refuse(fields, geos, options) -> None:
    """What ``profile="arcgis"`` refuses from the schema and the options alone, so ``write`` can refuse before it
    reads a row: a codec ArcGIS does not read, more than one geometry column, a DATE or a nested column.
    """
    if options.compression not in ARCGIS_COMPRESSIONS:
        raise GeoParquetError(
            f"arcgis: ArcGIS reads GZIP, Snappy or uncompressed Parquet, not {options.compression}. "
            "Fix: omit compression, or pass 'snappy' or 'gzip'"
        )
    if len(geos) > 1:
        raise GeoParquetError(
            f"arcgis: {len(geos)} geometry columns; an ArcGIS layer has one. "
            "Fix: select one geometry column and drop the others"
        )
    _arcgis_attributes(fields, geos)


def _arcgis_geometry_sql(g, agg, notes, needs) -> Tuple[str, int]:
    """(the SQL that gives ``g`` as planar GEOMETRY in 4326 or 3857, its SRID); notes and UDF needs are appended."""
    from databricks.labs.gbx.geoparquet._read import UdfNeed

    source, srid = g.source, g.srid
    if g.kind == "GEOGRAPHY":
        source = _sql.cast(source, f"GEOMETRY({srid})")
    if (
        g.kind == "GEOGRAPHY"
        or str(g.meta.get("edges") or "planar").lower() != "planar"
    ):
        notes.append(f"arcgis: column {g.name} is written as planar GEOMETRY({srid})")
    if srid in ARCGIS_SRIDS:
        return source, srid
    if srid > 0:
        source = _sql.transform(source, 4326)
    else:
        text = _crs_text(g, agg)
        if not text:
            raise GeoParquetError(
                f"arcgis: column {g.name} has SRID 0 and no CRS text; ArcGIS takes 4326 or 3857. "
                f"Fix: st_setsrid({g.name}, <n>) first"
            )
        name = _udfs.transform_name(text, 4326)
        needs.append(UdfNeed("transform", name, src_text=text, dst_srid=4326))
        source = _sql.geom_from_wkb(f"{name}({_sql.as_binary(source)})", 4326)
    notes.append(f"arcgis: column {g.name} is transformed from SRID {srid} to 4326")
    return source, 4326


def _arcgis_prepare(fields, geos, options, agg):
    """The geometry column as ArcGIS takes it: one column, planar GEOMETRY in 4326 or 3857, one Esri class.
    Returns (the GeoFields, the UDFs its SQL calls, notes)."""
    arcgis_refuse(fields, geos, options)
    g, notes, needs = geos[0], [], []
    codes = {int(c) for c in (agg.get(f"types:{g.name}") or []) if c is not None}
    if int(agg.get(f"gc:{g.name}") or 0):
        raise GeoParquetError(
            f"arcgis: column {g.name} holds geometry collections; ArcGIS layers hold one Esri class, and a "
            "collection mixes them. Fix: filter the collections out, or write them to a folder of their own"
        )
    # no non-empty collection: a collection code is an empty one, ignored like a NULL
    codes = {c for c in codes if c % 1000 != 7}
    classes = sorted({esri_class(geometry_type_name(c)) for c in codes})
    if len(classes) > 1:
        raise GeoParquetError(
            f"arcgis: column {g.name} holds {len(classes)} ArcGIS geometry types ({', '.join(classes)}); a layer has "
            "one. Fix: filter on the geometry type and write one folder per type"
        )
    source, srid = _arcgis_geometry_sql(g, agg, notes, needs)
    meta = {"edges": "planar", "orientation": g.meta.get("orientation")}
    return (
        [GeoField(g.name, "GEOMETRY", srid, meta, source, g.carrier)],
        tuple(needs),
        notes,
    )


def plan_write(
    fields: Sequence[FieldInfo], options: WriteOptions, agg: Mapping, caps
) -> WritePlan:
    validate_options(options)
    version = resolve_version(options.version, options.profile)
    found, consumed = geo_fields(fields, options, agg)
    refuse_any(found)
    geos = _selected(found, options)
    if not geos:
        raise GeoParquetError(
            "the input has no GEOMETRY or GEOGRAPHY column. "
            "Fix: pass a DataFrame with one, or the WKB frame of a *_gbx vector reader (X, X_srid)"
        )
    # a column left out of geometry_cols is written as it came: its carrier and its covering stay
    left_out = {g.carrier for g in found if g not in geos and g.carrier}
    consumed = [
        c for c in consumed if c not in left_out or c in {g.carrier for g in geos}
    ]
    left_out_names = {g.name for g in found if g not in geos}
    tagged = {
        f.name
        for f in fields
        if ((f.metadata or {}).get("geoparquet") or {}).get("covering_of")
        and ((f.metadata or {}).get("geoparquet") or {}).get("covering_of")
        not in left_out_names
    }
    needs, notes = (), []
    if options.profile == "arcgis":
        geos, needs, notes = _arcgis_prepare(fields, geos, options, agg)
        notes.append("arcgis: no covering column (ArcGIS refuses nested columns)")
        options = replace(options, bbox=False)
    columns, items = [], {}
    for i, g in enumerate(geos):
        col, its, more = _column_plan(g, i, options, version, agg, caps)
        columns.append(col)
        items[g.name] = its
        notes += more
    names = {f.name for f in fields}
    for c in columns:
        if c.covering and c.covering in names and c.covering not in tagged:
            raise GeoParquetError(
                f"column {c.covering} is in the input and is not a covering GeoBrix wrote. "
                "Fix: rename it, or pass bbox=False"
            )
    drop = set(consumed) | tagged
    select = []
    for f in fields:
        if f.name in items:
            select += items[f.name]
        elif f.name not in drop:
            select.append((f.name, quote(f.name), None))
    return WritePlan(
        version,
        tuple(columns),
        tuple(select),
        tuple(needs),
        tuple(notes),
        options.compression,
    )


# ---- the run -------------------------------------------------------------------------------------------------------
def _refuse_foreign_folder(
    path: str, dest: str, existing: Sequence[str], mode: str
) -> None:
    """A Delta table, or a folder whose Parquet files are not flat part files, is not a GeoParquet folder this writer
    made. An overwrite would delete data files of a table, so it is refused; so is a write into a Delta table.
    """
    if os.path.isdir(os.path.join(dest, "_delta_log")):
        raise GeoParquetError(
            f"{path} is a Delta table (it holds _delta_log); the writer writes a folder of GeoParquet part files. "
            "Fix: pass an empty folder, or a folder of GeoParquet files"
        )
    nested = [
        p for p in existing if p.endswith(".parquet") and os.path.dirname(p) != dest
    ]
    if mode == "overwrite" and nested:
        raise GeoParquetError(
            f"{path} holds Parquet files in sub-folders, for example {os.path.relpath(nested[0], dest)}; it is not a "
            "folder of GeoParquet part files, and an overwrite would delete them. "
            "Fix: pass an empty folder, or a folder of GeoParquet files"
        )


def check_destination(path: str, mode: str) -> Tuple[str, List[str], List[str]]:
    """(local folder, the .parquet files an overwrite replaces, the other visible files it keeps). Hidden leftovers
    (``.gbx_scratch``, ``_SUCCESS``, ``_committed_*``) never count. Refuses a Delta table or a partitioned layout.
    """
    from databricks.labs.gbx.ds._listing import list_files, to_local_path
    from databricks.labs.gbx.geoparquet._files import is_cloud_uri

    if is_cloud_uri(path):
        raise GeoParquetError(
            f"{path}: the writer writes to a Volume path or a local path. "
            "Fix: write to /Volumes/<catalog>/<schema>/<volume>/<folder>, then copy the folder"
        )
    dest = os.path.abspath(to_local_path(path))
    if os.path.isfile(dest):
        raise GeoParquetError(
            f"{path} is a file; the writer writes a folder of part files. Fix: pass a folder path"
        )
    existing = (
        list_files(dest, raise_on_empty=False, skip_hidden=True)
        if os.path.isdir(dest)
        else []
    )
    _refuse_foreign_folder(path, dest, existing, mode)
    if existing and mode == "errorifexists":
        raise GeoParquetError(
            f"{path} already holds {len(existing)} files. Fix: pass mode='overwrite', or another path"
        )
    return (
        dest,
        [p for p in existing if p.endswith(".parquet")],
        [p for p in existing if not p.endswith(".parquet")],
    )


def resolve_source(spark, source, version_as_of, timestamp_as_of):
    if not isinstance(source, str):
        if version_as_of is not None or timestamp_as_of is not None:
            raise GeoParquetError(
                "version_as_of / timestamp_as_of need a table name or a Delta path. Fix: pass one"
            )
        return source
    reader = spark.read
    if version_as_of is not None:
        reader = reader.option("versionAsOf", str(version_as_of))
    if timestamp_as_of is not None:
        reader = reader.option("timestampAsOf", str(timestamp_as_of))
    if source.startswith("/") or _SCHEME.match(source):
        return reader.format("delta").load(source)
    return reader.table(source)


def prepare(spark, df, plan: WritePlan, options: WriteOptions):
    from pyspark.sql import functions as F

    from databricks.labs.gbx.geoparquet._read import _register

    for need in plan.needs:
        _register(spark, need)
    out = df.select(
        *[
            F.expr(e).alias(n, metadata=m) if m else F.expr(e).alias(n)
            for n, e, m in plan.select
        ]
    )
    if options.sort_col:
        written = [n for n, _, _ in plan.select]
        if options.sort_col not in written or options.sort_col in {
            c.name for c in plan.columns
        }:
            _refuse_sort_col(options.sort_col)
        key = F.col(quote(options.sort_col))
        out = out.repartitionByRange(key).sortWithinPartitions(key)
    return out


def _spark_write(out, scratch: str, plan: WritePlan, options: WriteOptions) -> None:
    w = out.write.mode("overwrite").option("compression", plan.compression)
    if options.max_records_per_file:
        w = w.option("maxRecordsPerFile", str(int(options.max_records_per_file)))
    if options.row_group_bytes:
        w = w.option("parquet.block.size", str(int(options.row_group_bytes)))
    w.parquet(scratch)


def patch_all(spark, parts: Sequence[str], out_dir: str, spec: PatchSpec) -> List[dict]:
    """One Spark task per part file (``repartition(N, "path")``, the Serverless fan-out), each patching its part and
    copying it into ``out_dir`` (scratch: nothing reaches the destination from a task).
    """
    spec_json = spec.to_json()

    def run(batches):
        import pandas as pd

        from databricks.labs.gbx.geoparquet._patch import PatchSpec as _Spec
        from databricks.labs.gbx.geoparquet._patch import patch_file

        s = _Spec.from_json(spec_json)
        for pdf in batches:
            rows = [
                patch_file(p, os.path.join(out_dir, os.path.basename(p)), s)
                for p in pdf["path"]
            ]
            yield pd.DataFrame(rows, columns=["name", "bytes", "rows"])

    if not parts:
        return []
    paths = spark.createDataFrame([(p,) for p in parts], "path STRING").repartition(
        len(parts), "path"
    )
    return [
        r.asDict()
        for r in paths.mapInPandas(
            run, "name STRING, bytes BIGINT, rows BIGINT"
        ).collect()
    ]


def _part_files(folder: str) -> List[str]:
    from databricks.labs.gbx.ds._listing import list_files

    return [
        p
        for p in list_files(folder, raise_on_empty=False, skip_hidden=True)
        if p.endswith(".parquet")
    ]


def _check_patched(
    parts: Sequence[str], results: Sequence[dict], patched_dir: str
) -> None:
    """Every part Spark wrote has exactly one result, and its patched file is in scratch at the size the task reported.
    Nothing here has touched the destination yet."""
    listed = {os.path.basename(p) for p in parts}
    reported = {r["name"] for r in results}
    ghosts = sorted(reported - listed)
    if ghosts:
        raise GeoParquetError(
            f"the patch tasks reported {', '.join(ghosts)}, which is no part file Spark wrote"
        )
    missing = sorted(listed - reported)
    if missing:
        raise GeoParquetError(
            f"the patch tasks reported no result for {', '.join(missing)}"
        )
    for r in results:
        path = os.path.join(patched_dir, r["name"])
        have = os.path.getsize(path) if os.path.isfile(path) else 0
        if have != r["bytes"]:
            raise GeoParquetError(
                f"patched part {path} has {have} bytes, the task reported {r['bytes']}. "
                "Fix: run the write again; nothing was published"
            )


def _move(src: str, dst: str) -> None:
    """Rename ``src`` to ``dst`` (one Volume: scratch sits inside the destination, so a rename); a rename that is
    refused is a copy checked by size, then the source is removed."""
    try:
        os.replace(src, dst)
        return
    except OSError:
        pass
    shutil.copyfile(src, dst)
    if os.path.getsize(dst) != os.path.getsize(src):
        remove_quietly(dst)
        raise GeoParquetError(
            f"{dst}: the copy of {src} is short. Fix: run the write again; nothing was published"
        )
    os.remove(src)


def _publish_parts(patched_dir: str, results: Sequence[dict], dest: str) -> List[str]:
    """Move every verified part into ``dest``. Any failure, an interrupt included, removes what this call moved."""
    os.makedirs(dest, exist_ok=True)
    moved: List[str] = []
    try:
        for r in results:
            target = os.path.join(dest, r["name"])
            # recorded before the move: a copy fallback that dies part way leaves a partial file to roll back
            moved.append(target)
            _move(os.path.join(patched_dir, r["name"]), target)
    except BaseException as e:
        for target in moved:
            remove_quietly(target)
        left = [t for t in moved if os.path.exists(t)]
        if left:
            e.add_note(
                f"{len(left)} new part{'s' if len(left) != 1 else ''} could not be removed from {dest}, "
                f"for example {os.path.basename(left[0])}. Fix: remove them before you read the folder"
            )
        raise
    return moved


def _delete_replaced(replace: Sequence[str], published: set) -> List[str]:
    """Delete the old parts an overwrite replaces; returns the paths that could not be deleted."""
    failed = []
    for p in replace:
        if p in published:
            continue
        try:
            os.remove(p)
        except FileNotFoundError:
            pass
        except OSError:
            failed.append(p)
    return failed


def _refuse_sort_col(sort_col) -> None:
    raise GeoParquetError(
        f"sort_col={sort_col!r} is no attribute column of the output. "
        "Fix: pass a grid-cell column, such as gbx_quadbin_pointascell of a point of the geometry"
    )


def precheck(fields, options) -> None:
    """What the schema and the options alone refuse, before the aggregate reads a row. The geometry columns are the
    ones the schema shows: a WKB frame (``X`` / ``X_srid``) has none until the aggregate has run, so a name in
    ``geometry_cols`` is checked by ``plan_write`` there, not here. ``sort_col`` must be an input column that is no
    geometry column."""
    found = geo_fields(fields, options, {})[0]
    refuse_any(found)
    selected = _selected(found, options) if found else found
    if options.profile == "arcgis":
        arcgis_refuse(fields, selected, options)
    if options.sort_col:
        geometry = {g.name for g in found}
        if not found:  # a WKB frame: the geometry column and its SRID column
            base = _wkb_base(fields, {f.name: f for f in fields})
            geometry = {base, f"{base}_srid"} if base else geometry
        if (
            options.sort_col not in {f.name for f in fields}
            or options.sort_col in geometry
        ):
            _refuse_sort_col(options.sort_col)


def write(spark, source, path: str, options: WriteOptions, *, version_as_of=None, timestamp_as_of=None,
          caps=None) -> dict:  # fmt: skip
    from pyspark.sql import functions as F

    from databricks.labs.gbx.ds._scratch import new_scratch_dir, remove_scratch_dir
    from databricks.labs.gbx.ds.file_gbx import report_detected_cap
    from databricks.labs.gbx.geoparquet._caps import caps_for

    validate_options(options)
    dest, replace, kept = check_destination(path, options.mode)
    caps = caps or caps_for(spark)
    df = resolve_source(spark, source, version_as_of, timestamp_as_of)
    fields = fields_of(df.schema)
    # GEOMETRY(ANY) is known from the schema: refuse it before the aggregate reads any data
    precheck(fields, options)
    requests = aggregate_requests(
        fields, options, resolve_version(options.version, options.profile)
    )
    agg = (
        df.agg(*[F.expr(e).alias(k) for k, e in requests.items()]).collect()[0].asDict()
        if requests
        else {}
    )
    plan = plan_write(fields, options, agg, caps)
    out = prepare(spark, df, plan, options)
    made_dest = not os.path.isdir(dest)
    scratch = new_scratch_dir(dest)
    spark_dir, patched_dir = os.path.join(scratch, "spark"), os.path.join(
        scratch, "patched"
    )
    done = False
    try:
        # 1 Spark writes, 2 every part is patched into scratch and checked, 3 only then does dest change
        _spark_write(out, spark_dir, plan, options)
        parts = _part_files(spark_dir)
        if not parts:
            raise GeoParquetError(
                "Spark wrote no part files. Fix: check the input; nothing was published"
            )
        os.makedirs(patched_dir, exist_ok=True)
        results = patch_all(
            spark,
            parts,
            patched_dir,
            PatchSpec(plan.version, plan.columns, report_detected_cap(spark)),
        )
        _check_patched(parts, results, patched_dir)
        _publish_parts(patched_dir, results, dest)
        done = True
    finally:
        remove_scratch_dir(scratch)
        if made_dest and not done:
            try:
                os.rmdir(dest)
            except OSError:
                pass
    failed = _delete_replaced(replace, {os.path.join(dest, r["name"]) for r in results})
    notes = list(plan.notes)
    if failed:
        raise GeoParquetError(
            f"could not remove {len(failed)} replaced file{'s' if len(failed) != 1 else ''}, for example "
            f"{', '.join(os.path.basename(p) for p in failed[:3])}; {path} now holds the new parts and these old ones, "
            "which would read back as duplicate rows. Fix: remove them and read the folder again"
        )
    if replace and options.mode == "overwrite":
        notes.append(
            f"replaced {len(replace)} Parquet file{'s' if len(replace) != 1 else ''} of the old folder"
        )
    if kept and options.mode == "overwrite":
        notes.append(
            f"kept {len(kept)} files that are not Parquet, for example {os.path.basename(kept[0])}"
        )
    for n in notes:
        _LOG.info(n)
    return {"path": path, "version": plan.version, "files": len(results), "rows": sum(r["rows"] for r in results),
            "bytes": sum(r["bytes"] for r in results), "notes": notes}  # fmt: skip
