"""The Spark schema of a Parquet file as DDL text, by the first source that gives it (Decision 2):

1. Spark's own row metadata in the footer (a Spark-written file), parsed from its JSON;
2. Spark's inference on one file (``spark.read.parquet(f).schema``), when Spark opens it;
3. the footer's SchemaElements mapped by Spark's Parquet rules (INT96, timestamp units and ``isAdjustedToUTC``,
   decimals, unsigned ints, 3-level LIST and MAP, legacy 2-level lists). An element the map does not know is
   refused with a message that names the column.

The plan then replaces each geometry field with its planned type. Every name is back-quoted at every level.
"""

import json
import logging
import re
from dataclasses import dataclass
from typing import List, Optional, Sequence, Tuple

_log = logging.getLogger(__name__)

Field = Tuple[str, str]


class SchemaMapError(ValueError):
    """A Parquet or Spark type GeoBrix does not map to DDL."""


def quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def ddl_of(fields: Sequence[Field]) -> str:
    return ", ".join(f"{quote(n)} {t}" for n, t in fields)


# ---- 1 and 2: Spark JSON types ------------------------------------------------------------------------------------
_SIMPLE_JSON = {
    "integer": "INT",
    "long": "BIGINT",
    "short": "SMALLINT",
    "byte": "TINYINT",
    "string": "STRING",
    "binary": "BINARY",
    "boolean": "BOOLEAN",
    "double": "DOUBLE",
    "float": "FLOAT",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "timestamp_ntz": "TIMESTAMP_NTZ",
    "variant": "VARIANT",
}
_DECIMAL_JSON = re.compile(r"^decimal\((\d+),\s*(\d+)\)$")
_COLLATED = re.compile(r"^string collate (\w+)$", re.I)
_GEO_TYPE = re.compile(r"^(geometry|geography)\((.*)\)$", re.I)


def _json_type(t, top_level: bool = False) -> str:
    if isinstance(t, str):
        low = t.strip().lower()
        if low in _SIMPLE_JSON:
            return _SIMPLE_JSON[low]
        m = _DECIMAL_JSON.match(low)
        if m:
            return f"DECIMAL({m.group(1)},{m.group(2)})"
        m = _COLLATED.match(t.strip())
        if m:
            return f"STRING COLLATE {m.group(1)}"
        if _GEO_TYPE.match(low):
            if top_level:
                return t.strip()
            raise SchemaMapError(f"a nested {t} field")
        raise SchemaMapError(f"the Spark type {t!r}")
    kind = t.get("type") if isinstance(t, dict) else None
    if kind == "struct":
        inner = ", ".join(
            f"{quote(f['name'])}: {_json_type(f['type'])}" for f in t["fields"]
        )
        return f"STRUCT<{inner}>"
    if kind == "array":
        return f"ARRAY<{_json_type(t['elementType'])}>"
    if kind == "map":
        return f"MAP<{_json_type(t['keyType'])}, {_json_type(t['valueType'])}>"
    raise SchemaMapError(f"the Spark type {t!r}")


def fields_from_json(schema_json: dict) -> List[Field]:
    """Top-level fields of a Spark StructType JSON. A top-level geometry type stays as its text (the plan replaces
    it); a nested one, or any type not mapped here, raises SchemaMapError."""
    if not isinstance(schema_json, dict) or schema_json.get("type") != "struct":
        raise SchemaMapError("the row metadata is not a Spark struct")
    try:
        fields = [
            (f["name"], _json_type(f["type"], top_level=True))
            for f in schema_json["fields"]
        ]
        if not all(isinstance(n, str) for n, _ in fields):
            raise TypeError("a field name is not text")
        return fields
    except (KeyError, TypeError):
        # a damaged or hand-edited key: base_fields goes on to Spark's inference or the footer map
        raise SchemaMapError("the row metadata fields are not Spark fields") from None


def fields_from_spark(spark, uri: str) -> Optional[List[Field]]:
    """Spark's own schema of one file, or None when Spark does not open it (any error: the footer map is next; the
    reason goes to the debug log, since a dropped connection looks the same as a file Spark cannot read).
    """
    try:
        return fields_from_json(json.loads(spark.read.parquet(uri).schema.json()))
    except Exception as e:
        _log.debug("Spark did not open %s, the footer map is next: %s", uri, e)
        return None


# ---- 3: the footer map (Spark's ParquetToSparkSchemaConverter rules, Spark 4) ----------------------------------
_LOGICAL_NAMES = {1: "STRING", 2: "MAP", 3: "LIST", 4: "ENUM", 6: "DATE", 11: "UNKNOWN", 12: "JSON", 13: "BSON",
                  14: "UUID", 15: "FLOAT16", 16: "VARIANT", 17: "GEOMETRY", 18: "GEOGRAPHY"}  # fmt: skip
_CONVERTED_NAMES = {0: "STRING", 1: "MAP", 2: "MAP", 3: "LIST", 4: "ENUM", 6: "DATE", 19: "JSON", 20: "BSON",
                    21: "INTERVAL"}  # fmt: skip
_CONVERTED_INTS = {11: (8, False), 12: (16, False), 13: (32, False), 14: (64, False), 15: (8, True),
                   16: (16, True), 17: (32, True), 18: (64, True)}  # fmt: skip
_CONVERTED_TIMES = {7: ("TIME", "MILLIS"), 8: ("TIME", "MICROS"), 9: ("TIMESTAMP", "MILLIS"),
                    10: ("TIMESTAMP", "MICROS")}  # fmt: skip
_UNITS = {1: "MILLIS", 2: "MICROS", 3: "NANOS"}
# (physical, annotation) -> DDL, for the annotations that need no parameter
_SIMPLE = {(0, None): "BOOLEAN", (4, None): "FLOAT", (5, None): "DOUBLE", (1, None): "INT", (1, "DATE"): "DATE",
           (2, None): "BIGINT", (3, None): "TIMESTAMP", (6, None): "BINARY", (6, "BSON"): "BINARY",
           (6, "STRING"): "STRING", (6, "ENUM"): "STRING", (6, "JSON"): "STRING", (7, None): "BINARY"}  # fmt: skip
# (physical, bit width, signed) -> DDL
_INTEGERS = {(1, 8, True): "TINYINT", (1, 16, True): "SMALLINT", (1, 32, True): "INT", (1, 8, False): "SMALLINT",
             (1, 16, False): "INT", (1, 32, False): "BIGINT", (2, 64, True): "BIGINT",
             (2, 64, False): "DECIMAL(20,0)"}  # fmt: skip
_PHYS_NAMES = {0: "BOOLEAN", 1: "INT32", 2: "INT64", 3: "INT96", 4: "FLOAT", 5: "DOUBLE", 6: "BYTE_ARRAY",
               7: "FIXED_LEN_BYTE_ARRAY"}  # fmt: skip


def _unit(u) -> Optional[str]:
    return _UNITS.get(u.fields[0][0]) if u is not None and u.fields else None


def _annotation(n) -> Optional[tuple]:
    if n.logical is not None:
        fid, val = n.logical
        if fid == 5:
            return ("DECIMAL", val.get(2), val.get(1))  # precision, scale
        if fid in (7, 8):
            return (
                "TIME" if fid == 7 else "TIMESTAMP",
                bool(val.get(1)),
                _unit(val.get(2)),
            )
        if fid == 10:
            return ("INTEGER", val.get(1), bool(val.get(2)))
        return (_LOGICAL_NAMES.get(fid, f"LOGICAL_{fid}"),)
    c = n.converted
    if c is None:
        return None
    if c == 5:
        return ("DECIMAL", n.precision, n.scale)
    if c in _CONVERTED_INTS:
        return ("INTEGER",) + _CONVERTED_INTS[c]
    if c in _CONVERTED_TIMES:
        kind, unit = _CONVERTED_TIMES[c]
        return (kind, True, unit)
    return (_CONVERTED_NAMES.get(c, f"CONVERTED_{c}"),)


def _refuse(n, path, a) -> SchemaMapError:
    what = " ".join(
        str(x) for x in (a or ()) if x is not None and not isinstance(x, bool)
    )
    return SchemaMapError(
        f"column {'.'.join(path)}: Parquet {_PHYS_NAMES.get(n.physical, 'group')} {what} has no Spark type. "
        f"Fix: rewrite the files without column {path[0]}, or cast it to a type Spark reads"
    )


def _primitive(n, path) -> str:
    a = _annotation(n)
    name = a[0] if a else None
    if name == "UNKNOWN":
        # A null-typed column: Spark ignores the annotation and reads the physical type.
        a, name = None, None
    if (n.physical, name) in _SIMPLE:
        return _SIMPLE[(n.physical, name)]
    if name == "INTEGER" and (n.physical, a[1], a[2]) in _INTEGERS:
        return _INTEGERS[(n.physical, a[1], a[2])]
    if name == "DECIMAL" and n.physical in (1, 2, 6, 7):
        return f"DECIMAL({a[1]},{a[2]})"
    if name == "TIMESTAMP" and n.physical == 2 and a[2] in ("MILLIS", "MICROS"):
        return "TIMESTAMP" if a[1] else "TIMESTAMP_NTZ"
    raise _refuse(n, path, a)


def _is_element(rep, parent_name: str) -> bool:
    """Spark's isElementType: the repeated field is the element itself (legacy 2-level lists)."""
    return (
        (not rep.is_group)
        or len(rep.children) > 1
        or rep.name in ("array", parent_name + "_tuple")
    )


def _list(n, path) -> str:
    if len(n.children) != 1 or n.children[0].repetition != 2:
        raise _refuse(n, path, ("LIST",))
    rep = n.children[0]
    if _is_element(rep, n.name):
        return f"ARRAY<{_type_of(rep, path)}>"
    if len(rep.children) != 1:
        raise _refuse(n, path, ("LIST",))
    return f"ARRAY<{_type_of(rep.children[0], path + (rep.children[0].name,))}>"


def _map(n, path) -> str:
    kv = n.children[0] if len(n.children) == 1 else None
    if kv is None or kv.repetition != 2 or not kv.is_group or len(kv.children) != 2:
        raise _refuse(n, path, ("MAP",))
    k, v = kv.children
    return f"MAP<{_type_of(k, path + (k.name,))}, {_type_of(v, path + (v.name,))}>"


def _type_of(n, path) -> str:
    """The DDL type of ``n`` itself (its repetition is the caller's)."""
    a = _annotation(n)
    name = a[0] if a else None
    if name in ("GEOMETRY", "GEOGRAPHY"):
        raise SchemaMapError(
            f"column {'.'.join(path)}: a {name} field inside a nested column. "
            "Fix: GeoBrix reads top-level geometry columns only"
        )
    if not n.is_group:
        return _primitive(n, path)
    if name == "LIST":
        return _list(n, path)
    if name == "MAP":
        return _map(n, path)
    inner = ", ".join(
        f"{quote(c.name)}: {_field_type(c, path + (c.name,))}" for c in n.children
    )
    return f"STRUCT<{inner}>"


def _field_type(n, path) -> str:
    """A field of a group: a REPEATED field outside a LIST or MAP is an ARRAY of it."""
    return f"ARRAY<{_type_of(n, path)}>" if n.repetition == 2 else _type_of(n, path)


def fields_from_footer(root) -> List[Field]:
    """The fields of a footer schema tree by Spark's rules at their default confs (``inferTimestampNTZ`` on,
    ``int96AsTimestamp`` on, ``binaryAsString`` off); a user schema reads the data the same way for the others.
    """
    out = []
    try:
        for c in root.children:
            a = _annotation(c)
            if a and a[0] in ("GEOMETRY", "GEOGRAPHY"):
                out.append((c.name, "BINARY"))  # the plan replaces it
            else:
                out.append((c.name, _field_type(c, (c.name,))))
    except RecursionError:
        raise SchemaMapError(
            "a column is nested too deeply to map. Fix: flatten the nested column, or rewrite the files without it"
        ) from None
    return out


def base_fields(facts, spark=None) -> Tuple[List[Field], str]:
    """The fields of ``facts``' file by Decision 2's order, and which source gave them.

    Spark's inference is tried whenever ``spark`` is given. The caller decides whether it may open the file: pass
    ``spark=None`` for a file whose geometry crs Spark does not read (a PROJJSON crs), or each such file costs one
    failed Spark job before the footer map runs."""
    if facts.row_metadata:
        try:
            return fields_from_json(facts.row_metadata), "row_metadata"
        except SchemaMapError:
            pass
    if spark is not None:
        got = fields_from_spark(spark, facts.path)
        if got is not None:
            return got, "spark"
    return fields_from_footer(facts.root), "footer"


# ---- Spark geo type strings ----------------------------------------------------------------------------------------
@dataclass(frozen=True)
class SparkGeoType:
    kind: str  # "GEOMETRY" | "GEOGRAPHY"
    srid: Optional[int]  # None = ANY


_OGC_TYPE = {"OGC:CRS84": 4326, "OGC:CRS83": 4269, "OGC:CRS27": 4267}
_CODE_TYPE = re.compile(r"^(?:EPSG|ESRI|SRID):([0-9]+)$")
_DIGITS = re.compile(r"^[0-9]+$")


def _no_srid(text: str, why: str) -> SchemaMapError:
    return SchemaMapError(
        f"the Spark type {text!r} {why}. "
        "Fix: read the column as BINARY, or write it with an EPSG, ESRI or OGC CRS code"
    )


def parse_spark_geo_type(text: str) -> Optional[SparkGeoType]:
    """``geometry(27700)``, ``geometry(EPSG:27700)``, ``geography(OGC:CRS84, SPHERICAL)``, ``geometry(any)`` ->
    SparkGeoType; None for a type that is not a geometry. Raises SchemaMapError for a geometry type with a CRS
    Databricks has no SRID for, or an edge algorithm other than SPHERICAL (GEOGRAPHY only).
    """
    m = _GEO_TYPE.match((text or "").strip())
    if not m:
        return None
    kind = m.group(1).upper()
    inner, *rest = (p.strip().upper() for p in m.group(2).split(","))
    if rest and (kind != "GEOGRAPHY" or rest != ["SPHERICAL"]):
        raise _no_srid(text, "has a second argument GeoBrix does not carry")
    # Spark writes GEOMETRY(ANY) as geometry(any) in simpleString and geometry(SRID:ANY) in JSON.
    if inner in ("ANY", "SRID:ANY"):
        srid = None
    elif _DIGITS.match(inner):
        srid = int(inner)
    elif inner in _OGC_TYPE:
        srid = _OGC_TYPE[inner]
    elif _CODE_TYPE.match(inner):
        srid = int(_CODE_TYPE.match(inner).group(1))
    else:
        raise _no_srid(text, "has no SRID Databricks supports")
    return SparkGeoType(kind, srid)
