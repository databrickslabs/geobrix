"""The native leg of the family oracle: the same rows run in ``geometry="native"`` mode and judged against the ``wkb`` leg.

``test_family_cross_tier.py`` runs every oracle row in ``wkb`` mode, where a geometry result is EWKB (or plain WKB)
bytes. The native leg runs the same rows with the session in ``native`` mode and compares each result with the ``wkb``
leg's, per row, in Python (OSS PySpark 4.2 has no ``st_asewkb``, and ``wkb`` mode writes no SRID for some families where
native mode always carries one):

- a native result is ``Geometry.getSrid()`` and ``getBytes()``; the ``wkb`` leg's EWKB goes through
  ``_geom.split_ewkb``. The WKB parts are byte-equal (Z is ISO in both), NULL maps to NULL;
- the native SRID is the row's ``geometry_srid`` rule: the first geometry (or tile) input's SRID for ``input``, the target
  CRS's for ``target``, ``n`` for ``fixed:n``, the named argument's (or the grid spec's) for ``arg:<p>`` and ``grid``; a
  ``format`` result stays BINARY or STRING;
- a struct, array or generator result compares field by field; a field that is not a native value must be equal.

The inputs go in as native values where a row's input is a geometry (:func:`native_inputs`): the argument view's WKB or WKT
geometry column is rebuilt as ``GEOMETRY(ANY)`` (``Geometry.fromWKB`` of the geometry's WKB and its SRID), for the first,
third, ... geometry parameter only, so a call with two geometries mixes a native value with a WKB one, and one case in three
keeps its original form whole. A case whose geometry holds a non-finite coordinate (a native value refuses it) or is no
geometry at all (a malformed-input row) runs in native mode with its original input.

Everything here is a pure function of values and duck-typed on the native types (``getSrid`` / ``getBytes``), so its
own tests run without PySpark 4.2.
"""

import contextlib
import math
import re
from typing import Any, Dict, List, Optional, Tuple

from databricks.labs.gbx import _geom
from databricks.labs.gbx._native_out import NAN_Z_FIX  # a vertex with no Z (NaN)
from databricks.labs.gbx._native_out import (
    NO_SRID_FIX,  # what a native session says when it refuses a result; a CRS with no integer SRID
)

NAN_Z_MARK = "its Z is NaN"

NATIVE_TYPE = "geometry(any)"


def has_native_types() -> bool:
    """True when this PySpark has the GEOMETRY type (4.2 or later)."""
    try:
        from pyspark.sql import types
    except ImportError:  # pragma: no cover - the leg runs where pyspark is
        return False
    return hasattr(types, "GeometryType")


def is_native(value: Any) -> bool:
    """A ``Geometry`` or ``Geography`` object: it has an SRID and its WKB."""
    return (
        value is not None
        and not isinstance(value, (bytes, bytearray, memoryview, str))
        and hasattr(value, "getSrid")
        and hasattr(value, "getBytes")
    )


# --- the inputs --------------------------------------------------------------------------------------------------------


def split_columns(ddl: str) -> List[Tuple[str, str]]:
    """``(name, type)`` of each column of a DDL schema string; a comma inside ``<...>`` or ``(...)`` does not split."""
    parts, depth, cur = [], 0, ""
    for ch in ddl:
        if ch in "<(":
            depth += 1
        elif ch in ">)":
            depth -= 1
        if ch == "," and depth == 0:
            parts.append(cur)
            cur = ""
        else:
            cur += ch
    parts.append(cur)
    out = []
    for p in parts:
        name, _, typ = p.strip().partition(" ")
        out.append((name, typ.strip()))
    return out


def native_columns(fn) -> Dict[str, str]:
    """``{view column: "scalar" | "array"}`` of the columns that become native: ``c<i>`` for the first, third, ... geometry
    parameter of ``fn`` (the others stay WKB or text, so a call mixes the forms). The table-input functions have no
    geometry member and the constants of an aggregate are literals, so they have none here.
    """
    if fn.table_input is not None:
        return {}
    width = None
    if fn.kind == "aggregate":
        from databricks.labs.gbx.bench import oracles

        width = oracles.group_width(fn)
    cols, ordinal = {}, 0
    for i, p in enumerate(fn.params):
        if not p.is_geometry:
            continue
        if ordinal % 2 == 0 and (width is None or i < width):
            cols[f"c{i}"] = (
                "array" if p.session[0].upper().startswith("ARRAY<") else "scalar"
            )
        ordinal += 1
    return cols


def _wkb_and_srid(value):
    """``(srid, WKB)`` of a geometry given as WKB / EWKB bytes or as WKT / EWKT text, the form a native value holds (ISO WKB,
    no SRID inside). Raises when it is neither."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return _geom.split_ewkb(bytes(value))
    if isinstance(value, str):
        import shapely

        g = _geom.parse_geom(value)
        if g is None:
            raise ValueError("no geometry")
        srid = int(shapely.get_srid(g))
        dim = 2 + bool(shapely.has_z(g))
        return srid, shapely.to_wkb(
            shapely.set_srid(g, 0), flavor="iso", output_dimension=dim
        )
    raise TypeError(f"not a geometry: {type(value).__name__}")


def native_of(value):
    """The native value of one geometry (WKB / EWKB bytes, or WKT / EWKT text; the SRID from the header or the prefix, 0 with
    none), or None for NULL. Raises when the value is not a geometry."""
    if value is None:
        return None
    from pyspark.sql.types import Geometry

    srid, wkb = _wkb_and_srid(value)
    return Geometry.fromWKB(bytes(wkb), int(srid))


def _convert_column(values: list, kind: str) -> list:
    if kind == "array":
        return [None if v is None else [native_of(m) for m in v] for v in values]
    return [native_of(v) for v in values]


def native_frame(data, schema: str, wanted: Dict[str, str]):
    """``(data, schema)`` with each wanted binary column rebuilt as native; unchanged when there is none or a column cannot
    be rebuilt (it is left as it was, whole)."""
    if not isinstance(schema, str) or not isinstance(data, (list, tuple)) or not wanted:
        return data, schema
    cols = split_columns(schema)
    rows = [list(r) for r in data]
    changed = False
    for k, (name, typ) in enumerate(cols):
        kind = wanted.get(name)
        if kind is None:
            continue
        if typ.lower() not in (
            ("array<binary>", "array<string>")
            if kind == "array"
            else ("binary", "string")
        ):
            continue  # not a geometry column (the call's other types)
        try:
            new = _convert_column([r[k] for r in rows], kind)
        except (
            Exception
        ):  # noqa: BLE001 - a value that is no geometry: the row tests that, so the column stays as given
            continue
        for r, v in zip(rows, new):
            r[k] = v
        cols[k] = (name, f"array<{NATIVE_TYPE}>" if kind == "array" else NATIVE_TYPE)
        changed = True
    if not changed:
        return data, schema
    return [tuple(r) for r in rows], ", ".join(f"{n} {t}" for n, t in cols)


@contextlib.contextmanager
def native_inputs(spark, fn):
    """While active, ``spark.createDataFrame(rows, ddl)`` builds the geometry columns of ``fn``'s argument views native."""
    wanted = native_columns(fn)
    real = spark.createDataFrame
    seen = []

    def create(data, schema=None, *args, **kwargs):
        if isinstance(schema, str):
            data2, schema2 = native_frame(data, schema, wanted)
            if schema2 != schema:
                seen.append(schema2)
            return real(data2, schema2, *args, **kwargs)
        return real(data, schema, *args, **kwargs)

    spark.createDataFrame = create
    try:
        yield seen
    finally:
        try:
            del spark.createDataFrame
        except AttributeError:  # pragma: no cover
            spark.createDataFrame = real


def _geometry_values(fn, args):
    """Each geometry value (bytes, text, or a list of them) of a case's argument rows (`oracles.argument_rows`) that a native
    column would hold."""
    wanted = {int(c[1:]) for c in native_columns(fn)}
    for (
        row
    ) in (
        args
    ):  # `oracles.argument_rows`: one row per call, or per member of an aggregate's group
        for i in wanted:
            if i < len(row) and row[i] is not None:
                yield row[i]


def has_non_finite(value) -> bool:
    """True when a geometry (WKB bytes, WKT text, or a list of them) holds a NaN or infinite coordinate, or is no geometry at
    all: a native value is validated when it is built, and OSS 4.2 refuses those (WKB_PARSE_ERROR, "Invalid coordinate
    value")."""
    import numpy as np
    import shapely

    if isinstance(value, (list, tuple)):
        return any(has_non_finite(v) for v in value)
    try:
        srid, wkb = _wkb_and_srid(value)
        g = shapely.from_wkb(bytes(wkb))
        return not bool(
            np.isfinite(
                shapely.get_coordinates(g, include_z=bool(shapely.has_z(g)))
            ).all()
        )
    except Exception:  # noqa: BLE001 - not a geometry: the row keeps its value as given
        return True


def expects_native_views(fn, cases, arguments) -> bool:
    """True when some case of ``cases`` (the ones that take native values) holds a non-NULL geometry value in a column that
    becomes native, so the native leg must have built at least one native view. A recipe case (an SQL statement that builds its
    own input) has no view."""
    for c in cases:
        if getattr(c, "sql", None) is not None:
            continue
        if next(_geometry_values(fn, arguments(c)), None) is not None:
            return True
    return False


# Functions whose rows take no native view, with the reason (the leg asserts a view for every other function that has a
# non-NULL geometry value in a native column). None today: a stale entry fails ``test_oracle_native.py``.
NO_NATIVE_VIEW: Dict[str, str] = {}

# Cases the native type refuses as an INPUT (a value it cannot hold); each runs again in its original form. Any other case that
# fails with the type's own refusal stays red: it may be the result the type refuses.
INPUT_REFUSAL_CASES = {
    "crs_plain": "SRID 999999 is unknown to the native type",
    "crs_unknown_srid": "SRID 999999 is unknown to the native type",
    "tcrs_unknown_srid": "SRID 999999 is unknown to the native type",
    "ev_too_few_points": "a ring of fewer than four points",
}


def keeps_its_form(cid: str) -> bool:
    """True for one case in three: it stays WKB or WKT where the others take native values, so every table mixes the forms
    (a stable choice by the case id)."""
    import zlib

    return zlib.crc32(cid.encode()) % 3 == 0


def default_cases(fn, cases, arguments):
    """``(typed, forms)`` for a function whose native default is a SQL kernel or a JVM form: ``typed`` are the cases whose
    geometry arguments become native values, which the default level must answer as the Python level does; ``forms`` are the
    rest, which keep their WKB / WKT input (one case in three by :func:`keeps_its_form`, a value a native value cannot be: a
    non-finite coordinate, a ring of too few points, an SRID the type does not know). A SQL kernel takes a GEOMETRY alone, so it
    must refuse the ``forms`` at analysis with the type mismatch; a JVM form takes every form, so it must answer them as the
    Python level does. A row that must raise is neither: it is judged at its own level.
    """
    live = [c for c in cases if c.kind not in ("raises", "uc_refused")]
    typed, forms = partition_cases(fn, live, arguments, keep_forms=True)
    refused = [c for c in typed if c.cid in INPUT_REFUSAL_CASES]
    return [c for c in typed if c not in refused], forms + refused


def partition_cases(fn, cases, arguments, keep_forms: bool = True):
    """``(buildable, other)``: the cases whose geometry arguments become native values, and the rest, which still run in
    native mode but with their WKB / WKT input: a case with a non-finite coordinate or a value that is no geometry (a native
    value refuses them), and one case in three (:func:`keeps_its_form`; not with ``keep_forms=False``, for a SQL kernel that
    takes the native value only). ``arguments(case)`` is the case's argument rows.
    """
    buildable, other = [], []
    for c in cases:
        try:
            bad = (keep_forms and keeps_its_form(c.cid)) or any(
                has_non_finite(v) for v in _geometry_values(fn, arguments(c))
            )
        except Exception:  # noqa: BLE001
            bad = True
        (other if bad else buildable).append(c)
    return buildable, other


# The SQL kernels (L0) that serve native mode only, whose rows run in the native leg at the kernel (judged against the
# Python level in wkb mode). Each one that calls a built-in OSS Spark 4.2 lacks is judged on a workspace (`docs/tests-dbr/`);
# a stale entry (a name that has none of these calls any more) fails ``test_native_kernels.py``.
NATIVE_KERNEL_WORKSPACE_ONLY: Dict[str, str] = {
    "gbx_st_makevalid": "its kernel calls st_makevalid, which OSS Spark 4.2 lacks",
}
# The built-ins OSS Spark 4.2 has among the ones a kernel calls (the rest are judged on a workspace).
LOCAL_BUILT_INS = frozenset(
    {"st_srid", "st_setsrid", "st_geomfromwkb", "st_asbinary", "st_geogfromwkb"}
)


def kernel_cases(fn, cases, arguments):
    """The cases a native-only SQL kernel is judged on: not a row that must raise (the kernel's refusal is its own test),
    and not one whose input a native value cannot be (a SRID the type does not know, a non-finite coordinate, a text that
    is no geometry): the kernel takes a native GEOMETRY and nothing else."""
    out = []
    for c in cases:
        if c.kind in ("raises", "uc_refused") or c.cid in INPUT_REFUSAL_CASES:
            continue
        try:
            if any(has_non_finite(v) for v in _geometry_values(fn, arguments(c))):
                continue
        except (
            Exception
        ):  # noqa: BLE001 - arguments that cannot be read are not a native input
            continue
        out.append(c)
    return out


# --- the results -------------------------------------------------------------------------------------------------------


def _srid_of_value(value) -> Optional[int]:
    """The SRID a geometry argument carries: EWKB's header, an EWKT prefix, a native value's, 0 for plain WKB or WKT, None for
    a value that is not a geometry (a NULL, a number)."""
    if value is None:
        return None
    if is_native(value):
        return int(value.getSrid())
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            return int(_geom.split_ewkb(bytes(value))[0])
        except Exception:  # noqa: BLE001 - not a geometry
            return None
    if isinstance(value, str):
        m = re.match(r"\s*SRID=(\d+)\s*;", value, re.I)
        if m:
            return int(m.group(1))
        return (
            0
            if re.match(
                r"\s*(POINT|LINESTRING|POLYGON|MULTI|GEOMETRYCOLLECTION)", value, re.I
            )
            else None
        )
    if isinstance(value, (list, tuple)):
        found = [_srid_of_value(v) for v in value]
        found = [s for s in found if s is not None]
        return next((s for s in found if s > 0), found[0] if found else None)
    return None


def _raster_srid(tile) -> Optional[int]:
    """The EPSG code of a tile's raster (inline bytes or a path), None when it has no integer code."""
    if not isinstance(tile, dict) and not hasattr(tile, "asDict"):
        return None
    t = tile if isinstance(tile, dict) else tile.asDict()
    raster, path = t.get("raster"), t.get("path")
    try:
        from databricks.labs.gbx._gdal_policy import open_bytes, open_data

        if raster is not None:
            with open_bytes(bytes(raster)) as ds:
                return ds.crs.to_epsg() if ds.crs else 0
        if path:
            with open_data(path) as ds:
                return ds.crs.to_epsg() if ds.crs else 0
    except Exception:  # noqa: BLE001 - an error tile or a driver rasterio lacks
        return None
    return None


def _first_srid(fn, row) -> Optional[int]:
    """The SRID of the first geometry argument of an argument row, else of its first tile."""
    for p, v in zip(fn.params, row):
        if p.is_geometry:
            s = _srid_of_value(v)
            if s is not None:
                return s
    for p, v in zip(fn.params, row):
        if "TILE" in p.session:
            s = _raster_srid(v)
            if s is not None:
                return s
    return None


def _group_row(fn, args) -> list:
    """An aggregate's call as one argument row: the first member that holds a geometry, then the constants."""
    group = args[0]
    members = [group] if isinstance(group, dict) else list(group)
    first = next((m for m in members if m is not None), None)
    row = list(first) if isinstance(first, (list, tuple)) else [first]
    return row + list(args[1:])


def expected_srid(fn, args) -> Optional[int]:
    """The SRID the native result of one call must carry by ``fn``'s ``geometry_srid`` rule, from the call's argument row
    (``args``; an aggregate's is ``[group, *constants]``). None when the row cannot say (the check then rests on the ``wkb``
    leg's own SRID)."""
    rule = fn.geometry_srid or ""
    row = _group_row(fn, args) if fn.kind == "aggregate" else list(args)
    if rule.startswith("fixed:"):
        return int(rule.split(":", 1)[1])
    if rule == "input":
        return _first_srid(fn, row)
    if rule == "target":
        from databricks.labs.gbx.core import crs

        target = row[1] if len(row) > 1 else None
        if target is None:
            return None
        return crs.authority_srid_of(crs.resolve_crs(target))
    if rule == "grid" or rule.startswith("arg:"):
        names = [p.name for p in fn.params]
        want = "grid" if rule == "grid" else rule.split(":", 1)[1]
        if want not in names or names.index(want) >= len(row):
            return None
        v = row[names.index(want)]
        if v is None:
            return 0
        if isinstance(v, dict) or hasattr(v, "asDict"):
            d = v if isinstance(v, dict) else v.asDict()
            return max(int(d.get("srid") or 0), 0)
        if isinstance(v, int) and not isinstance(v, bool):
            return max(int(v), 0)
        return _srid_of_value(v)
    return None


_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def _same_scalar(a, b) -> bool:
    if isinstance(a, str) and isinstance(b, str):
        # a message that names a scratch file (an error tile's reason) differs by that file's random name only
        return a == b or _UUID.sub("<id>", a) == _UUID.sub("<id>", b)
    if isinstance(a, float) and isinstance(b, float):
        return (math.isnan(a) and math.isnan(b)) or a == b
    if isinstance(a, (bytes, bytearray, memoryview)) and isinstance(
        b, (bytes, bytearray, memoryview)
    ):
        return bytes(a) == bytes(b)
    return a == b


def _fields(row):
    if hasattr(row, "asDict"):
        return list(row.__fields__) if getattr(row, "__fields__", None) else None
    return None


def diff(
    wkb_value,
    native_value,
    expected: Optional[int],
    rule: str,
    where: str = "out",
    limit: int = 3,
    geom_fields: Tuple[str, ...] = (),
) -> List[str]:
    """What differs between a ``wkb`` leg value and the native leg's value of the same cell: the geometry parts (WKB bytes
    equal, the SRID by the rule, NULL to NULL), everything else equal. Empty when they agree.

    A row whose rule says geometry (not ``format``) must return native values where the ``wkb`` leg returned bytes: the
    whole result when the row lists no ``geom_fields``, else those fields (anywhere below them, in an array too). A result
    that stayed BINARY is a flaw.
    """
    flaws: List[str] = []
    _diff(
        wkb_value,
        native_value,
        expected,
        rule,
        where,
        flaws,
        tuple(geom_fields),
        not geom_fields,
    )
    return flaws[:limit]


def _diff(w, n, expected, rule, where, flaws, geom_fields=(), in_geom=True):
    if is_native(n):
        if rule == "format":
            flaws.append(f"{where}: a native value from a row that states its format")
            return
        if not isinstance(w, (bytes, bytearray, memoryview)):
            flaws.append(
                f"{where}: native value where the wkb leg has {type(w).__name__}"
            )
            return
        srid, wkb = _geom.split_ewkb(bytes(w))
        if bytes(n.getBytes()) != bytes(wkb):
            flaws.append(
                f"{where}: WKB differs: native {bytes(n.getBytes()).hex()} vs wkb leg {bytes(wkb).hex()}"
            )
        got = int(n.getSrid())
        if expected is None and not srid and rule:
            # nothing says what the SRID must be: the check would pass whatever it is
            flaws.append(
                f"{where}: SRID {got}, and neither the rule {rule!r} nor the wkb leg says which SRID it must be"
            )
        want = expected if expected is not None else (srid or None)
        if want is not None and got != want:
            flaws.append(f"{where}: SRID {got}, the rule {rule!r} gives {want}")
        elif expected is None and srid and got != srid:
            flaws.append(f"{where}: SRID {got}, the wkb leg wrote {srid}")
        if (
            expected is not None
            and srid
            and not rule.startswith("fixed")
            and srid != expected
        ):
            flaws.append(
                f"{where}: the wkb leg wrote SRID {srid}, the rule {rule!r} gives {expected}"
            )
        return
    if w is None or n is None:
        if w is not n:
            flaws.append(
                f"{where}: {'NULL' if n is None else 'a value'} native, {'NULL' if w is None else 'a value'} in the wkb leg"
            )
        return
    if (
        in_geom
        and rule not in ("", "format")
        and isinstance(w, (bytes, bytearray, memoryview))
    ):
        # the wkb leg returned bytes here and the rule says a geometry: a BINARY native result means the output was never
        # adapted (equal bytes would otherwise pass)
        flaws.append(
            f"{where}: BINARY where the rule {rule!r} gives GEOMETRY (the native result was not adapted)"
        )
        return
    if isinstance(w, dict) and isinstance(n, dict):
        if list(w) != list(n):
            flaws.append(f"{where}: keys {list(n)} vs {list(w)}")
            return
        for k in w:
            _diff(
                w[k],
                n[k],
                expected,
                rule,
                f"{where}.{k}",
                flaws,
                geom_fields,
                in_geom or k in geom_fields,
            )
        return
    if isinstance(w, (list, tuple)) and isinstance(n, (list, tuple)):
        fw, fn_ = _fields(w), _fields(n)
        if fw != fn_:
            flaws.append(f"{where}: fields {fn_} vs {fw}")
            return
        if len(w) != len(n):
            flaws.append(f"{where}: {len(n)} elements vs {len(w)}")
            return
        for i, (a, b) in enumerate(zip(w, n)):
            label = f"{where}.{fw[i]}" if fw else f"{where}[{i}]"
            _diff(
                a,
                b,
                expected,
                rule,
                label,
                flaws,
                geom_fields,
                in_geom or bool(fw and fw[i] in geom_fields),
            )
        return
    if not _same_scalar(w, n):
        flaws.append(f"{where}: {str(n)[:80]} native vs {str(w)[:80]} in the wkb leg")


def compare(
    fn, wkb_record: Tuple[list, list], native_record: Tuple[list, list]
) -> Optional[str]:
    """None when one case's native results agree with its ``wkb`` results; else what differs. A record is
    ``(outputs, argument rows)``: one output per argument row of a scalar, the rows of a generator, a group's one value; the
    argument rows are the call's (one row, for a generator or an aggregate: ``[group, *constants]``).
    """
    w_out, w_args = wkb_record
    n_out = native_record[0]
    if len(w_out) != len(n_out):
        return f"{len(n_out)} native results vs {len(w_out)} in the wkb leg"
    rule = fn.geometry_srid or ""
    for i, (w, n) in enumerate(zip(w_out, n_out)):
        # a scalar's i-th output answers its i-th argument row; a generator's or an aggregate's outputs answer the one call
        args = (
            w_args[i]
            if fn.kind == "scalar" and len(w_args) == len(w_out)
            else w_args[0]
        )
        try:
            expected = expected_srid(fn, list(args)) if rule else None
        except (
            Exception
        ):  # noqa: BLE001 - a row whose arguments hold no resolvable SRID
            expected = None
        flaws = diff(
            w, n, expected, rule, f"row {i}", geom_fields=fn.geometry_fields or ()
        )
        if flaws:
            return "; ".join(flaws)
    return None


# --- the taps ----------------------------------------------------------------------------------------------------------


class Tap:
    """Records what the oracle runners hand to their judges, per case id, and optionally stops them judging.

    The runners end in ``verdict`` (a scalar's rows), ``_check_rows`` (a generator's rows) or ``check`` (an aggregate's one
    value); a tap installed over those three keeps the outputs and the argument rows of each case. With ``judge`` the real
    judge still runs (the ``wkb`` leg stays judged); without it the case passes the runner's own judging, which a native
    result could not meet (a rule that reads bytes), and the leg compares the recorded values instead. A case that must
    raise is always judged for real: a native run that does not raise has to fail.
    """

    def __init__(self, judge: bool, refusals: bool = False, type_errors: bool = False):
        self.judge = judge
        self.refusals = refusals
        self.type_errors = type_errors
        self.type_refused: Dict[str, str] = (
            {}
        )  # cid -> the analysis error, for a case a GEOMETRY-typed default refused for its WKB / WKT input
        self.records: Dict[str, Tuple[list, list]] = {}
        self.refused: Dict[str, str] = (
            {}
        )  # cid -> the refusal, for a case a native session refuses with its Fix
        self._depth = 0

    def _wrap(self, name, real):
        def tapped(case, out, args, *rest):
            outer = self._depth == 0
            self._depth += 1
            try:
                if outer and case.kind not in ("raises", "uc_refused"):
                    self._record(name, case, out, args)
                    if not self.judge:
                        return None
                return real(case, out, args, *rest)
            finally:
                self._depth -= 1

        return tapped

    def _record(self, name, case, out, args):
        """Keep the outputs and the argument ROWS of the call (a list of rows, one per output of a scalar)."""
        if name == "verdict":  # outs per argument row, the argument rows
            self.records[case.cid] = (list(out), [list(r) for r in args])
        elif (
            name == "_check_rows"
        ):  # the generated rows of one call (or of a batch of calls)
            rows = args if case.kind == "windows_batch" else [args]
            self.records[case.cid] = (list(out), [list(r) for r in rows])
        else:  # check: one value, the call's arguments
            self.records[case.cid] = ([out], [list(args)])

    def _wrap_error(self, real):
        def tapped(case, exc):
            text = str(exc)
            if (
                self.type_errors
                and is_type_refusal(text)
                and case.kind not in ("raises", "uc_refused")
            ):
                self.type_refused[case.cid] = text
                return None
            if (
                self.refusals
                and (NO_SRID_FIX in text or (NAN_Z_MARK in text and NAN_Z_FIX in text))
                and case.kind not in ("raises", "uc_refused")
            ):
                self.refused[case.cid] = text
                return None
            return real(case, exc)

        return tapped

    @contextlib.contextmanager
    def installed(self):
        from databricks.labs.gbx.bench import oracles

        real = {
            n: getattr(oracles, n)
            for n in ("verdict", "_check_rows", "check", "check_error")
        }
        for n, f in real.items():
            setattr(
                oracles,
                n,
                self._wrap_error(f) if n == "check_error" else self._wrap(n, f),
            )
        try:
            yield self
        finally:
            for n, f in real.items():
                setattr(oracles, n, f)


def _has_nan_z(value) -> bool:
    """True when a value of a result (EWKB bytes, or a struct / list / row holding some) has a vertex with a NaN Z."""
    import numpy as np
    import shapely

    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            g = shapely.from_wkb(bytes(value))
            return bool(shapely.has_z(g)) and bool(
                np.isnan(shapely.get_coordinates(g, include_z=True)[:, 2]).any()
            )
        except Exception:  # noqa: BLE001 - not a geometry
            return False
    if isinstance(value, dict):
        return any(_has_nan_z(v) for v in value.values())
    if isinstance(value, (list, tuple)):
        return any(_has_nan_z(v) for v in value)
    return False


def refusal_flaw(
    fn, argument_rows, text: str = NO_SRID_FIX, wkb_record=None
) -> Optional[str]:
    """Why a native session's refusal of a case (``text``, its message) is wrong, else None.

    The no-SRID refusal (a Fix to register with ``wkb``) belongs to a ``target`` rule and a CRS with no integer SRID (an
    authority-less definition, ``OGC:CRS84``): some row of the case must ask for one. The NaN-Z refusal belongs to a result
    that has a vertex with no Z: the ``wkb`` leg's result of the case (``wkb_record``) must hold one.
    """
    if NAN_Z_MARK in text:
        if wkb_record is None or not any(_has_nan_z(o) for o in wkb_record[0]):
            return "refused for a NaN Z, but the wkb leg's result has no vertex with a NaN Z"
        return None
    if fn.geometry_srid != "target":
        return f"refused with the no-SRID Fix, but the rule is {fn.geometry_srid!r}, which never refuses"
    for row in argument_rows:
        try:
            if expected_srid(fn, list(row)) is None and row[1] is not None:
                return None
        except (
            Exception
        ):  # noqa: BLE001 - a CRS that does not resolve: its own refusal, not this one
            continue
    return "refused with the no-SRID Fix, but every row asks for a CRS with an integer SRID"


# What the native type says when a value it is given cannot be one: a coordinate that is not finite or a ring of too few
# points (WKB_PARSE_ERROR), an SRID it does not know (ST_INVALID_SRID_VALUE). The same words come back when a function's
# RESULT cannot be a native value, so a case that fails this way is run again with its original input: if that run
# passes, the input was the limit (the case keeps its original form); if it fails again, the result is the finding.
INPUT_REFUSALS = ("WKB_PARSE_ERROR", "ST_INVALID_SRID_VALUE")


def is_type_refusal(message: str) -> bool:
    """True for the analysis error Spark gives a BINARY, STRING or GEOGRAPHY argument of a function typed GEOMETRY: the type
    mismatch (``DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION``: cannot cast ``BINARY`` to ``GEOMETRY(ANY)``; a built-in says
    ``DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE``), which names the GEOMETRY type."""
    return "DATATYPE_MISMATCH" in message and "GEOMETRY" in message.upper()


def is_input_refusal(message: str) -> bool:
    return any(code in message for code in INPUT_REFUSALS)
