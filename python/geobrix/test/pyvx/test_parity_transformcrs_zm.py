"""Light (pyvx) vs heavy (vectorx) ``gbx_st_transformcrs`` on Z and M geometries.

The native JVM form of ``gbx_st_transformcrs`` answers every row itself only if the JVM function gives the Python level's answer
for a geometry with Z or M. This test pins that: the same geometry, in the same encoding, through each level, over 2D to 2D and
3D CRS pairs. The two answers must have the same SRID, geometry type, Z presence and coordinates (with NaN where a vertex has no Z).

Both levels register the same SQL name, so every Python-level answer is collected first, then the JVM function is registered
and answers the same calls (the pattern of ``test_parity_bng.py``). Needs the JAR in ``python/geobrix/lib`` (geobrix-dev Docker):

    bash scripts/commands/gbx-test-python.sh \\
        --path python/geobrix/test/pyvx/test_parity_transformcrs_zm.py --with-integration

One line per case is written to ``test-logs/transformcrs-zm-table.txt`` (the difference table).
"""

import logging
import struct
from pathlib import Path

import numpy as np
import pytest
import shapely
from shapely import get_coordinates, get_srid, to_wkb

pytestmark = pytest.mark.integration

_HERE = Path(__file__).resolve()
_JARS = sorted((_HERE.parents[2] / "lib").glob("geobrix-*-jar-with-dependencies.jar"))
NAME = "gbx_st_transformcrs"

# (id, EWKT body without SRID). In 4326 / 4979 degrees, inside the UTM 33 domain (12 to 18 E).
GEOMS = {
    "xy": "POLYGON ((13 47, 15 47, 15 48, 13 48, 13 47))",
    "z": "POLYGON Z ((13 47 100, 15 47 110, 15 48 120, 13 48 130, 13 47 100))",
    "partial_z_line": "LINESTRING Z (15 51 5, 16 52)",
    "partial_z_collection": "GEOMETRYCOLLECTION Z (POINT Z (15 51 5), POINT (16 52))",
    "m": "POLYGON M ((13 47 1, 15 47 2, 15 48 3, 13 48 4, 13 47 1))",
    "zm": "POLYGON ZM ((13 47 100 1, 15 47 110 2, 15 48 120 3, 13 48 130 4, 13 47 100 1))",
    "m_point": "POINT M (15 48 7)",
    "zm_point": "POINT ZM (15 48 90 7)",
    # in British National Grid metres: the datum changes on the way out (the two levels pick their own PROJ operation)
    "bng_xy": "POLYGON ((530000 180000, 532500 180000, 532500 181500, 530000 181500, 530000 180000))",
    "bng_z": "POLYGON Z ((530000 180000 20, 532500 180000 25, 532500 181500 30, 530000 181500 35, 530000 180000 20))",
    "bng_zm": "POLYGON ZM ((530000 180000 20 1, 532500 180000 25 2, 532500 181500 30 3, 530000 181500 35 4, 530000 180000 20 1))",
}
# (source srid, target, tolerance of a coordinate in the target's unit)
PAIRS = [
    (4326, "EPSG:32633", 1e-3),  # 2D CRS to 2D CRS
    (4326, "EPSG:3857", 1e-3),
    (4326, "EPSG:4326", 1e-9),  # identity
    (4326, "EPSG:4978", 1e-3),  # 2D CRS to a geocentric (3D) CRS: Z decides X, Y, Z
    (4979, "EPSG:4978", 1e-3),  # 3D to 3D
    (4979, "EPSG:32633", 1e-3),
    (4979, "EPSG:4326", 1e-9),
]
# the datum shift: a few metres between the two levels' operations (50 microdegrees is about 5 m)
BNG_PAIRS = [
    (27700, "EPSG:4326", 5e-5),
    (27700, "EPSG:3857", 5.0),
    (27700, "EPSG:4979", 5e-5),
]
CASES = [
    (g, s, t, tol)
    for g in GEOMS
    for (s, t, tol) in (BNG_PAIRS if g.startswith("bng_") else PAIRS)
]
IDS = [f"{g}-{s}-{t.split(':')[1]}" for g, s, t, _ in CASES]
ENCODINGS = ["wkb", "ewkt", "ewkb_flags"]

_ROWS = []


@pytest.fixture(scope="module")
def spark_with_jar():
    if not _JARS:
        pytest.skip("no geobrix JAR staged under python/geobrix/lib/")
    from pyspark.sql import SparkSession

    logging.getLogger("py4j").setLevel(logging.ERROR)
    active = SparkSession.getActiveSession()
    if active is not None and str(_JARS[-1]) not in active.conf.get("spark.jars", ""):
        pytest.skip(
            "a JAR-free Spark session is live in this process; run this file alone"
        )
    session = (
        SparkSession.builder.master("local[2]")
        .appName("gbx-transformcrs-zm-parity")
        .config("spark.sql.shuffle.partitions", "2")
        .config(
            "spark.driver.extraJavaOptions",
            "-Djava.library.path=/usr/local/lib:/usr/lib:/usr/java/packages/lib:"
            "/usr/lib64:/lib64:/lib:/usr/local/hadoop/lib/native",
        )
        .config("spark.jars", str(_JARS[-1]))
        .getOrCreate()
    )
    yield session
    out = _HERE.parents[4] / "test-logs" / "transformcrs-zm-table.txt"
    out.parent.mkdir(exist_ok=True)
    out.write_text("\n".join(sorted(_ROWS)) + "\n")


def _ewkb_flags(g, srid):
    """What a runtime's ``st_asewkb`` writes: the type code with the Z (0x80000000), M (0x40000000) and SRID (0x20000000) flags,
    then the SRID, then the ordinates the flags name. A point, a line or a one-ring polygon.
    """
    flags = (
        0x20000000
        | (0x80000000 if g.has_z else 0)
        | (0x40000000 if shapely.has_m(g) else 0)
    )
    xyzm = get_coordinates(g, include_z=g.has_z, include_m=shapely.has_m(g))
    n = xyzm.shape[1]
    kind = shapely.get_type_id(g)  # 0 point, 1 line, 3 polygon
    head = struct.pack("<BII", 1, flags | {0: 1, 1: 2, 3: 3}[kind], srid)
    body = b"".join(struct.pack(f"<{n}d", *row) for row in xyzm)
    if kind == 0:
        return head + body
    if kind == 1:
        return head + struct.pack("<I", len(xyzm)) + body
    return head + struct.pack("<II", 1, len(xyzm)) + body


def _input(geom, srid, encoding):
    g = shapely.from_wkt(GEOMS[geom])
    if encoding == "ewkt":
        return f"SRID={srid};{GEOMS[geom]}"
    if encoding == "ewkb_flags":
        return _ewkb_flags(g, srid)
    return (
        to_wkb(
            g,
            flavor="extended",
            include_srid=True,
            output_dimension=3 if g.has_z else 2,
        )
        if not _has_m(g)
        else _m_wkb(g, srid)
    )


def _has_m(g):
    return shapely.has_m(g)


def _m_wkb(g, srid):
    """ISO WKB with the M kept (extended flavor cannot hold an M), the SRID not stamped: the source is given as the third argument."""
    return to_wkb(g, flavor="iso", output_dimension=4)


def _call(spark, level, geom, srid, target, encoding):
    from databricks.labs.gbx import manager

    manager.register_family(spark, ("gbx_st_",), only=[NAME], level=level)
    value = _input(geom, srid, encoding)
    if isinstance(value, str):
        lit = "'" + value.replace("'", "''") + "'"
    else:
        lit = f"X'{bytes(value).hex()}'"
    # the third argument is the source CRS of a geometry that carries no SRID (an ISO WKB with M)
    row = spark.sql(f"SELECT {NAME}({lit}, '{target}', 'EPSG:{srid}') AS g").collect()[
        0
    ]["g"]
    return None if row is None else bytes(row)


def _shape(blob):
    if blob is None:
        return None
    g = shapely.from_wkb(blob)
    return {
        "srid": int(get_srid(g)),
        "type": shapely.get_type_id(g),
        "z": bool(g.has_z),
        "m": bool(shapely.has_m(g)),
        "xyz": get_coordinates(g, include_z=True),
    }


def _diff(a, b, tol):
    """'' when the two answers are the same, else what differs."""
    if a is None or b is None:
        return (
            ""
            if a is b
            else f"null vs not null ({'jvm' if a is None else 'py'} is null)"
        )
    for k in ("srid", "type", "z", "m"):
        if a[k] != b[k]:
            return f"{k}: jvm {a[k]} py {b[k]}"
    if a["xyz"].shape != b["xyz"].shape:
        return f"vertices: jvm {a['xyz'].shape[0]} py {b['xyz'].shape[0]}"
    if not np.allclose(a["xyz"], b["xyz"], atol=tol, rtol=0, equal_nan=True):
        d = np.nanmax(np.abs(a["xyz"] - b["xyz"]))
        nan_jvm = int(np.isnan(a["xyz"][:, 2]).sum()) if a["xyz"].shape[1] > 2 else 0
        nan_py = int(np.isnan(b["xyz"][:, 2]).sum()) if b["xyz"].shape[1] > 2 else 0
        return f"coordinates differ by {d:.3g} (NaN Z: jvm {nan_jvm} py {nan_py})"
    return ""


def _worst(a, b):
    """The largest coordinate difference of two answers of one shape, for the table."""
    if a is None or b is None or a["xyz"].shape != b["xyz"].shape or not a["xyz"].size:
        return 0.0
    d = np.abs(a["xyz"] - b["xyz"])
    return float(np.nanmax(d)) if not np.isnan(d).all() else 0.0


@pytest.fixture(scope="module")
def answers(spark_with_jar):
    """Every Python-level answer first, then every JVM answer."""
    spark = spark_with_jar
    out = {}
    for level in ("L3", "L1"):
        for enc in ENCODINGS:
            for g, s, t, _ in CASES:
                if enc == "ewkb_flags" and "collection" in g:
                    continue
                try:
                    out[(level, enc, g, s, t)] = _call(spark, level, g, s, t, enc)
                except Exception as exc:  # noqa: BLE001 - a refusal is an answer
                    out[(level, enc, g, s, t)] = f"<error {type(exc).__name__}>"
    return out


@pytest.mark.parametrize("encoding", ENCODINGS)
@pytest.mark.parametrize("case", CASES, ids=IDS)
def test_the_jvm_answers_a_z_or_m_geometry_as_the_python_level_does(
    answers, case, encoding
):
    g, s, t, tol = case
    if encoding == "ewkb_flags" and "collection" in g:
        pytest.skip("a collection of mixed dimensions has no single EWKB flag set")
    py, jvm = answers[("L3", encoding, g, s, t)], answers[("L1", encoding, g, s, t)]
    worst = 0.0
    if isinstance(py, str) or isinstance(jvm, str):
        verdict = "" if py == jvm else f"error: jvm {jvm} py {py}"
    else:
        verdict = _diff(_shape(jvm), _shape(py), tol)
        worst = _worst(_shape(jvm), _shape(py))
    same = "SAME" if not verdict else "DIFF " + verdict
    _ROWS.append(
        f"{encoding}\t{g}\t{s}->{t}\t{same}\tmax {worst:.3g}\tbytes {'equal' if jvm == py else 'differ'}"
    )
    assert not verdict, verdict
