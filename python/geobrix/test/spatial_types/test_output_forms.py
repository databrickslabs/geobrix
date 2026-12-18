"""Every geometry-returning function returns ``GEOMETRY(ANY)`` with the right SRID in ``geometry="native"`` mode.

The 41 manifest rows with a ``geometry_srid`` rule: 36 return a geometry that a native session returns as GEOMETRY (scalars,
aggregates, struct and array fields, table functions) and 5 state their format in their name (``*_aswkb``, ``*_aswkt``) and
are the same in both modes. A scalar or aggregate returns the Arrow struct ``{srid, wkb}`` (no ``Geometry`` object is built);
a table function yields ``Geometry`` objects (its rows are converted one at a time and PySpark takes only that).

These tests need PySpark 4.2 (``pyspark.sql.types.GeometryType``); they skip on the host's 4.0 and run with
``gbx:test:pyrx --spatial-types``. The oracle tests are the gate for the ``wkb`` bytes; the checks here that a ``wkb`` session
still answers with bytes are a guard on the same.
"""

import pytest

pytest.importorskip("shapely")
pytest.importorskip("pyarrow")
_types = pytest.importorskip("pyspark.sql.types")
if not hasattr(_types, "GeometryType"):
    pytest.skip("PySpark has no GEOMETRY type (needs 4.2)", allow_module_level=True)

import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402
import shapely  # noqa: E402

import databricks.labs.gbx as gbx  # noqa: E402
from databricks.labs.gbx import _geom, _native_out, manifest  # noqa: E402

pytestmark = pytest.mark.spatial_types

MAN = manifest.load()

BNG_AREA = "POLYGON((530000 180000, 531000 180000, 531000 181000, 530000 180000))"
SQUARE = shapely.box(0, 0, 10, 10)
ROUND = shapely.Point(11.0, 42.0).buffer(0.5)  # many vertices, so a subdivide has parts
BOWTIE = shapely.Polygon([(0, 0), (4, 4), (4, 0), (0, 4), (0, 0)])

NAMES = [
    "gbx_st_makevalid",
    "gbx_st_setcrs",
    "gbx_st_transformcrs",
    "gbx_st_split",
    "gbx_st_legacyaswkb",
    "gbx_st_subdivide",
    "gbx_st_triangulate",
    "gbx_st_interpolateelevationbbox",
    "gbx_st_interpolateelevationgeom",
    "gbx_st_coverageinvalidedges",
    "gbx_st_coverageinvalidedges_array",
    "gbx_bng_aswkb",
    "gbx_bng_aswkt",
    "gbx_bng_centroid",
    "gbx_bng_cellunion",
    "gbx_bng_cellintersection",
    "gbx_bng_cellunion_agg",
    "gbx_bng_cellintersection_agg",
    "gbx_bng_cellunion_array",
    "gbx_bng_cellintersection_array",
    "gbx_bng_tessellate",
    "gbx_bng_tessellateexplode",
    "gbx_quadbin_aswkb",
    "gbx_quadbin_centroid",
    "gbx_quadbin_cellunion",
    "gbx_quadbin_cellunion_agg",
    "gbx_quadbin_tessellate",
    "gbx_custom_grid",
    "gbx_custom_centroid",
    "gbx_custom_cellaswkb",
    "gbx_custom_cellaswkt",
    "gbx_rst_fromfile",
    "gbx_rst_boundingbox",
    "gbx_rst_isoband",
]


def _session(native_spark, mode):
    session = native_spark.newSession()
    session.conf.set("spark.sql.geospatial.enabled", "true")
    gbx.register(session, geometry=mode, only=NAMES)
    return session


@pytest.fixture(scope="module")
def nat(native_spark):
    return _session(native_spark, "native")


@pytest.fixture(scope="module")
def wkb(native_spark):
    return _session(native_spark, "wkb")


def _native(geom, srid=4326):
    """SQL text of a native GEOMETRY."""
    return f"st_setsrid(st_geomfromwkb(X'{shapely.to_wkb(geom).hex()}'), {srid})"


def _ewkb(geom, srid=4326):
    return shapely.to_wkb(shapely.set_srid(geom, srid), include_srid=True)


def _one(spark, sql):
    return spark.sql(sql).collect()[0][0]


def _geometry(value):
    """``(shapely geometry, srid)`` of a native result."""
    return shapely.from_wkb(bytes(value.getBytes())), value.getSrid()


def _type(spark, sql):
    return spark.sql(sql).schema[0].dataType.simpleString()


def _plain(blob):
    """The geometry of a ``wkb``-mode result (bytes, EWKB or not) with no SRID in it, and the SRID."""
    g = shapely.from_wkb(bytes(blob))
    return shapely.set_srid(g, 0), int(shapely.get_srid(g))


def _same_geometry(native_value, wkb_value):
    """A native result and the ``wkb`` session's bytes for the same call hold the same geometry."""
    ng, ns = _geometry(native_value)
    wg, _ = _plain(wkb_value)
    assert ng.equals_exact(wg, 0) or (ng.is_empty and wg.is_empty)
    return ns


# ---------------------------------------------------------------------------------------------------------------------
# the manifest: what each row declares
# ---------------------------------------------------------------------------------------------------------------------


def test_the_geometry_results_of_the_manifest_are_the_35_and_the_6_formats():
    rules = {f.sql_name: f for f in MAN.functions.values() if f.geometry_srid}
    assert len(rules) == 41
    native = {n for n, f in rules.items() if f.returns_geometry}
    assert len(native) == 35
    assert {n for n in rules if n not in native} == {
        "gbx_bng_aswkb",
        "gbx_bng_aswkt",
        "gbx_custom_cellaswkb",
        "gbx_custom_cellaswkt",
        "gbx_quadbin_aswkb",
        "gbx_st_legacyaswkb",
    }
    for name in native:
        plan = _native_out.plan_for(rules[name])
        assert plan is not None and plan.kind != "format", name


@pytest.mark.parametrize(
    "name",
    sorted(f.sql_name for f in MAN.functions.values() if f.returns_geometry),
)
def test_every_geometry_row_has_a_native_type_with_geometry_where_the_manifest_says(
    name,
):
    fn = MAN.functions[name]
    plan = _native_out.plan_for(fn)
    if fn.kind == "generator":
        row = _native_out.parse_type(", ".join(f"{n}: {t}" for n, t in fn.columns))
    else:
        row = _native_out.parse_type(fn.returns_session)
    new = _native_out.native_type(row, plan.fields)
    text = new.simpleString()
    assert "geometry(any)" in text, text
    if not plan.fields:
        assert text == "geometry(any)"
    else:
        # only the declared fields changed: the other binary and non-binary fields are as they were
        assert text.count("geometry(any)") == len(plan.fields)


# ---------------------------------------------------------------------------------------------------------------------
# vectorx
# ---------------------------------------------------------------------------------------------------------------------


def test_a_scalar_returns_geometry_any_with_the_srid_of_its_input(nat, wkb):
    call = "gbx_st_makevalid({g})"
    for g, srid in ((_native(BOWTIE, 4326), 4326), (_native(BOWTIE, 3857), 3857)):
        assert _type(nat, f"SELECT {call.format(g=g)}") == "geometry(any)"
        got = _one(nat, f"SELECT {call.format(g=g)}")
        geom, s = _geometry(got)
        assert s == srid and geom.is_valid
    # plain WKT carries no SRID: the result has none
    got = _one(nat, "SELECT gbx_st_makevalid('POLYGON((0 0, 4 4, 4 0, 0 4, 0 0))')")
    assert _geometry(got)[1] == 0
    # the same call in a wkb session is bytes
    assert (
        _type(wkb, f"SELECT {call.format(g='X' + repr(_ewkb(BOWTIE).hex()))}")
        == "binary"
    )
    ewkb = _one(wkb, f"SELECT {call.format(g='X' + repr(_ewkb(BOWTIE).hex()))}")
    assert (
        _same_geometry(_one(nat, f"SELECT {call.format(g=_native(BOWTIE))}"), ewkb)
        == 4326
    )


def test_rows_with_different_srids_and_a_null_in_one_batch(nat):
    df = nat.createDataFrame([(1,), (2,), (3,), (4,)], "i int")
    df.createOrReplaceTempView("mixed_srids")
    nat.sql(
        f"""CREATE OR REPLACE TEMP VIEW mixed_in AS
        SELECT 1 AS i, {_native(BOWTIE, 4326)} AS g UNION ALL SELECT 2, {_native(BOWTIE, 3857)}
        UNION ALL SELECT 3, {_native(BOWTIE, 0)} UNION ALL SELECT 4, CAST(NULL AS GEOMETRY(ANY))"""
    )
    rows = nat.sql(
        "SELECT i, gbx_st_makevalid(g) AS v FROM mixed_in ORDER BY i"
    ).collect()
    assert [r["v"].getSrid() if r["v"] is not None else None for r in rows] == [
        4326,
        3857,
        0,
        None,
    ]
    assert all(_geometry(r["v"])[0].is_valid for r in rows if r["v"] is not None)


def test_the_target_srid_is_what_setcrs_and_transformcrs_return(nat):
    point = shapely.Point(0.0, 51.0)
    got = _one(nat, f"SELECT gbx_st_setcrs({_native(point)}, 'EPSG:3857')")
    assert _geometry(got)[1] == 3857
    assert _geometry(got)[0].equals_exact(point, 0)  # stamped, not moved
    got = _one(nat, f"SELECT gbx_st_transformcrs({_native(point)}, 'EPSG:3857')")
    geom, srid = _geometry(got)
    assert srid == 3857 and abs(geom.y - 6621293.7) < 1.0  # moved
    assert (
        _type(nat, f"SELECT gbx_st_setcrs({_native(point)}, 3857)") == "geometry(any)"
    )


# an authority-less CRS: a projection by its PROJ string, which carries no EPSG or ESRI code
NO_CODE = "+proj=tmerc +lat_0=0 +lon_0=3 +k=1 +x_0=0 +y_0=0 +ellps=GRS80 +units=m"


def test_no_srid_crs_refused_in_native_only(nat, wkb):
    point = shapely.Point(0.0, 51.0)
    # wkb mode: it works, and the result is plain WKB with no SRID
    blob = _one(
        wkb, f"SELECT gbx_st_transformcrs(X'{_ewkb(point).hex()}', '{NO_CODE}')"
    )
    assert blob is not None
    g, srid = _plain(blob)
    assert srid == 0 and not g.is_empty
    # native mode: refused, with the Fix to register in wkb mode
    with pytest.raises(Exception) as err:
        nat.sql(f"SELECT gbx_st_transformcrs({_native(point)}, '{NO_CODE}')").collect()
    text = str(err.value)
    assert "no integer SRID" in text
    assert 'Fix: register with geometry="wkb" to keep a CRS without an SRID.' in text
    # a CRS that has an integer code (an ESRI one among them) is not refused
    got = _one(nat, f"SELECT gbx_st_transformcrs({_native(point)}, 'ESRI:54009')")
    assert _geometry(got)[1] == 54009
    # a NULL result is NULL, not a refusal: a point outside the target's area of use
    got = _one(
        nat,
        f"SELECT gbx_st_transformcrs({_native(shapely.Point(150, -80))}, 'EPSG:27700')",
    )
    assert got is None


def test_setcrs_refuses_a_crs_with_no_srid_in_both_modes_with_its_own_fix(nat, wkb):
    """st_setcrs only stamps an integer SRID, so a CRS with no integer code is refused by the function in either mode (the
    result adapter never sees it). The Fix says what works for st_setcrs: a code. It does not send the user to the wkb mode,
    which refuses the same call; that Fix belongs to st_transformcrs (the test above).
    """
    from databricks.labs.gbx.pyvx import _crs

    point = shapely.Point(0.0, 51.0)
    for session, geom in ((wkb, f"X'{_ewkb(point).hex()}'"), (nat, _native(point))):
        for crs in (NO_CODE, "OGC:CRS84"):
            with pytest.raises(Exception) as err:
                session.sql(f"SELECT gbx_st_setcrs({geom}, '{crs}')").collect()
            text = str(err.value)
            assert "cannot stamp an authority-less CRS" in text
            assert _crs.SETCRS_NO_SRID_FIX in text
            assert f". {_crs.SETCRS_NO_SRID_FIX}" in text  # a sentence of its own
            assert 'geometry="wkb"' not in text
    assert (
        _crs.SETCRS_NO_SRID_FIX
        == "Fix: pass a CRS with an EPSG or ESRI code, such as 'EPSG:32633', or an integer SRID."
    )
    # a CRS that cannot be parsed has its own text and Fix
    with pytest.raises(ValueError, match="Fix: pass EPSG:<code>"):
        _crs.st_setcrs(shapely.to_wkb(point), "garbage")


def test_rst_clip_takes_a_native_value_in_a_wkb_session(native_spark, tmp_path):
    """The docs say gbx_rst_clip takes a GEOMETRY in both modes (it has no JVM level, so nothing in the default mode refuses
    it): a native cutline and the same cutline as EWKB clip the same tile in a wkb session.
    """
    import rasterio
    from rasterio.transform import from_origin

    path = str(tmp_path / "t.tif")
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=100,
        width=100,
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(10.0, 43.0, 0.05, 0.05),
    ) as dst:
        dst.write(np.arange(10000, dtype="uint8").reshape(1, 100, 100))
    session = native_spark.newSession()
    session.conf.set("spark.sql.geospatial.enabled", "true")
    gbx.register(session, geometry="wkb", only=["gbx_rst_fromfile", "gbx_rst_clip"])
    box = shapely.box(10.5, 42.0, 11.5, 42.5)
    sizes = [
        session.sql(
            f"SELECT length(gbx_rst_clip(gbx_rst_fromfile('{path}'), {g}, true).raster) AS r"
        ).collect()[0]["r"]
        for g in (_native(box), f"X'{_ewkb(box).hex()}'")
    ]
    assert sizes[0] == sizes[1] and sizes[0] > 0


def test_the_legacy_decode_is_binary_wkb_in_both_modes_like_every_aswkb(nat, wkb):
    legacy = (
        "named_struct('typeId', 1, 'srid', {srid}, 'boundaries', array(array(array(1.0, 2.0))), "
        "'holes', CAST(array() AS array<array<array<array<double>>>>))"
    )
    # the name states its format: BINARY WKB in a native session too, the same bytes as a wkb session gives
    q = f"SELECT gbx_st_legacyaswkb({legacy.format(srid=27700)})"
    assert _type(nat, q) == "binary" and _type(wkb, q) == "binary"
    blob = _one(nat, q)
    assert bytes(blob) == bytes(_one(wkb, q))
    assert _plain(blob)[1] == 0 and bytes(blob) == shapely.to_wkb(
        shapely.Point(1.0, 2.0)
    )


def test_the_invalid_edges_aggregate_and_its_array_twin(nat):
    a, b = shapely.box(0, 0, 2, 2), shapely.box(1, 1, 3, 3)
    got = _one(
        nat,
        f"SELECT gbx_st_coverageinvalidedges_array(array({_native(a)}, {_native(b)}))",
    )
    assert _geometry(got)[1] == 4326
    rows = nat.sql(
        f"SELECT k, gbx_st_coverageinvalidedges(g) AS e FROM (SELECT 1 AS k, {_native(a)} AS g "
        f"UNION ALL SELECT 1, {_native(b)} UNION ALL SELECT 2, CAST(NULL AS GEOMETRY(ANY))) GROUP BY k ORDER BY k"
    ).collect()
    assert (
        nat.sql(
            f"SELECT gbx_st_coverageinvalidedges(g) FROM (SELECT {_native(a)} AS g)"
        )
        .schema[0]
        .dataType.simpleString()
        == "geometry(any)"
    )
    assert rows[0]["e"].getSrid() == 4326 and not _geometry(rows[0]["e"])[0].is_empty
    assert (
        rows[1]["e"] is None or _geometry(rows[1]["e"])[0].is_empty
    )  # a group with no geometry


def test_generators_return_native_parts(nat, wkb):
    """A table function's geometry columns are GEOMETRY(ANY) with the declared SRID (Review Focus 2)."""
    q = "SELECT part, geom FROM gbx_st_subdivide({g}, 20) ORDER BY part"
    df = nat.sql(q.format(g=_native(ROUND, 4326)))
    assert df.schema["geom"].dataType.simpleString() == "geometry(any)"
    parts = df.collect()
    assert len(parts) > 1 and all(r["geom"].getSrid() == 4326 for r in parts)
    ref = wkb.sql(q.format(g=f"X'{_ewkb(ROUND).hex()}'")).collect()
    assert [r["part"] for r in parts] == [r["part"] for r in ref]
    for n, w in zip(parts, ref):
        assert _same_geometry(n["geom"], w["geom"]) == 4326
    # named arguments still reach the handler
    named = nat.sql(
        f"SELECT count(*) FROM gbx_st_subdivide(geom => {_native(ROUND)}, max_vertices => 20)"
    ).collect()[0][0]
    assert named == len(parts)
    # BNG chips: the cell's SRID, 27700, which the kernel does not write
    df = nat.sql(
        f"SELECT cellid, core, chip FROM gbx_bng_tessellateexplode('{BNG_AREA}', 3)"
    )
    assert df.schema["chip"].dataType.simpleString() == "geometry(any)"
    rows = df.collect()
    assert rows and all(
        r["chip"].getSrid() == 27700 for r in rows if r["chip"] is not None
    )
    ref = wkb.sql(
        f"SELECT cellid, core, chip FROM gbx_bng_tessellateexplode('{BNG_AREA}', 3)"
    ).collect()
    assert sorted(r["cellid"] for r in rows) == sorted(r["cellid"] for r in ref)
    by_cell = {r["cellid"]: r for r in ref}
    for r in rows:
        w = by_cell[r["cellid"]]
        assert r["core"] == w["core"]
        if r["chip"] is not None:
            assert _same_geometry(r["chip"], w["chip"]) == 27700
        else:
            assert w["chip"] is None


def test_the_tin_generator_returns_triangles_as_geometry(nat, wkb):
    pts = [
        shapely.Point(x, y, z)
        for x, y, z in [(0, 0, 1), (4, 0, 2), (0, 4, 3), (4, 4, 4)]
    ]
    native = ", ".join(
        f"st_setsrid(st_geomfromwkb(X'{shapely.to_wkb(p, flavor='iso').hex()}'), 3857)"
        for p in pts
    )
    plain = ", ".join(f"X'{_ewkb(p, 3857).hex()}'" for p in pts)
    call = "SELECT triangle FROM gbx_st_triangulate(array({a}), array(), 0.0, 0.0, 'NONENCROACHING')"
    df = nat.sql(call.format(a=native))
    assert df.schema["triangle"].dataType.simpleString() == "geometry(any)"
    rows = df.collect()
    assert rows and {r["triangle"].getSrid() for r in rows} == {3857}
    assert len(rows) == len(wkb.sql(call.format(a=plain)).collect())


def test_the_elevation_generators_give_their_points_the_srid_of_their_grid(nat, wkb):
    pts = [
        shapely.Point(x, y, z)
        for x, y, z in [(0, 0, 1), (4, 0, 2), (0, 4, 3), (4, 4, 4)]
    ]
    native = ", ".join(
        f"st_setsrid(st_geomfromwkb(X'{shapely.to_wkb(p, flavor='iso').hex()}'), 0)"
        for p in pts
    )
    plain = ", ".join(f"X'{shapely.to_wkb(p).hex()}'" for p in pts)
    bbox = (
        "SELECT elevation_point FROM gbx_st_interpolateelevationbbox(array({a}), array(), 0.0, 0.0, "
        "'NONENCROACHING', 0.0, 0.0, 4.0, 4.0, 3, 3, 4326)"
    )
    df = nat.sql(bbox.format(a=native))
    assert df.schema["elevation_point"].dataType.simpleString() == "geometry(any)"
    rows = df.collect()
    assert rows and {r["elevation_point"].getSrid() for r in rows} == {
        4326
    }  # the srid argument
    assert len(rows) == len(wkb.sql(bbox.format(a=plain)).collect())
    origin = _native(
        shapely.Point(0.0, 0.0), 3857
    )  # (OSS 4.2 takes no 27700 into a Python UDTF)
    geom = (
        "SELECT elevation_point FROM gbx_st_interpolateelevationgeom(array({a}), array(), 0.0, 0.0, "
        "'NONENCROACHING', {o}, 3, 3, 1.0, 1.0)"
    )
    rows = nat.sql(geom.format(a=native, o=origin)).collect()
    assert rows and {r["elevation_point"].getSrid() for r in rows} == {
        3857
    }  # the grid origin


# ---------------------------------------------------------------------------------------------------------------------
# gridx
# ---------------------------------------------------------------------------------------------------------------------


def test_bng_cells_are_geometry_in_27700(nat, wkb):
    assert _type(nat, "SELECT gbx_bng_centroid('TQ3080')") == "geometry(any)"
    geom, srid = _geometry(_one(nat, "SELECT gbx_bng_centroid('TQ3080')"))
    assert srid == 27700
    ref = _one(wkb, "SELECT gbx_bng_centroid('TQ3080')")
    assert bytes(ref) == shapely.to_wkb(geom)  # wkb mode: plain WKB, as it was
    assert _type(wkb, "SELECT gbx_bng_centroid('TQ3080')") == "binary"
    # a NULL or unreadable cell is NULL
    assert _one(nat, "SELECT gbx_bng_centroid(CAST(NULL AS STRING))") is None


def test_the_names_that_state_a_format_are_the_same_in_both_modes(nat, wkb):
    for session in (nat, wkb):
        assert _type(session, "SELECT gbx_bng_aswkb('TQ3080')") == "binary"
        assert _type(session, "SELECT gbx_bng_aswkt('TQ3080')") == "string"
        assert (
            _type(session, "SELECT gbx_quadbin_aswkb(5192650370358181887L)") == "binary"
        )
    assert bytes(_one(nat, "SELECT gbx_bng_aswkb('TQ3080')")) == bytes(
        _one(wkb, "SELECT gbx_bng_aswkb('TQ3080')")
    )
    assert _one(nat, "SELECT gbx_bng_aswkt('TQ3080')") == _one(
        wkb, "SELECT gbx_bng_aswkt('TQ3080')"
    )


def test_bng_chips_in_structs_and_arrays_are_geometry_in_27700(nat, wkb):
    call = f"gbx_bng_tessellate('{BNG_AREA}', 3)"
    t = _type(nat, f"SELECT {call}")
    assert t == "array<struct<cellid:string,core:boolean,chip:geometry(any)>>"
    got = _one(nat, f"SELECT {call}")
    ref = _one(wkb, f"SELECT {call}")
    assert [c["cellid"] for c in got] == [c["cellid"] for c in ref]
    assert [c["core"] for c in got] == [c["core"] for c in ref]
    for g, w in zip(got, ref):
        if g["chip"] is None:
            assert w["chip"] is None
        else:
            assert _same_geometry(g["chip"], w["chip"]) == 27700
    # the chip pair functions take those chips and return one
    for fn in ("gbx_bng_cellunion", "gbx_bng_cellintersection"):
        q = f"SELECT {fn}(c, c) FROM (SELECT explode({call}) AS c) LIMIT 1"
        assert _type(nat, q) == "struct<cellid:string,core:boolean,chip:geometry(any)>"
        row = _one(nat, q)
        assert row["chip"] is None or row["chip"].getSrid() == 27700


def test_the_chip_functions_take_a_binary_chip_and_a_native_chip_at_the_default_level_of_a_native_session(
    nat, wkb
):
    """A default level accepts every input form: a native session reading an older wkb-mode table passes BINARY chips, and the Python
    level (the native default of `gbx_bng_cellunion` and `gbx_bng_cellintersection`, whatever JAR is present) takes them, as it takes a
    native GEOMETRY chip, with the same answer."""
    from databricks.labs.gbx import _api

    call = f"gbx_bng_tessellate('{BNG_AREA}', 3, true)"
    native = "named_struct('cellid', c.cellid, 'core', c.core, 'chip', c.chip)"
    binary = (
        "named_struct('cellid', c.cellid, 'core', c.core, 'chip', st_asbinary(c.chip))"
    )
    for fn in ("gbx_bng_cellunion", "gbx_bng_cellintersection"):
        assert _api.chosen(nat)[fn][0] == "L3", "the native default is the Python level"
        got = {}
        for what, chip in (("native", native), ("binary", binary)):
            q = f"SELECT c.cellid AS cell, {fn}({chip}, {chip}) AS r FROM (SELECT explode({call}) AS c)"
            df = nat.sql(q)
            assert (
                df.schema["r"].dataType.simpleString()
                == "struct<cellid:string,core:boolean,chip:geometry(any)>"
            )
            got[what] = {r["cell"]: r["r"] for r in df.collect()}
        assert got["native"].keys() == got["binary"].keys() and got["native"]
        for cell, a in got["native"].items():
            b = got["binary"][cell]
            assert (a["cellid"], a["core"]) == (b["cellid"], b["core"]), cell
            if a["chip"] is None:
                assert b["chip"] is None, cell
            else:
                assert a["chip"].getSrid() == b["chip"].getSrid() == 27700, cell
                assert bytes(a["chip"].getBytes()) == bytes(b["chip"].getBytes()), cell


def test_bng_chip_aggregates_and_array_twins_return_geometry_in_27700(nat, wkb):
    tess = f"explode(gbx_bng_tessellate('{BNG_AREA}', 3))"
    for fn in ("gbx_bng_cellunion_agg", "gbx_bng_cellintersection_agg"):
        q = f"SELECT cellid, {fn}(c) AS g FROM (SELECT c.cellid AS cellid, c FROM (SELECT {tess} AS c)) GROUP BY cellid"
        df = nat.sql(q)
        assert df.schema["g"].dataType.simpleString() == "geometry(any)"
        got = {r["cellid"]: r["g"] for r in df.collect()}
        ref = {r["cellid"]: r["g"] for r in wkb.sql(q).collect()}
        assert set(got) == set(ref)
        for cell, g in got.items():
            if g is None:
                assert ref[cell] is None
            else:
                assert _same_geometry(g, ref[cell]) == 27700
    for fn in ("gbx_bng_cellunion_array", "gbx_bng_cellintersection_array"):
        q = f"SELECT {fn}(collect_list(c)) AS g FROM (SELECT {tess} AS c) WHERE c.cellid = 'TQ3080'"
        assert nat.sql(q).schema["g"].dataType.simpleString() == "geometry(any)"
        got, ref = _one(nat, q), _one(wkb, q)
        assert (got is None) == (ref is None)
        if got is not None:
            assert _same_geometry(got, ref) == 27700


def test_quadbin_cells_are_geometry_in_4326(nat, wkb):
    cell = "5192650370358181887L"
    for q in (
        f"SELECT gbx_quadbin_centroid({cell})",
        f"SELECT gbx_quadbin_cellunion(array({cell}))",
        f"SELECT gbx_quadbin_cellunion_agg(c) FROM VALUES ({cell}), (5192650370358181888L) t(c)",
    ):
        assert _type(nat, q) == "geometry(any)", q
        assert _geometry(_one(nat, q))[1] == 4326, q
        assert _type(wkb, q) == "binary", q
    poly = "POLYGON((11 42, 11.4 42, 11.4 42.4, 11 42))"
    q = f"SELECT gbx_quadbin_tessellate('{poly}', 8)"
    assert _type(nat, q) == "array<struct<cell:bigint,geom:geometry(any)>>"
    got, ref = _one(nat, q), _one(wkb, q)
    assert got and [c["cell"] for c in got] == [c["cell"] for c in ref]
    for g, w in zip(got, ref):
        assert _same_geometry(g["geom"], w["geom"]) == 4326


def test_a_custom_grid_cell_has_the_srid_of_its_grid_spec(nat, wkb):
    grid = "gbx_custom_grid(0, 1000, 0, 1000, 2, 100, 100, {srid})"
    q = "SELECT gbx_custom_centroid(5L, " + grid + ")"
    assert _type(nat, q.format(srid=27700)) == "geometry(any)"
    assert _geometry(_one(nat, q.format(srid=27700)))[1] == 27700
    assert _geometry(_one(nat, q.format(srid=3857)))[1] == 3857
    assert _geometry(_one(nat, q.format(srid=-1)))[1] == 0  # a grid with no CRS
    assert (
        _type(wkb, q.format(srid=27700)) == "binary"
    )  # wkb mode: plain bytes, no SRID
    assert _plain(_one(wkb, q.format(srid=27700)))[1] == 0


# ---------------------------------------------------------------------------------------------------------------------
# rasterx
# ---------------------------------------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def tiles(nat, wkb, tmp_path_factory):
    import rasterio
    from rasterio.transform import from_origin

    folder = tmp_path_factory.mktemp("output_forms")
    paths = {}
    for label, crs in (("bng", "EPSG:27700"), ("none", None)):
        path = str(folder / f"{label}.tif")
        kw = {} if crs is None else {"crs": crs}
        with rasterio.open(
            path,
            "w",
            driver="GTiff",
            height=10,
            width=10,
            count=1,
            dtype="float32",
            transform=from_origin(530000, 181000, 10, 10),
            **kw,
        ) as dst:
            dst.write(np.arange(100, dtype="float32").reshape(1, 10, 10))
        paths[label] = path
    return paths


def test_a_raster_bounding_box_has_the_raster_srid(nat, wkb, tiles):
    q = "SELECT gbx_rst_boundingbox(gbx_rst_fromfile('{p}'))"
    assert _type(nat, q.format(p=tiles["bng"])) == "geometry(any)"
    geom, srid = _geometry(_one(nat, q.format(p=tiles["bng"])))
    assert srid == 27700 and geom.bounds == (530000.0, 180900.0, 530100.0, 181000.0)
    ref = _one(wkb, q.format(p=tiles["bng"]))
    assert bytes(ref) == shapely.to_wkb(
        geom
    )  # wkb mode: plain WKB in the raster's CRS, as it was
    assert (
        _geometry(_one(nat, q.format(p=tiles["none"])))[1] == 0
    )  # a raster with no CRS


def test_raster_features_in_an_array_of_structs_have_the_raster_srid(nat, wkb, tiles):
    q = "SELECT gbx_rst_isoband(gbx_rst_fromfile('{p}'), array(10D, 50D, 90D))"
    t = _type(nat, q.format(p=tiles["bng"]))
    assert (
        t == "array<struct<geom_wkb:geometry(any),band:int,lower:double,upper:double>>"
    )
    got, ref = _one(nat, q.format(p=tiles["bng"])), _one(wkb, q.format(p=tiles["bng"]))
    assert got and len(got) == len(ref)
    for g, w in zip(got, ref):
        assert (g["band"], g["lower"], g["upper"]) == (
            w["band"],
            w["lower"],
            w["upper"],
        )
        assert _same_geometry(g["geom_wkb"], w["geom_wkb"]) == 27700
    assert {r["geom_wkb"].getSrid() for r in _one(nat, q.format(p=tiles["none"]))} == {
        0
    }


def test_engine_features_are_stamped_with_the_raster_srid_only_when_asked():
    """The GDAL engine rows (contour, polygonize) write ISO WKB; a native session asks for the raster's SRID."""
    from databricks.labs.gbx.engine import l3 as engine_l3

    wkb_ = shapely.to_wkb(shapely.box(0, 0, 1, 1))
    rows = list(engine_l3._stamped([(wkb_, 5.0), (None, 6.0)], 27700))
    assert rows[1] == (None, 6.0)
    assert rows[0][1] == 5.0 and rows[0][0] == _ewkb(shapely.box(0, 0, 1, 1), 27700)
    fn = MAN.functions["gbx_rst_contour"]

    class Res:
        error = None
        text = None
        features = [(wkb_, 5.0)]

    plain = engine_l3._value(fn, Res)
    assert plain == [{"geom_wkb": wkb_, "value": 5.0}]  # as it was
    stamped = engine_l3._value(fn, Res, 3857)
    assert stamped[0]["geom_wkb"] == _ewkb(shapely.box(0, 0, 1, 1), 3857)


# ---------------------------------------------------------------------------------------------------------------------
# the adapter itself
# ---------------------------------------------------------------------------------------------------------------------


def test_the_native_struct_has_non_null_fields_and_the_metadata_every_runtime_takes():
    """The struct contract: non-null ``srid``/``wkb`` and ``{"geometry": "true", "srid": "-1"}`` on ``wkb``, NULL rows NULL."""
    plan = _native_out.Plan("x", "input")
    arr = pa.array(
        [_ewkb(shapely.Point(1, 2), 4326), None, shapely.to_wkb(shapely.Point(3, 4))],
        pa.binary(),
    )
    out = _native_out.geometry_struct(arr, plan)
    assert (
        out.type.field("srid").type == pa.int32()
        and not out.type.field("srid").nullable
    )
    assert not out.type.field("wkb").nullable
    assert out.type.field("wkb").metadata == {b"geometry": b"true", b"srid": b"-1"}
    assert out.is_null().to_pylist() == [False, True, False]
    assert out.field("srid").null_count == 0 and out.field("wkb").null_count == 0
    assert out.to_pylist()[0]["srid"] == 4326 and out.to_pylist()[2]["srid"] == 0
    assert out.to_pylist()[1] is None


def test_the_adapter_on_nothing_all_nulls_and_a_slice():
    plan = _native_out.Plan("x", "fixed", 4326)
    assert len(_native_out.geometry_struct(pa.array([], pa.binary()), plan)) == 0
    nulls = _native_out.geometry_struct(pa.array([None, None], pa.binary()), plan)
    assert nulls.to_pylist() == [None, None] and nulls.field("wkb").null_count == 0
    rows = [_ewkb(shapely.Point(i, i), 3857) for i in range(5)]
    part = _native_out.geometry_struct(
        pa.array(rows, pa.binary()).slice(1, 3), _native_out.Plan("x", "input")
    )
    assert [r["srid"] for r in part.to_pylist()] == [3857] * 3
    assert shapely.from_wkb(part.to_pylist()[0]["wkb"]).x == 1.0
    large = _native_out.geometry_struct(
        pa.array(rows, pa.large_binary()), _native_out.Plan("x", "input")
    )
    assert len(large) == 5


def test_a_null_struct_with_bytes_in_its_geometry_child_is_a_null_struct():
    """A NULL struct row's children hold whatever the producer wrote: a binary child of b"" is no WKB, so it is NULL here, never
    parsed (a chip function given a NULL chip raised ``Unexpected EOF parsing WKB``)."""
    from pyspark.sql import types as T

    plan = _native_out.Plan("x", "fixed", 27700, fields=("chip",))
    dtype = T.StructType(
        [T.StructField("cellid", T.StringType()), T.StructField("chip", T.BinaryType())]
    )
    chip = _ewkb(shapely.Point(1, 2), 27700)
    arr = pa.StructArray.from_arrays(
        [pa.array(["a", "", "b"]), pa.array([chip, b"", None], pa.binary())],
        names=["cellid", "chip"],
        mask=pa.array([False, True, False]),
    )
    out = _native_out.adapt_array(arr, dtype, plan)
    assert out.is_null().to_pylist() == [False, True, False]
    rows = out.to_pylist()
    assert (
        rows[0]["chip"]["srid"] == 27700 and rows[1] is None and rows[2]["chip"] is None
    )


PARTIAL_Z = shapely.LineString([(15, 51, 5), (16, 52, float("nan"))])
NAN_Z_TEXT = (
    "gbx_x: a vertex has no Z (its Z is NaN), and a native GEOMETRY cannot hold NaN. Fix: give every vertex a Z, "
    'drop Z first with st_force2d, or register with geometry="wkb" to keep partial Z.'
)


def test_a_result_with_a_nan_z_is_refused_with_a_fix_by_the_adapter():
    """The partial-Z contract of gbx_st_setcrs / gbx_st_transformcrs (a vertex with no Z is NaN) cannot be a native value, so
    the adapter refuses it, for any function and any batch it is in."""
    plan = _native_out.Plan("gbx_x", "input")
    partial = _ewkb(PARTIAL_Z, 32633)
    ok_rows = [
        _ewkb(shapely.Point(1, 2), 4326),  # 2D
        _ewkb(shapely.Point(1, 2, 3), 4326),  # Z, whole
        _ewkb(shapely.LineString([(0, 0, 1), (1, 1, 2)]), 4326),
        shapely.to_wkb(
            shapely.Point(), flavor="iso"
        ),  # POINT EMPTY is NaN NaN in WKB: no Z, accepted as before
        None,
    ]
    assert len(_native_out.geometry_struct(pa.array(ok_rows, pa.binary()), plan)) == 5
    for rows in ([partial], ok_rows + [partial], [partial] + ok_rows):
        with pytest.raises(_native_out.NativeOutputError) as err:
            _native_out.geometry_struct(pa.array(rows, pa.binary()), plan)
        assert str(err.value) == NAN_Z_TEXT
    # a slice of a batch is judged as its own rows; a multi-geometry, a ZM and a big-endian partial Z are found too
    batch = pa.array(ok_rows + [partial], pa.binary())
    assert len(_native_out.geometry_struct(batch.slice(0, 4), plan)) == 4
    with pytest.raises(_native_out.NativeOutputError):
        _native_out.geometry_struct(batch.slice(4, 2), plan)
    multi = shapely.MultiPoint([(1, 2, 3), (4, 5, float("nan"))])
    zm = shapely.from_wkt("LINESTRING ZM (0 0 1 9, 1 1 NaN 9)")
    for g in (multi, zm):
        with pytest.raises(_native_out.NativeOutputError):
            _native_out.geometry_struct(pa.array([_ewkb(g, 4326)], pa.binary()), plan)
    big = shapely.to_wkb(PARTIAL_Z, flavor="iso", byte_order=0)
    with pytest.raises(_native_out.NativeOutputError):
        _native_out.geometry_struct(pa.array([big], pa.binary()), plan)


def test_the_nan_z_refusal_reaches_a_struct_field_and_a_table_function_row():
    from pyspark.sql import types as T

    plan = _native_out.Plan("gbx_x", "fixed", 27700, fields=("chip",))
    dtype = T.StructType([T.StructField("chip", T.BinaryType())])
    arr = pa.StructArray.from_arrays(
        [pa.array([_ewkb(PARTIAL_Z, 27700)], pa.binary())], names=["chip"]
    )
    with pytest.raises(_native_out.NativeOutputError, match="its Z is NaN"):
        _native_out.adapt_array(arr, dtype, plan)
    with pytest.raises(_native_out.NativeOutputError, match="its Z is NaN"):
        _native_out.geometry_object(
            _ewkb(PARTIAL_Z, 4326), _native_out.Plan("gbx_x", "input")
        )
    ok = _native_out.geometry_object(
        _ewkb(shapely.Point(1, 2, 3), 4326), _native_out.Plan("gbx_x", "input")
    )
    assert ok.getSrid() == 4326


def test_the_kernel_still_writes_the_nan_z_so_wkb_mode_is_unchanged():
    """Wkb mode is unchanged: the kernel's result keeps its NaN Z; only the native adapter refuses it."""
    from databricks.labs.gbx.pyvx import _crs

    out = _crs.st_setcrs(_ewkb(PARTIAL_Z, 4326), "EPSG:32633")
    g = shapely.from_wkb(out)
    assert shapely.has_z(g) and bool(
        np.isnan(shapely.get_coordinates(g, include_z=True)[:, 2]).any()
    )


def test_the_adapter_rules_on_an_arrow_array():
    ewkb = _ewkb(shapely.Point(1, 2), 3857)
    plain = shapely.to_wkb(shapely.Point(1, 2))
    arr = pa.array([ewkb, plain, None], pa.binary())
    fixed = _native_out.geometry_struct(arr, _native_out.Plan("x", "fixed", 27700))
    assert [r and r["srid"] for r in fixed.to_pylist()] == [27700, 27700, None]
    inp = _native_out.geometry_struct(arr, _native_out.Plan("x", "input"))
    assert [r and r["srid"] for r in inp.to_pylist()] == [3857, 0, None]
    with pytest.raises(_native_out.NativeOutputError, match='geometry="wkb"'):
        _native_out.geometry_struct(arr, _native_out.Plan("x", "target"))
    ok = _native_out.geometry_struct(
        pa.array([ewkb, None], pa.binary()), _native_out.Plan("x", "target")
    )
    assert ok.to_pylist()[0]["srid"] == 3857
    grid = pa.array(
        [{"srid": 4326}, {"srid": -1}, None], pa.struct([("srid", pa.int32())])
    )
    got = _native_out.geometry_struct(
        pa.array([plain, plain, plain], pa.binary()),
        _native_out.Plan("x", "grid", arg="grid", arg_pos=0),
        cols=[grid],
    )
    assert [r["srid"] for r in got.to_pylist()] == [4326, 0, 0]


def test_the_adapter_parses_no_geometry_and_builds_no_geometry_object(monkeypatch):
    """The Arrow path: EWKB to the two child arrays is numpy over the buffers (nothing parsed, no ``Geometry``)."""

    def refuse(*a, **k):
        raise AssertionError("a geometry was parsed or built")

    monkeypatch.setattr(_geom, "from_wkb", refuse)
    monkeypatch.setattr(shapely, "from_wkb", refuse)
    monkeypatch.setattr(_types.Geometry, "fromWKB", classmethod(refuse))
    monkeypatch.setattr(_native_out, "geometry_object", refuse)
    rows = [
        _ewkb(g, s)
        for g, s in ((SQUARE, 4326), (shapely.Point(1, 2), 3857), (ROUND, 27700))
    ]
    out = _native_out.geometry_struct(
        pa.array(rows + [None], pa.binary()), _native_out.Plan("x", "input")
    )
    assert [r and r["srid"] for r in out.to_pylist()] == [4326, 3857, 27700, None]
    # a struct and an array of structs the same
    plan = _native_out.Plan("x", "fixed", 27700, fields=("chip",))
    from pyspark.sql import types as T

    dtype = T.ArrayType(
        T.StructType(
            [
                T.StructField("cellid", T.StringType()),
                T.StructField("chip", T.BinaryType()),
            ]
        )
    )
    arr = pa.array(
        [[{"cellid": "a", "chip": rows[0]}, {"cellid": "b", "chip": None}], None, []],
        pa.list_(pa.struct([("cellid", pa.string()), ("chip", pa.binary())])),
    )
    got = _native_out.adapt_array(arr, dtype, plan).to_pylist()
    assert got[1] is None and got[2] == []
    assert (
        [c["cellid"] for c in got[0]] == ["a", "b"]
        and got[0][0]["chip"]["srid"] == 27700
        and got[0][1]["chip"] is None
    )


@pytest.mark.parametrize(
    "name,args",
    [
        (
            "gbx_st_makevalid",
            lambda: [pa.array([_ewkb(BOWTIE)], pa.binary())],
        ),  # a row function, per row
        ("gbx_bng_centroid", lambda: [pa.array(["TQ3080"])]),  # a pandas UDF
        (
            "gbx_quadbin_centroid",
            lambda: [pa.array([5192650370358181887], pa.int64())],
        ),  # a plain row UDF
        (
            "gbx_st_coverageinvalidedges_array",
            lambda: [
                pa.array(
                    [[_ewkb(shapely.box(0, 0, 2, 2)), _ewkb(shapely.box(1, 1, 3, 3))]],
                    pa.list_(pa.binary()),
                )
            ],
        ),  # an Arrow UDF
    ],
)
def test_a_registered_udf_returns_the_struct_without_building_a_geometry_object(
    name, args, monkeypatch
):
    """The Arrow body of each kind of UDF, called here: the result is the native struct and no Geometry is built."""
    from databricks.labs.gbx.manifest import resolve_ref

    fn = MAN.functions[name]
    spec = fn.levels["L3"]
    if "callable" in spec:
        f, rt = resolve_ref(spec["callable"]), spec["returns"]
    else:
        f, rt = resolve_ref(spec["variants"]["c0"]), None
    if hasattr(f, "form"):
        f = f.form("arrow")
    plan = _native_out.plan_for(fn)

    def refuse(*a, **k):
        raise AssertionError("a Geometry object was built")

    monkeypatch.setattr(_types.Geometry, "fromWKB", classmethod(refuse))
    monkeypatch.setattr(_native_out, "geometry_object", refuse)
    udf = _native_out.adapt_udf(f, plan, rt)
    out = udf.func(*args())
    assert pa.types.is_struct(out.type) and out.type.names == ["srid", "wkb"]
    row = out.to_pylist()[0]
    want = {"gbx_bng_centroid": 27700}.get(name, 4326)
    assert row["wkb"] and row["srid"] == want


def test_a_table_function_keeps_the_signature_of_its_handler():
    import inspect

    from pyspark.sql.functions import udtf

    @udtf(returnType="part: int, geom: binary")
    class Parts:
        def eval(self, geom, max_vertices=None, grid_size=None):
            yield (1, _ewkb(SQUARE, 4326))

    plan = _native_out.Plan("x", "input", fields=("geom",))
    adapted = _native_out.adapt_udtf(Parts, plan)
    sig = inspect.signature(adapted.func.eval)
    assert list(sig.parameters) == ["self", "geom", "max_vertices", "grid_size"]
    assert [f.dataType.simpleString() for f in adapted.returnType.fields] == [
        "int",
        "geometry(any)",
    ]
    rows = list(adapted.func().eval(None))
    assert rows[0][0] == 1 and rows[0][1].getSrid() == 4326


def test_a_native_registration_is_refused_with_a_fix_where_the_runtime_lacks_the_type(
    monkeypatch,
):
    monkeypatch.setattr(_native_out, "native_types_available", lambda: False)
    with pytest.raises(_native_out.NativeOutputError) as err:
        _native_out.adapt_udf(lambda x: x, _native_out.Plan("x", "input"), "binary")
    assert 'Fix: register with geometry="wkb"' in str(err.value)


def test_switching_the_mode_flips_the_type_of_a_geometry_function_and_back(
    native_spark,
):
    session = native_spark.newSession()
    session.conf.set("spark.sql.geospatial.enabled", "true")
    call = "SELECT gbx_bng_centroid('TQ3080')"
    for mode, want in (
        ("wkb", "binary"),
        ("native", "geometry(any)"),
        ("wkb", "binary"),
        ("native", "geometry(any)"),
    ):
        gbx.register(session, geometry=mode, only=["gbx_bng_centroid"])
        assert _type(session, call) == want, mode


def test_a_table_function_is_stamped_whether_its_eval_yields_or_returns_a_list_and_its_terminate_rows_are_geometry():
    from pyspark.sql.functions import udtf

    seen = []

    @udtf(returnType="n: int, geom: binary")
    class Lists:
        def eval(self, n):
            seen.append(
                _native_out.stamping()
            )  # a plain function: it runs when called, not when iterated
            return [(i, _ewkb(shapely.Point(i, i), 4326)) for i in range(n)]

        def terminate(self):
            seen.append(("terminate", _native_out.stamping()))
            yield (-1, _ewkb(shapely.Point(9, 9), 3857))

    plan = _native_out.Plan("x", "input", fields=("geom",))
    adapted = _native_out.adapt_udtf(Lists, plan)
    handler = adapted.func()
    rows = list(handler.eval(2)) + list(handler.terminate())
    assert seen == [True, ("terminate", True)]
    assert [r[0] for r in rows] == [0, 1, -1]
    assert [r[1].getSrid() for r in rows] == [4326, 4326, 3857]
    assert _native_out.stamping() is False  # nothing leaks out of the call
    # a rule that reads an argument cannot serve the rows of terminate(): refused with a Fix
    with pytest.raises(
        _native_out.NativeOutputError, match='Fix: register with geometry="wkb"'
    ):
        _native_out.adapt_udtf(
            Lists, _native_out.Plan("x", "arg", arg="n", arg_pos=0, fields=("geom",))
        )


def test_an_arg_rule_over_an_array_argument_takes_the_first_member_that_has_an_srid():
    plain = shapely.to_wkb(shapely.Point(1, 2))
    col = pa.array(
        [
            [
                plain,
                _ewkb(shapely.Point(1, 2), 3857),
                _ewkb(shapely.Point(1, 2), 4326),
            ],  # 3857: the first with one
            None,
            [],
            [plain, plain],
            [_ewkb(shapely.Point(1, 2), 27700)],
        ],
        pa.list_(pa.binary()),
    )
    plan = _native_out.Plan("x", "arg", arg="pts", arg_pos=0)
    got = _native_out.geometry_struct(
        pa.array([plain] * 5, pa.binary()), plan, cols=[col]
    )
    assert [r["srid"] for r in got.to_pylist()] == [3857, 0, 0, 0, 27700]
    # a list of native structs, a sliced list array and a large_list read the same
    structs = pa.array(
        [
            [{"srid": 0, "wkb": plain}, {"srid": 4326, "wkb": plain}],
            None,
            [{"srid": 3857, "wkb": plain}],
        ],
        pa.list_(pa.struct([("srid", pa.int32()), ("wkb", pa.binary())])),
    )
    assert _native_out._column_srids(structs).tolist() == [4326, 0, 3857]
    assert _native_out._column_srids(structs.slice(1, 2)).tolist() == [0, 3857]
    assert _native_out._column_srids(col.cast(pa.large_list(pa.binary()))).tolist() == [
        3857,
        0,
        0,
        0,
        27700,
    ]


def _custom_crs_raster(path):
    import rasterio
    from rasterio.transform import from_origin

    with rasterio.open(
        path, "w", driver="GTiff", height=4, width=4, count=1, dtype="float32",
        crs="+proj=tmerc +lat_0=0 +lon_0=3 +k=1 +x_0=0 +y_0=0 +ellps=GRS80 +units=m",
        transform=from_origin(1000, 2000, 10, 10),
    ) as dst:  # fmt: skip
        dst.write(np.arange(16, dtype="float32").reshape(1, 4, 4))
    return path


@pytest.mark.parametrize(
    "name,call",
    [
        ("gbx_rst_boundingbox", "gbx_rst_boundingbox(gbx_rst_fromfile('{p}'))"),
        (
            "gbx_rst_isoband",
            "gbx_rst_isoband(gbx_rst_fromfile('{p}'), array(2D, 8D, 14D))",
        ),
    ],
)
def test_a_raster_whose_crs_has_no_epsg_or_esri_code_is_refused_in_native_mode_and_kept_in_wkb_mode(
    nat, wkb, tmp_path, name, call
):
    """A native GEOMETRY cannot carry a CRS with no integer SRID, and GeoBrix does not drop one to make a call pass: the
    result is refused with the same Fix the readers and `gbx_st_transformcrs` give. A raster with no CRS at all keeps SRID 0
    (no refusal); wkb mode is as it was."""
    path = _custom_crs_raster(str(tmp_path / "tmerc.tif"))
    q = f"SELECT {call.format(p=path)}"
    with pytest.raises(Exception) as err:
        _one(nat, q)
    assert _native_out.no_srid_text(name) in str(err.value)
    assert 'Fix: register with geometry="wkb" to keep a CRS without an SRID.' in str(
        err.value
    )
    got = _one(wkb, q)  # wkb mode: plain WKB, as it was
    assert got is not None


def test_a_raster_with_no_crs_keeps_srid_0_in_native_mode(nat, tmp_path):
    import rasterio
    from rasterio.transform import from_origin

    path = str(tmp_path / "nocrs.tif")
    with rasterio.open(
        path, "w", driver="GTiff", height=4, width=4, count=1, dtype="float32",
        transform=from_origin(1000, 2000, 10, 10),
    ) as dst:  # fmt: skip
        dst.write(np.zeros((1, 4, 4), dtype="float32"))
    geom, srid = _geometry(
        _one(nat, f"SELECT gbx_rst_boundingbox(gbx_rst_fromfile('{path}'))")
    )
    assert srid == 0 and geom.bounds == (1000.0, 1960.0, 1040.0, 2000.0)


def test_the_engine_rows_refuse_a_crs_with_no_integer_code_only_in_a_native_session():
    """`gbx_rst_contour` and `gbx_rst_polygonize` run on the GDAL spec engine, whose result carries the input's SRID and whether its
    CRS has no integer code (the header it already opened). The stamping step refuses that in native mode, closes the feature
    stream it holds, and leaves wkb mode and an input with no CRS alone."""
    from databricks.labs.gbx.engine import l3 as engine_l3
    from databricks.labs.gbx.engine import run as engine_run

    closed = []

    class Stream:
        def close(self):
            closed.append(True)

    def res(srid, uncoded):
        return engine_run.Result(
            None, None, None, features=Stream(), srid=srid, crs_without_code=uncoded
        )

    for name in ("gbx_rst_contour", "gbx_rst_polygonize"):
        fn = MAN.functions[name]
        with _native_out.stamp():
            assert engine_l3._stamp_srid(fn, res(27700, False)) == 27700
            assert engine_l3._stamp_srid(fn, res(0, False)) == 0  # no CRS at all
            with pytest.raises(_native_out.NativeOutputError) as err:
                engine_l3._stamp_srid(fn, res(0, True))
        assert str(err.value) == _native_out.no_srid_text(name)
        assert (
            engine_l3._stamp_srid(fn, res(0, True)) == 0
        )  # wkb mode: no stamping, no refusal
    assert closed == [True, True]  # only the refused ones closed their stream


def test_the_raster_stamp_srid_is_the_integer_code_none_for_no_crs_and_a_refusal_for_the_rest():
    import rasterio.crs

    assert _native_out.raster_stamp_srid(None, "gbx_rst_x") is None
    assert (
        _native_out.raster_stamp_srid(rasterio.crs.CRS.from_epsg(32633), "x") == 32633
    )
    custom = rasterio.crs.CRS.from_string(
        "+proj=tmerc +lat_0=1 +lon_0=3 +k=1 +x_0=0 +y_0=0 +ellps=GRS80 +units=m"
    )
    with pytest.raises(
        _native_out.NativeOutputError,
        match="no integer SRID.*Fix: register with geometry",
    ):
        _native_out.raster_stamp_srid(custom, "gbx_rst_x")


def test_a_connect_client_return_type_kept_as_a_ddl_string_is_parsed():
    """Spark Connect keeps a UDTF return type given as DDL in an ``UnparsedDataType`` (a DataType with no fields): the row
    type of the native-mode table function is read from its text."""
    from pyspark.sql import types as T

    class UnparsedDataType(T.DataType):
        def __init__(self, data_type_string):
            self.data_type_string = data_type_string

    got = _native_out.as_datatype(UnparsedDataType("part INT, geom BINARY"))
    assert isinstance(got, T.StructType) and [f.name for f in got.fields] == [
        "part",
        "geom",
    ]
    assert isinstance(got["geom"].dataType, T.BinaryType)
    real = T.StructType([T.StructField("a", T.IntegerType())])
    assert _native_out.as_datatype(real) is real


def test_a_native_aggregate_returns_a_typed_arrow_scalar_not_a_dict():
    """A GROUPED_AGG arrow_udf hands the worker one value. A dict is inferred as nullable int64 fields, which DBR 17.3 cannot cast
    to the declared non-null struct (a Databricks run showed it); a pyarrow Scalar keeps the declared type.
    """
    from pyspark.sql import types as T

    ev = _native_out._eval_types()

    class Agg:
        evalType = ev["SQL_GROUPED_AGG_ARROW_UDF"]
        returnType = T.BinaryType()
        deterministic = True

        @staticmethod
        def func(col):
            return shapely.to_wkb(shapely.Point(1, 2))

    plan = _native_out.Plan("probe_agg", "fixed", 4326)
    udf = _native_out.adapt_udf(Agg, plan)
    out = udf.func(pa.array([b"x"], pa.binary()))
    assert isinstance(out, pa.Scalar), type(out)
    assert (
        out.type.field("srid").type == pa.int32()
        and not out.type.field("srid").nullable
    )
    assert out.as_py()["srid"] == 4326
