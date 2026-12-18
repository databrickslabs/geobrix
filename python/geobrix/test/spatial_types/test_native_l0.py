"""The native-mode SQL kernels (L0) of `gbx_st_crs`, `gbx_st_setcrs`, `gbx_st_makevalid` and
`gbx_h3_cell_bbox`, run on a real PySpark 4.2 session.

OSS Spark 4.2 has `st_srid`, `st_setsrid`, `st_asbinary`, `st_geomfromwkb` and `st_geogfromwkb` of the built-ins a kernel calls:
`gbx_st_crs` and `gbx_st_setcrs` run for real, and their answers equal the Python level's (the oracle rows do the same in
`test_family_cross_tier.py`, L0 native leg). The other two call `st_makevalid`, `st_envelope`, `st_xmin` and
the `h3_*` functions, which 4.2 lacks. Their ROUTING is tested here with stand-ins for those built-ins (a marker value, so a
row the built-in served differs from the Python level's answer); whether the built-in returns what the Python level does is
`docs/tests-dbr/python/native_kernels/test_native_sql_kernels.py` (a workspace).

Needs PySpark 4.2 with `spark.sql.geospatial.enabled=true`: `gbx:test:pyrx --spatial-types` runs it.
"""

import pytest

pytest.importorskip("shapely")
_types = pytest.importorskip("pyspark.sql.types")
if not hasattr(_types, "GeometryType"):
    pytest.skip("PySpark has no GEOMETRY type (needs 4.2)", allow_module_level=True)

import shapely  # noqa: E402

from databricks.labs.gbx import _api, manager, manifest  # noqa: E402
from databricks.labs.gbx.core import crs as gcrs  # noqa: E402

pytestmark = pytest.mark.spatial_types

MAN = manifest.load()
ERR = "<error>"


def _native(geom, srid=4326, **dims):
    """SQL text of a native GEOMETRY from a shapely geometry and an SRID (ISO WKB; Z and M kept)."""
    wkb = shapely.to_wkb(geom, flavor="iso", output_dimension=3)
    return f"st_setsrid(st_geomfromwkb(X'{wkb.hex()}'), {srid})"


POINT = shapely.Point(11.0, 42.0)
POINT_Z = shapely.Point(11.0, 42.0, 5.0)
# a point with M (ISO WKB type 2001): shapely cannot write M, so the bytes are spelled
POINT_M_WKB = bytes.fromhex(
    "01d1070000" + "00000000000026400000000000004540" + "0000000000000840"
)
POINT_M = f"st_setsrid(st_geomfromwkb(X'{POINT_M_WKB.hex()}'), 4326)"
BOWTIE = shapely.Polygon([(0, 0), (4, 4), (4, 0), (0, 4), (0, 0)])


def _force(spark, name, level):
    manager.register(
        spark, only=[name], geometry="native", _levels={name: (level, "-")}
    )


def _value(spark, sql):
    """The one value of a query: bytes of a native geometry as ``(srid, WKB)``, a struct as a tuple, ERR when it raises."""
    try:
        v = spark.sql(sql).collect()[0][0]
    except Exception:  # noqa: BLE001 - what the engine or a UDF refused
        return ERR
    if hasattr(v, "getSrid"):
        return (int(v.getSrid()), bytes(v.getBytes()))
    return tuple(v) if hasattr(v, "asDict") else v


def _both(spark, name, sql):
    """The same query at the SQL kernel and at the Python level."""
    _force(spark, name, "L3")
    py = _value(spark, sql)
    _force(spark, name, "L0")
    kernel = _value(spark, sql)
    return kernel, py


@pytest.fixture(autouse=True)
def _wkb_again(native_spark):
    yield
    manager.register(
        native_spark, geometry="wkb", only=[]
    )  # leave the shared session in wkb mode


# ------------------------------------------------------------------------------------------------ crs, for real


def _srid_samples():
    """SRIDs on both sides of the EPSG / ESRI line: the ends of every ESRI-only range, and EPSG codes across the registry."""
    esri = {int(c) for c in gcrs._esri_codes()}
    epsg = sorted(int(c) for c in gcrs._epsg_codes())
    only = esri - set(epsg)
    ends = {c for c in only if c - 1 not in only or c + 1 not in only}
    return sorted(ends | set(epsg[:: max(1, len(epsg) // 120)]) | {4326, 3857, 27700})


def test_the_crs_kernel_names_the_same_authority_as_the_python_level_for_every_sampled_srid(
    native_spark,
):
    """`gbx_st_crs` at L0 writes ESRI:<n> for an ESRI-only code and EPSG:<n> otherwise: the Python level's rule (the PROJ
    registries), over the ends of every ESRI-only range and a spread of EPSG codes the native type accepts.
    """
    spark = native_spark
    accepted = []
    for n in _srid_samples():
        try:
            spark.sql(f"SELECT st_srid({_native(POINT, n)})").collect()
            accepted.append(n)
        except (
            Exception
        ):  # noqa: BLE001 - a code the native type does not know cannot be a value
            continue
    assert len(accepted) > 150
    rows = " UNION ALL ".join(
        f"SELECT {n} AS n, {_native(POINT, n)} AS g" for n in accepted
    )
    spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW crs_samples AS {rows}")
    out = {}
    for level in ("L3", "L0"):
        _force(spark, "gbx_st_crs", level)
        out[level] = {
            r["n"]: r["c"]
            for r in spark.sql(
                "SELECT n, gbx_st_crs(g) AS c FROM crs_samples"
            ).collect()
        }
    assert out["L0"] == out["L3"]
    assert any(v.startswith("ESRI:") for v in out["L0"].values())
    assert any(v.startswith("EPSG:") for v in out["L0"].values())


def test_the_crs_kernel_gives_null_for_no_srid_and_for_null(native_spark):
    spark = native_spark
    _force(spark, "gbx_st_crs", "L0")
    assert _value(spark, f"SELECT gbx_st_crs({_native(POINT, 0)})") is None
    assert _value(spark, "SELECT gbx_st_crs(CAST(NULL AS GEOMETRY(ANY)))") is None


# ---------------------------------------------------------------------------------------------- setcrs, for real


@pytest.mark.parametrize(
    "crs",
    [
        "'EPSG:3857'",
        "'epsg:27700'",
        "'3857'",
        "3857",  # an INT: the SQL function takes STRING, and Spark casts
        "'ESRI:54008'",  # ESRI: the kernel hands it to the Python level
        "'54008'",
        "'EPSG:54008'",  # no EPSG code: the Python level refuses, so does the kernel
        "'OGC:CRS84'",  # no integer code: refused
        "'EPSG:99999'",  # unknown
        "0",
        "' EPSG:3857'",
        "'EPSG:004326'",  # leading zeros after the authority: Python refuses it, so the kernel hands it over
        "'0004326'",  # a bare number with leading zeros: both stamp 4326
        "NULL",
    ],
)
def test_setcrs_kernel_stamps_what_the_python_level_stamps_or_refuses_what_it_refuses(
    native_spark, crs
):
    spark = native_spark
    kernel, py = _both(
        spark, "gbx_st_setcrs", f"SELECT gbx_st_setcrs({_native(POINT)}, {crs})"
    )
    assert kernel == py, (crs, kernel, py)


def _plan(spark, sql):
    """The optimized plan of a query as text."""
    return spark.sql(sql)._jdf.queryExecution().optimizedPlan().toString()


def test_setcrs_with_a_literal_crs_folds_to_one_branch_and_the_python_call_of_a_served_row_gets_null(
    native_spark,
):
    """A literal CRS the kernel does not serve folds the built-in away (the plan holds the Python function alone). One it
    serves keeps both branches (the dimension check reads the geometry, which no constant folds), and the Python function
    is called with NULL for the geometry of a row the built-in serves: the `if` the kernel puts around it.
    """
    spark = native_spark
    _force(spark, "gbx_st_setcrs", "L0")
    # a geometry that is not a constant, or the optimizer folds the built-in's answer too
    wkb = shapely.to_wkb(POINT).hex()
    rows = f"(SELECT st_setsrid(st_geomfromwkb(X'{wkb}'), CASE WHEN id >= 0 THEN 4326 ELSE 3857 END) AS g FROM range(3))"
    routed = _plan(spark, f"SELECT gbx_st_setcrs(g, 'ESRI:54008') FROM {rows}")
    served = _plan(spark, f"SELECT gbx_st_setcrs(g, 'EPSG:3857') FROM {rows}")
    # (the query's own `st_setsrid`, which builds the input, is one call of each plan; the kernel's built-in is the other)
    assert "ArrowEvalPython" in routed and routed.count("stGeomSetSrid") == 1, routed
    assert (
        served.count("stGeomSetSrid") == 2 and "gbx__l3_st_setcrs(if (" in served
    ), served


def test_setcrs_keeps_z_and_drops_m_as_the_python_level_does(native_spark):
    spark = native_spark
    for g in (_native(POINT_Z), POINT_M):
        kernel, py = _both(spark, "gbx_st_setcrs", f"SELECT gbx_st_setcrs({g}, 3857)")
        assert kernel == py != ERR


# ------------------------------------------------------------------------- routing, with stand-ins for the built-ins 4.2 lacks
#
# The built-ins `st_makevalid`, `st_envelope`, `st_xmin`..`st_ymax`, `h3_centeraswkb` and `h3_boundaryaswkb`
# are not in OSS Spark 4.2. A stand-in is a temporary SQL function of the same name that returns a MARKER, so a row the kernel
# serves with the built-in differs from the Python level's answer, and a row it routes to Python equals it. What the product's
# own function returns is judged on a workspace (`docs/tests-dbr/python/native_kernels/test_native_sql_kernels.py`); this tests which rows reach it.

_SQUARE = shapely.to_wkb(shapely.box(0, 0, 2, 2), flavor="iso")
STAND_INS = {
    "st_makevalid": "(g GEOMETRY(ANY)) RETURNS GEOMETRY(ANY) RETURN st_setsrid(g, 3857)",
    "st_envelope": "(g GEOMETRY(ANY)) RETURNS GEOMETRY(ANY) RETURN st_setsrid(g, 4269)",
    "st_xmin": "(g GEOMETRY(ANY)) RETURNS DOUBLE RETURN CAST(st_srid(g) AS DOUBLE)",
    "st_ymin": "(g GEOMETRY(ANY)) RETURNS DOUBLE RETURN CAST(st_srid(g) + 1 AS DOUBLE)",
    "st_xmax": "(g GEOMETRY(ANY)) RETURNS DOUBLE RETURN CAST(st_srid(g) + 2 AS DOUBLE)",
    "st_ymax": "(g GEOMETRY(ANY)) RETURNS DOUBLE RETURN CAST(st_srid(g) + 3 AS DOUBLE)",
    "h3_centeraswkb": "(c BIGINT) RETURNS BINARY RETURN X'0101000000000000000000F03F0000000000000040'",
    "h3_boundaryaswkb": f"(c BIGINT) RETURNS BINARY RETURN X'{_SQUARE.hex()}'",
    "h3_isvalid": "(c BIGINT) RETURNS BOOLEAN RETURN c <> 7",  # 7 stands for an id H3 refuses
}


@pytest.fixture
def stand_ins(native_spark):
    for name, rest in STAND_INS.items():
        native_spark.sql(f"CREATE OR REPLACE TEMPORARY FUNCTION {name}{rest}")
    yield native_spark
    for name in STAND_INS:
        native_spark.sql(f"DROP TEMPORARY FUNCTION IF EXISTS {name}")


def _xy(value):
    """``(srid, x, y)`` of a native result that holds one point."""
    srid, wkb = value
    pt = shapely.from_wkb(wkb)
    return srid, pt.x, pt.y


@pytest.mark.parametrize("level", ["", ", NULL", ", 'linework'", ", 'LINEWORK'"])
def test_makevalid_kernel_serves_the_default_level_in_the_built_in(stand_ins, level):
    sql = f"SELECT gbx_st_makevalid({_native(BOWTIE)}{level})"
    kernel, py = _both(stand_ins, "gbx_st_makevalid", sql)
    assert (
        kernel[0] == 3857 and py[0] == 4326
    )  # the stand-in's marker, the repair's own SRID


@pytest.mark.parametrize("level", [", 'ogc'", ", 'structure'", ", 'bogus'", ", ''"])
def test_makevalid_kernel_routes_the_other_levels_and_a_bad_one_to_python(
    stand_ins, level
):
    sql = f"SELECT gbx_st_makevalid({_native(BOWTIE)}{level})"
    kernel, py = _both(stand_ins, "gbx_st_makevalid", sql)
    assert kernel == py


@pytest.mark.parametrize("geom", [_native(POINT_Z), POINT_M], ids=["z", "m"])
def test_makevalid_kernel_routes_a_z_or_m_geometry_to_python(stand_ins, geom):
    """The built-in drops Z (a workspace run showed it), the Python level keeps it: a geometry with Z or M is the Python
    level's, so the answers are the same."""
    sql = f"SELECT gbx_st_makevalid({geom})"
    kernel, py = _both(stand_ins, "gbx_st_makevalid", sql)
    assert kernel == py and py[0] == 4326


def test_makevalid_of_null_is_null(stand_ins):
    _force(stand_ins, "gbx_st_makevalid", "L0")
    assert (
        _value(stand_ins, "SELECT gbx_st_makevalid(CAST(NULL AS GEOMETRY(ANY)))")
        is None
    )


H3 = 613196570331971583  # the H3 cell of the oracle rows (resolution 8, San Francisco)


@pytest.mark.parametrize(
    "args,marker",
    [
        (
            "",
            (0.0, 1.0, 2.0, 3.0),
        ),  # the default: centroids; the stand-in's point has SRID 0
        (", 4326", (0.0, 1.0, 2.0, 3.0)),
        (", NULL", (0.0, 1.0, 2.0, 3.0)),
        (", 4326, 'centroids'", (0.0, 1.0, 2.0, 3.0)),
        (", 4326, ''", (0.0, 1.0, 2.0, 3.0)),
        (", 4326, NULL", (0.0, 1.0, 2.0, 3.0)),
        (
            ", 4326, 'spatial_envelope'",
            (4269.0, 4270.0, 4271.0, 4272.0),
        ),  # the stand-in envelope has SRID 4269
        (
            ", 4326, 'whole'",
            (4269.0, 4270.0, 4271.0, 4272.0),
        ),  # any mode but centroids is the cell boundary, as in Python
        (", 4326, 'centroids', 0, NULL", (0.0, 1.0, 2.0, 3.0)),
        (", 4326, 'centroids', NULL", (0.0, 1.0, 2.0, 3.0)),
    ],
)
def test_cell_bbox_kernel_serves_the_default_crs_and_no_padding_in_the_built_ins(
    stand_ins, args, marker
):
    _force(stand_ins, "gbx_h3_cell_bbox", "L0")
    got = _value(stand_ins, f"SELECT gbx_h3_cell_bbox({H3}{args})")
    assert got == marker, (args, got)


@pytest.mark.parametrize(
    "args",
    [
        ", 3857",
        ", 4326, 'centroids', 1",
        ", 4326, 'spatial_envelope', 2",
        ", 4326, 'centroids', 0, 'EPSG:3857'",
        ", 4326, 'spatial_envelope', 0, 'EPSG:4326'",
    ],
)
def test_cell_bbox_kernel_routes_another_crs_or_a_padded_cell_to_python(
    stand_ins, args
):
    sql = f"SELECT gbx_h3_cell_bbox({H3}{args})"
    kernel, py = _both(stand_ins, "gbx_h3_cell_bbox", sql)
    assert kernel == py and kernel != ERR and kernel[0] not in (0.0, 4269.0)


@pytest.mark.parametrize("args", ["", ", 4326, 'spatial_envelope'"])
def test_cell_bbox_kernel_routes_an_invalid_cell_id_to_python(stand_ins, args):
    """A Databricks run showed the boxing built-ins answer for an id that H3 does not accept (the Python level raises), so the
    kernel serves a cell only when ``h3_isvalid`` says so; any other id is the Python level's.
    """
    sql = f"SELECT gbx_h3_cell_bbox(7{args})"
    kernel, py = _both(stand_ins, "gbx_h3_cell_bbox", sql)
    assert kernel == py == ERR


def test_cell_bbox_of_null_is_null(stand_ins):
    _force(stand_ins, "gbx_h3_cell_bbox", "L0")
    assert _value(stand_ins, "SELECT gbx_h3_cell_bbox(CAST(NULL AS BIGINT))") is None


# --------------------------------------------------------------------------------------------- the native default


def test_a_native_session_takes_the_kernels_as_its_default_where_they_can_be_created(
    native_spark,
):
    """The three kernels that take a GEOMETRY and the cell box are the defaults of a native session (`NATIVE_PREFERENCE`). This
    local session lacks two built-ins (`st_makevalid`, `h3_*`), so those two kernels fail to create and the Python level serves
    them, with the reason; the workspace tests run them as kernels."""
    names = [
        "gbx_st_crs",
        "gbx_st_setcrs",
        "gbx_st_makevalid",
        "gbx_h3_cell_bbox",
    ]
    out = manager.register(native_spark, only=names, geometry="native")
    got = {n: out[n].level for n in names}
    assert got["gbx_st_crs"] == "L0" and got["gbx_st_setcrs"] == "L0", got
    assert got["gbx_st_makevalid"] == "L3" and got["gbx_h3_cell_bbox"] == "L3", got
    forced = manager.register(
        native_spark,
        only=["gbx_st_crs"],
        geometry="native",
        _levels={"gbx_st_crs": ("L0", "-")},
    )
    assert forced["gbx_st_crs"].level == "L0"


def test_a_wkb_session_registers_no_native_kernel(native_spark):
    names = ["gbx_st_crs", "gbx_st_setcrs", "gbx_st_makevalid"]
    out = manager.register(native_spark, only=names, geometry="wkb")
    assert {n: out[n].level for n in names} == {n: "L3" for n in names}
    manager.register(
        native_spark, only=names, geometry="native"
    )  # leave the fixture's session as it was found


def test_the_cell_box_kernel_serves_a_wkb_session_too(stand_ins):
    """It takes a cell id and returns doubles: it is a level of a `wkb` session as of a native one, forced the same way."""
    spark = stand_ins
    manager.register(
        spark,
        only=["gbx_h3_cell_bbox"],
        geometry="wkb",
        _levels={"gbx_h3_cell_bbox": ("L0", "-")},
    )
    try:
        assert _api.chosen(spark)["gbx_h3_cell_bbox"][0] == "L0"
        assert _value(spark, f"SELECT gbx_h3_cell_bbox({H3})") == (
            0.0,
            1.0,
            2.0,
            3.0,
        )  # the stand-ins' marker
        assert _value(
            spark, f"SELECT gbx_h3_cell_bbox({H3}, 4326, 'spatial_envelope')"
        ) == (4269.0, 4270.0, 4271.0, 4272.0)
        py = _value(
            spark, f"SELECT gbx_h3_cell_bbox({H3}, 3857)"
        )  # another CRS: the Python level, in this mode too
        assert py[0] == pytest.approx(-13627539.595623404, abs=1e-3)
    finally:
        manager.register(spark, only=["gbx_h3_cell_bbox"], geometry="wkb")


def test_the_cell_box_kernel_serves_every_argument_the_python_function_takes(stand_ins):
    """Per parameter of `gbx_h3_cell_bbox`: srid (4326 or NULL, else Python), mode (centroids, NULL or '' the centre; any other
    string the boundary, as Python reads it), kring_pad (0 or NULL, else Python), out_crs (NULL, else Python). The tests above
    pin each; this one pins that no combination is left to chance: the rows of the product of the four, kernel against the
    rule, and a row the kernel does not serve equals the Python level's."""
    spark = stand_ins
    _force(spark, "gbx_h3_cell_bbox", "L3")
    for srid in ("NULL", "4326", "3857"):
        for mode in ("NULL", "''", "'centroids'", "'spatial_envelope'", "'x'"):
            for pad in ("NULL", "0", "1"):
                for out in ("NULL", "'EPSG:4326'"):
                    sql = f"SELECT gbx_h3_cell_bbox({H3}, {srid}, {mode}, {pad}, {out})"
                    _force(spark, "gbx_h3_cell_bbox", "L3")
                    py = _value(spark, sql)
                    _force(spark, "gbx_h3_cell_bbox", "L0")
                    kernel = _value(spark, sql)
                    served = (
                        srid in ("NULL", "4326")
                        and pad in ("NULL", "0")
                        and out == "NULL"
                    )
                    if served:
                        centre = mode in ("NULL", "''", "'centroids'")
                        want = (
                            (0.0, 1.0, 2.0, 3.0)
                            if centre
                            else (4269.0, 4270.0, 4271.0, 4272.0)
                        )
                        assert kernel == want, (sql, kernel)
                    else:
                        assert kernel == py != ERR, (sql, kernel, py)


# ---------------------------------------------------------------------------------- crs: the EPSG range, in SQL


def _crs_by_level(spark, srids):
    """``{srid: (kernel, python)}`` of `gbx_st_crs` over a view of one point per SRID the native type knows (an SRID in a view,
    not in a constant, is how a real column reaches the function; a constant geometry is read on the driver).
    """
    known = []
    for n in srids:
        try:
            spark.sql(f"SELECT st_srid({_native(POINT, n)})").collect()
            known.append(n)
        except (
            Exception
        ):  # noqa: BLE001 - a code the type does not accept cannot be a value
            continue
    if not known:
        return {}
    rows = " UNION ALL ".join(
        f"SELECT {n} AS n, {_native(POINT, n)} AS g" for n in known
    )
    spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW crs_by_level AS {rows}")
    out = {}
    for level in ("L3", "L0"):
        _force(spark, "gbx_st_crs", level)
        out[level] = {
            r["n"]: r["c"]
            for r in spark.sql(
                "SELECT n, gbx_st_crs(g) AS c FROM crs_by_level"
            ).collect()
        }
    return {n: (out["L0"][n], out["L3"][n]) for n in known}


def test_the_crs_kernel_labels_the_epsg_range_in_sql_up_to_its_last_code(native_spark):
    got = _crs_by_level(native_spark, [1024, 4326, 32766, 32767])
    assert 4326 in got
    for n, (kernel, py) in got.items():
        assert kernel == py, (n, kernel, py)
    assert got[4326][0] == "EPSG:4326"


def test_the_crs_kernel_gives_python_s_label_for_an_esri_code_inside_the_range_and_for_every_code_above_it(
    native_spark,
):
    """The boundary: 32767 is the last code the SQL serves; 32768 and above is the Python level's, and so is an ESRI-only code
    inside the range (ESRI has 34 below 32768, from 2181). A code above the range the native type accepts: `ESRI:54008`,
    `ESRI:102100`, `ESRI:37001`, and `EPSG:900913`, the one EPSG code above it."""
    want = {
        2181: "ESRI:2181",
        4305: "ESRI:4305",
        32060: "ESRI:32060",
        37001: "ESRI:37001",
        54008: "ESRI:54008",
        102100: "ESRI:102100",
        900913: "EPSG:900913",
    }
    got = _crs_by_level(native_spark, [*want, 32767, 32768])
    assert {n for n in want} & set(
        got
    ), "the native type accepts none of the codes: the test says nothing"
    for n, (kernel, py) in got.items():
        assert kernel == py, (n, kernel, py)
        if n in want:
            assert kernel == want[n], n


def test_a_forced_kernel_that_cannot_be_created_says_why(native_spark, monkeypatch):
    """A kernel whose built-in is missing on the runtime is refused when forced and replaced, with the reason, when not. The
    missing built-in is made so here (the kernel's text calls a function that does not exist), so the test holds on any
    PySpark, whether or not it has `st_makevalid`."""
    from databricks.labs.gbx.manager import sqlwrap

    real = sqlwrap.sql_kernel
    monkeypatch.setattr(
        sqlwrap,
        "sql_kernel",
        lambda fn, native=False: real(fn, native).replace(
            "st_makevalid(", "st_makevalid_that_is_not_there("
        ),
    )
    with pytest.raises(RuntimeError, match="gbx_st_makevalid: forced L0 failed"):
        _force(native_spark, "gbx_st_makevalid", "L0")
    # unforced, the manager falls back to the Python level and says so
    out = manager.register(
        native_spark,
        only=["gbx_st_makevalid"],
        geometry="native",
        _prefer={"gbx_st_makevalid": "L0"},
    )
    assert out["gbx_st_makevalid"].level == "L3"
    assert any(
        "SQL expression level unavailable" in r for r in out["gbx_st_makevalid"].reasons
    )


# ------------------------------------------------------------------------------------- the dimension class of a WKB


def _class_of(spark, blobs):
    """`gbx__wkb_class` (inlined, as the kernels have it) over each blob: ``{name: class}``."""
    from databricks.labs.gbx.uc import sqlbody

    helpers = MAN.functions["gbx_st_setcrs"].levels["L0"]["sql_helpers"]
    expr = sqlbody.inlined("{q}gbx__wkb_class(w)", sqlbody.in_dependency_order(helpers))
    assert "transform(array(" not in expr
    rows = ", ".join(f"('{n}', X'{b.hex()}')" for n, b in blobs.items())
    got = spark.sql(f"SELECT n, {expr} AS c FROM VALUES {rows} AS t(n, w)").collect()
    return {r["n"]: r["c"] for r in got}


def _iso_point(code, n, big=False):
    import struct

    end = ">" if big else "<"
    head = bytes([0 if big else 1]) + struct.pack(end + "I", code)
    return head + struct.pack(end + "d" * n, *[float(i + 1) for i in range(n)])


def test_the_wkb_class_is_read_from_either_byte_order_and_is_null_for_a_header_it_does_not_know(
    native_spark,
):
    blobs = {
        "le2d": _iso_point(1, 2),
        "lez": _iso_point(1001, 3),
        "lem": _iso_point(2001, 3),
        "lezm": _iso_point(3001, 4),
        "be2d": _iso_point(1, 2, big=True),
        "bez": _iso_point(1001, 3, big=True),
        "bem": _iso_point(2001, 3, big=True),
        "bezm": _iso_point(3001, 4, big=True),
        "poly_le_z": _iso_point(
            1003, 3
        ),  # the type code of a polygon Z: the class is its high byte too
        "ewkb_z_flag": bytes([1])
        + bytes.fromhex("01000080")
        + bytes(24),  # an EWKB Z flag: no class a kernel serves
        "bad_order": bytes([7]) + bytes(20),
        "short": bytes([1, 1]),
    }
    got = _class_of(native_spark, blobs)
    assert got["le2d"] == got["be2d"] == 0
    assert got["lez"] == got["bez"] == got["poly_le_z"] == 3
    assert got["lem"] == got["bem"] == 7
    assert got["lezm"] == got["bezm"] == 11
    assert got["bad_order"] is None and got["short"] is None
    # an EWKB-flagged header (the Z flag is a high bit of the type word) is no ISO class: NULL, which no kernel serves
    assert got["ewkb_z_flag"] is None


def test_the_wkb_class_of_a_native_value_comes_from_the_iso_type_word_st_asbinary_writes(
    native_spark,
):
    spark = native_spark
    rows = {
        "2d": _native(POINT),
        "z": _native(POINT_Z),
        "m": POINT_M,
        "mixed_z": _native(shapely.MultiPoint([(1.0, 2.0, 3.0), (4.0, 5.0, 6.0)])),
    }
    from databricks.labs.gbx.uc import sqlbody

    helpers = MAN.functions["gbx_st_setcrs"].levels["L0"]["sql_helpers"]
    expr = sqlbody.inlined(
        "{q}gbx__wkb_class(st_asbinary(g))", sqlbody.in_dependency_order(helpers)
    )
    values = " UNION ALL ".join(f"SELECT '{n}' AS n, {g} AS g" for n, g in rows.items())
    got = {
        r["n"]: r["c"]
        for r in spark.sql(f"SELECT n, {expr} AS c FROM ({values})").collect()
    }
    assert got == {"2d": 0, "z": 3, "m": 7, "mixed_z": 3}


# --------------------------------------------------------------------------------------------- the input contract of the default


def _error(spark, sql):
    try:
        spark.sql(sql).collect()
    except Exception as exc:  # noqa: BLE001 - the analysis error is what is asserted
        return str(exc)
    return None


def test_a_native_default_kernel_refuses_binary_string_and_geography_at_analysis_with_the_type_mismatch(
    native_spark,
):
    """A native default takes a GEOMETRY. WKB, WKT and a GEOGRAPHY fail at query analysis with Spark's own error, class
    `DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION` ("cannot cast "BINARY" to "GEOMETRY(ANY)""), and not a GeoBrix Fix; there is no
    implicit cast from GEOGRAPHY. The conversions work, and keep the SRID."""
    manager.register(
        native_spark, only=["gbx_st_crs"], geometry="native"
    )  # the default
    assert _api.chosen(native_spark)["gbx_st_crs"][0] == "L0"
    wkb = shapely.to_wkb(POINT)
    for label, arg, source in (
        ("BINARY", f"X'{wkb.hex()}'", "BINARY"),
        ("STRING", "'POINT (11 42)'", "STRING"),
        ("GEOGRAPHY", f"st_geogfromwkb(X'{wkb.hex()}')", "GEOGRAPHY(4326)"),
    ):
        text = _error(native_spark, f"SELECT gbx_st_crs({arg})")
        assert text is not None, label
        assert "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION" in text, (label, text[:300])
        assert f'cannot cast "{source}" to "GEOMETRY(ANY)"' in text, (label, text[:300])
        assert "Fix:" not in text  # Spark's error, not a GeoBrix one
    geog = f"st_geogfromwkb(X'{wkb.hex()}')"
    # (st_geomfromtext is a Databricks built-in that OSS Spark 4.2 lacks: the workspace tests convert WKT)
    ok = {
        "from WKB": f"gbx_st_crs(st_geomfromwkb(X'{wkb.hex()}', 4326))",
        "from GEOGRAPHY (cast)": f"gbx_st_crs(CAST({geog} AS GEOMETRY(4326)))",
        "from GEOGRAPHY (its SRID)": f"gbx_st_crs(st_geomfromwkb(st_asbinary({geog}), st_srid({geog})))",
    }
    for label, expr in ok.items():
        assert _value(native_spark, f"SELECT {expr}") == "EPSG:4326", label


def test_the_python_level_still_takes_every_form_in_a_native_session(native_spark):
    """The default is a kernel that takes a GEOMETRY; the Python level (forced, or where the kernel cannot be created) takes the
    other forms too."""
    _force(native_spark, "gbx_st_crs", "L3")
    wkb = shapely.to_wkb(POINT)
    for arg in (
        f"X'{wkb.hex()}'",
        "'POINT (11 42)'",
        f"st_geogfromwkb(X'{wkb.hex()}')",
    ):
        assert _error(native_spark, f"SELECT gbx_st_crs({arg})") is None, arg
