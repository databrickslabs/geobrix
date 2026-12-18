"""The writer's plan over a schema (no Spark): refusals (spec test 10), edges (test 11), coverings, CRS text,
the WKB frame of a *_gbx vector reader, and the destination rules (Review Focus 4)."""

import json

import pyproj
import pytest

from databricks.labs.gbx.core.crs import crs_equal
from databricks.labs.gbx.geoparquet._caps import DBR18_CAPS, DBR19_CAPS, StaticCaps
from databricks.labs.gbx.geoparquet._write import (
    FieldInfo,
    WriteOptions,
    aggregate_requests,
    check_destination,
    plan_write,
    srid0_crs_policy,
)
from databricks.labs.gbx.geoparquet.errors import GeoParquetError

ALL = StaticCaps()
PJ_LCC = json.dumps(
    pyproj.CRS(
        "+proj=lcc +lat_1=33.5 +lat_2=44.7 +lat_0=38.2 +lon_0=-95.3 +datum=NAD83"
    ).to_json_dict()
)


def fi(name, t, edges=None, crs=None, covering_of=None, **kw):
    meta = {}
    if edges or crs:
        meta = {"geoparquet": {"version": "2.0.0", "edges": edges or "planar", "crs": crs, "orientation": None,
                               "encoding": "WKB"}}  # fmt: skip
    if covering_of:
        meta = {"geoparquet": {"covering_of": covering_of}}
    return FieldInfo(name, t, meta, **kw)


def plan(fields, agg=None, caps=ALL, **opts):
    return plan_write(fields, WriteOptions(**opts), agg or {}, caps)


@pytest.mark.parametrize(
    "fields, opts, match",
    [
        ([fi("g", "geometry(any)")], {}, r"GEOMETRY\(ANY\).*Fix: st_setsrid\(g, <n>\)"),
        (
            [fi("g", "geometry(4326)"), fi("bbox", "struct<xmin:double>")],
            {},
            "column bbox is in the input",
        ),
        ([fi("id", "int")], {}, "no GEOMETRY or GEOGRAPHY column"),
        ([fi("g", "geometry(4326)")], {"compression": "lz4"}, "compression='lz4'"),
        ([fi("g", "geometry(4326)")], {"mode": "append"}, "mode='append'"),
        ([fi("g", "geometry(4326)")], {"version": "3.0"}, "version='3.0'"),
        (
            [fi("g", "geometry(4326)")],
            {"geometry_cols": ("h",)},
            "geometry_cols names h",
        ),
        (
            [fi("g", "geometry(4326)")],
            {"max_records_per_file": 0},
            "max_records_per_file",
        ),
        ([fi("g", "geometry(4326)")], {"row_group_bytes": True}, "row_group_bytes"),
        ([fi("g", "geometry(4326)")], {"bbox_type": "half"}, "bbox_type='half'"),
    ],
)
def test_writer_refusals(fields, opts, match):
    with pytest.raises(GeoParquetError, match=match):
        plan(fields, **opts)


def test_geometry_any_is_refused_before_any_aggregate_or_write():
    # GEOMETRY(ANY) never reaches the aggregate: the plan refuses it from the schema alone.
    with pytest.raises(GeoParquetError, match=r"column g is GEOMETRY\(ANY\)"):
        plan([fi("id", "int"), fi("g", "geometry(any)")])
    with pytest.raises(GeoParquetError, match=r"column h is GEOMETRY\(ANY\)"):
        plan([fi("g", "geometry(4326)"), fi("h", "geometry(any)")])


def test_tagged_covering_is_dropped_and_recomputed():
    p = plan(
        [
            fi("g", "geometry(27700)", edges="planar"),
            fi("bbox", "struct<xmin:double>", covering_of="g"),
        ]
    )
    assert [s[0] for s in p.select] == ["g", "bbox"]
    assert p.select[1][1].startswith(
        "IF(st_xmin(`g`) IS NULL, NULL, named_struct('xmin', CAST(st_xmin(`g`) AS DOUBLE)"
    )


def test_an_unselected_geometry_column_keeps_its_carrier_and_covering():
    fields = [
        fi("g", "geometry(27700)"),
        fi("h", "geometry(0)"),
        fi("h_srid_proj", "string"),
        fi("h_bbox", "struct<xmin:double>", covering_of="h"),
        fi("g_srid_proj", "string"),
    ]
    p = plan(fields, geometry_cols=("g",))
    names = [s[0] for s in p.select]
    # h is left out of geometry_cols: it is written as it came, with its carrier and its covering
    assert "h_srid_proj" in names and "h_bbox" in names
    assert "g_srid_proj" not in names  # g's carrier is consumed
    assert [c.name for c in p.columns] == ["g"]


def test_writer_edges_plan():
    p = plan([fi("g", "geometry(4326)", edges="vincenty")])
    (col,) = p.columns
    assert (
        p.select[0][1] == "CAST(`g` AS GEOGRAPHY(4326))"
        and col.kind == "GEOGRAPHY"
        and col.algorithm == 1
    )
    assert col.covering is None and col.edges == "vincenty"
    p = plan([fi("g", "geometry(4326)")])
    (col,) = p.columns
    assert p.select[0][1] == "`g`" and (col.kind, col.algorithm, col.covering) == (
        "GEOMETRY",
        None,
        "bbox",
    )
    assert p.notes == (
        "column g: no geoparquet field metadata; it writes planar edges",
    )
    p = plan([fi("g", "geography(4326)")])
    assert (p.columns[0].kind, p.columns[0].edges, p.columns[0].algorithm) == (
        "GEOGRAPHY",
        "spherical",
        None,
    )
    with pytest.raises(GeoParquetError, match="DBR 19 or Serverless environment 6"):
        plan([fi("g", "geometry(4269)", edges="karney")], caps=DBR18_CAPS)
    p = plan([fi("g", "geometry(4269)", edges="karney")], caps=DBR19_CAPS)
    assert (
        p.select[0][1] == "CAST(`g` AS GEOGRAPHY(4269))" and p.columns[0].algorithm == 4
    )
    with pytest.raises(
        GeoParquetError, match="need GEOGRAPHY, which takes SRID 4326, 4269 or 4267"
    ):
        plan([fi("g", "geometry(27700)", edges="vincenty")])


def test_geography_cast_is_refused_by_the_probe_not_by_the_version():
    # Ruling GP-E: DBR 18 and DBR 17.3 refuse GEOMETRY(4269) -> GEOGRAPHY(4269); the writer asks the capabilities
    # (geography_ok), whatever version string the runtime reports.
    old = StaticCaps(
        geography=frozenset({4326}), spark_version="4.2.0"
    )  # a DBR 19 version string, DBR 18 behaviour
    with pytest.raises(
        GeoParquetError, match=r"GEOGRAPHY\(4269\).*Fix: .*write planar edges"
    ):
        plan([fi("g", "geometry(4269)", edges="karney")], caps=old)
    new = StaticCaps(
        geography=frozenset({4326, 4269}), spark_version="4.1.0"
    )  # a DBR 18 version, DBR 19 behaviour
    assert (
        plan([fi("g", "geometry(4269)", edges="karney")], caps=new).columns[0].kind
        == "GEOGRAPHY"
    )
    # planar edges need no GEOGRAPHY, so the same column writes on the old runtime
    assert (
        plan([fi("g", "geometry(4269)", edges="planar")], caps=old).columns[0].kind
        == "GEOMETRY"
    )
    # a runtime that refuses even GEOGRAPHY(4326)
    none = StaticCaps(geography=frozenset())
    with pytest.raises(GeoParquetError, match="write planar edges"):
        plan([fi("g", "geometry(4326)", edges="vincenty")], caps=none)


def test_crs_of_the_geo_key_and_the_logical_type():
    (col,) = plan([fi("g", "geometry(4326)", edges="planar")]).columns
    assert col.logical_crs == "OGC:CRS84" and col.geo_crs["id"] == {
        "authority": "OGC",
        "code": "CRS84",
    }
    (col,) = plan([fi("g", "geometry(102100)", edges="planar")]).columns
    assert col.logical_crs == "ESRI:102100"
    (col,) = plan([fi("g", "geometry(4269)", edges="planar")]).columns
    assert col.logical_crs == "OGC:CRS83"
    (col,) = plan([fi("g", "geometry(27700)", edges="planar")]).columns
    assert col.logical_crs == "EPSG:27700"


def test_two_geometry_columns_get_their_own_covering():
    p = plan(
        [
            fi("id", "int"),
            fi("g", "geometry(27700)", edges="planar"),
            fi("c", "geometry(4326)", edges="planar"),
        ]
    )
    assert [s[0] for s in p.select] == ["id", "g", "bbox", "c", "c_bbox"]
    assert [c.covering for c in p.columns] == ["bbox", "c_bbox"] and p.columns[
        0
    ].name == "g"


def test_bbox_false_writes_no_covering():
    p = plan([fi("g", "geometry(27700)", edges="planar")], bbox=False)
    assert [s[0] for s in p.select] == ["g"] and p.columns[0].covering is None


def test_float_covering_rounds_outward():
    # Ruling GP-J: a FLOAT covering rounds each bound outward (min down, max up), so it contains its geometry; the
    # default DOUBLE covering is exact. The rounding itself is proved over values in test_sql_float_bbox.py.
    d = plan([fi("g", "geometry(27700)", edges="planar")]).select[1][1]
    f = plan([fi("g", "geometry(27700)", edges="planar")], bbox_type="float").select[1][
        1
    ]
    assert d.count("AS FLOAT") == 0 and d.count("AS DOUBLE)") == 4
    assert "transform(" not in f and f.count("AS FLOAT)") >= 4
    for fn in ("st_xmin", "st_ymin", "st_xmax", "st_ymax"):
        assert f"{fn}(`g`)" in f


def test_srid0_text_is_inlined_as_projjson():
    # Settled decision 1: SRID 0 with a known CRS text writes the inline PROJJSON (logical crs and geo crs).
    fields = [fi("g", "geometry(0)"), fi("g_srid_proj", "string")]
    requests = aggregate_requests(fields, WriteOptions(), "2.0.0")
    assert requests == {
        "crs_n:g": "count(DISTINCT `g_srid_proj`)",
        "crs_v:g": "first(`g_srid_proj`, true)",
    }
    p = plan(fields, {"crs_n:g": 1, "crs_v:g": PJ_LCC})
    (col,) = p.columns
    assert (col.srid, col.logical_crs) == (
        0,
        "SRID:0",
    )  # what Spark writes, checked before the patch
    assert (
        col.geo_crs["type"] == "ProjectedCRS"
        and json.loads(col.logical_crs_set) == col.geo_crs
    )
    assert crs_equal(col.logical_crs_set, PJ_LCC)
    assert [s[0] for s in p.select] == ["g", "bbox"]
    assert (
        p.select[0][2]["geoparquet"]["crs"] == PJ_LCC
    )  # the text as given stays in the field metadata
    assert any(
        "opens it as GEOMETRY(0), without the CRS" in n and n.startswith("column g: ")
        for n in p.notes
    )
    with pytest.raises(GeoParquetError, match="holds 2 CRS texts"):
        plan(fields, {"crs_n:g": 2, "crs_v:g": PJ_LCC})
    p = plan([fi("g", "geometry(0)", crs=PJ_LCC)])
    assert (
        p.select[0][2]["geoparquet"]["crs"] == PJ_LCC
        and p.columns[0].geo_crs["type"] == "ProjectedCRS"
    )


def test_srid0_without_a_text_or_a_projjson_form():
    (col,) = plan([fi("g", "geometry(0)")]).columns
    assert (col.geo_crs, col.logical_crs_set) == (
        None,
        None,
    )  # SRID:0 and a null geo crs
    p = plan(
        [fi("g", "geometry(0)", crs="EPSG:999999")]
    )  # a code in no registry: no PROJJSON form
    (col,) = p.columns
    assert (col.geo_crs, col.logical_crs, col.logical_crs_set) == (None, "SRID:0", None)
    assert p.select[0][2]["geoparquet"]["crs"] == "EPSG:999999"
    assert p.notes == ("column g: SRID 0; its CRS text has no PROJJSON form, so the file holds SRID:0 and a null geo "
                       "crs. The text stays in the field metadata, where gbx_geoparquet_read finds it",)  # fmt: skip


def test_srid0_policy():
    assert srid0_crs_policy(None) == (None, None, None) and srid0_crs_policy("  ") == (
        None,
        None,
        None,
    )
    geo, logical, note = srid0_crs_policy(PJ_LCC)
    assert geo["type"] == "ProjectedCRS" and json.loads(logical) == geo
    assert note == ("SRID 0; the file holds the inline PROJJSON of its CRS text. Databricks' own Parquet reader "
                    "opens it as GEOMETRY(0), without the CRS; gbx_geoparquet_read restores the CRS")  # fmt: skip
    geo, logical, note = srid0_crs_policy(PJ_LCC, "1.1.0")
    assert geo["type"] == "ProjectedCRS" and logical is None
    assert note == "SRID 0; the geo crs is the inline PROJJSON of its CRS text"
    assert srid0_crs_policy("EPSG:999999")[:2] == (None, None)


def test_wkb_frame_of_a_vector_reader():
    fields = [fi("name", "string"), fi("geom_0", "binary"), fi("geom_0_srid", "string"),
              fi("geom_0_srid_proj", "string")]  # fmt: skip
    req = aggregate_requests(fields, WriteOptions(), "2.0.0")
    assert req["wkb_n:geom_0"] == "count(DISTINCT `geom_0_srid`)"
    p = plan(
        fields,
        {
            "wkb_n:geom_0": 1,
            "wkb_v:geom_0": "27700",
            "crs_n:geom_0": 1,
            "crs_v:geom_0": "",
        },
    )
    assert [s[0] for s in p.select] == ["name", "geom_0", "bbox"]
    assert (
        p.select[1][1] == "st_geomfromwkb(`geom_0`, 27700)"
        and p.columns[0].srid == 27700
    )
    with pytest.raises(GeoParquetError, match="holds 2 SRIDs"):
        plan(fields, {"wkb_n:geom_0": 2, "wkb_v:geom_0": "27700"})


def test_a_native_column_plans_the_file_the_wkb_frame_of_its_srid_plans():
    # the native frame of vector_gbx / a GEOMETRY(n) column: its SRID is in the type, so no aggregate is asked for it
    native = [fi("name", "string"), fi("geom_0", "geometry(27700)")]
    wkb = [fi("name", "string"), fi("geom_0", "binary"), fi("geom_0_srid", "string"),
           fi("geom_0_srid_proj", "string")]  # fmt: skip
    pn = plan(native, {})
    pw = plan(
        wkb,
        {
            "wkb_n:geom_0": 1,
            "wkb_v:geom_0": "27700",
            "crs_n:geom_0": 1,
            "crs_v:geom_0": "",
        },
    )
    assert "wkb_n:geom_0" not in aggregate_requests(native, WriteOptions(), "2.0.0")
    assert pn.columns == pw.columns and pn.version == pw.version
    assert (
        [s[0] for s in pn.select]
        == [s[0] for s in pw.select]
        == ["name", "geom_0", "bbox"]
    )
    assert pn.select[1][1] == "`geom_0`"  # a GEOMETRY(n) column is written as it is
    assert (
        pw.select[1][1] == "st_geomfromwkb(`geom_0`, 27700)"
    )  # the WKB frame is made one first


def test_the_geometry_any_refusal_names_fix_srid():
    with pytest.raises(GeoParquetError, match=r"vectorx\.helpers\.fix_srid\(df, 'g'\)"):
        plan([fi("g", "geometry(any)")])


def test_destination_rules(tmp_path):
    d = tmp_path / "out"
    (d / ".gbx_scratch" / "old").mkdir(parents=True)
    (d / ".gbx_scratch" / "old" / "x.parquet").write_bytes(b"x")
    (d / "_SUCCESS").write_bytes(b"")
    (d / "_committed_1").write_bytes(b"{}")
    assert check_destination(str(d), "errorifexists") == (str(d), [], [])
    (d / "part-0.parquet").write_bytes(b"x")
    (d / "README.md").write_text("notes")
    with pytest.raises(
        GeoParquetError, match="already holds 2 files.*mode='overwrite'"
    ):
        check_destination(str(d), "errorifexists")
    dest, replace, kept = check_destination(str(d), "overwrite")
    assert [p.rsplit("/", 1)[1] for p in replace] == ["part-0.parquet"]
    assert [p.rsplit("/", 1)[1] for p in kept] == ["README.md"]
    with pytest.raises(GeoParquetError, match="writes to a Volume path"):
        check_destination("s3://bucket/out", "overwrite")
    with pytest.raises(GeoParquetError, match="is a file"):
        check_destination(str(d / "README.md"), "overwrite")


def test_an_srid_with_no_epsg_or_esri_code_is_a_geoparquet_error_with_a_fix():
    with pytest.raises(
        GeoParquetError,
        match=r"column g: SRID 999999.*Fix: st_transform\(g, <EPSG code>\)",
    ):
        plan([fi("g", "geometry(999999)")])


@pytest.mark.parametrize(
    "value, ok",
    [("counterclockwise", True), (None, True), ("clockwise", False), ("ccw", False)],
)
def test_orientation_is_validated(value, ok):
    f = FieldInfo(
        "g", "geometry(4326)", {"geoparquet": {"edges": "planar", "orientation": value}}
    )
    if ok:
        assert plan([f]).columns[0].orientation == value
    else:
        with pytest.raises(
            GeoParquetError, match=r"orientation .* Fix: .*counterclockwise"
        ):
            plan([f])


def test_overwrite_refuses_a_folder_that_is_not_a_geoparquet_folder(tmp_path):
    delta = tmp_path / "delta"
    (delta / "_delta_log").mkdir(parents=True)
    (delta / "part-0.parquet").write_bytes(b"x")
    with pytest.raises(
        GeoParquetError, match=r"Delta table.*Fix: pass an empty folder"
    ):
        check_destination(str(delta), "overwrite")
    hive = tmp_path / "hive"
    (hive / "year=2024").mkdir(parents=True)
    (hive / "year=2024" / "part-0.parquet").write_bytes(b"x")
    with pytest.raises(
        GeoParquetError, match=r"year=2024/part-0.parquet.*Fix: pass an empty folder"
    ):
        check_destination(str(hive), "overwrite")
    # errorifexists already refuses a non-empty folder, and a flat GeoParquet folder is still overwritten
    flat = tmp_path / "flat"
    flat.mkdir()
    (flat / "part-0.parquet").write_bytes(b"x")
    assert check_destination(str(flat), "overwrite")[1] == [
        str(flat / "part-0.parquet")
    ]


def test_v11_plan_writes_wkb_and_dataset_types():
    fields = [fi("g", "geometry(27700)", edges="planar")]
    req = aggregate_requests(fields, WriteOptions(version="1.1"), "1.1.0")
    assert req == {"types:g": "collect_set(CAST(conv(concat(hex(substring(st_asbinary(`g`), 3, 1)), "
                              "hex(substring(st_asbinary(`g`), 2, 1))), 16, 10) AS INT))"}  # fmt: skip
    p = plan(fields, {"types:g": [3]}, version="1.1")
    (col,) = p.columns
    assert p.version == "1.1.0" and p.select[0][1] == "st_asbinary(`g`)"
    assert (col.kind, col.logical_crs, col.geometry_types, col.covering) == (
        "BINARY",
        None,
        ("Polygon",),
        "bbox",
    )
    assert p.select[0][2]["geoparquet"]["version"] == "1.1.0"
    assert (
        plan(fields, {"types:g": [1, 3]}, version="1.1").columns[0].geometry_types == ()
    )
    assert plan(fields, {"types:g": [1003]}, version="1.1").columns[
        0
    ].geometry_types == ("Polygon Z",)


def test_v11_edges():
    p = plan([fi("g", "geography(4326)")], {"types:g": [1]}, version="1.1")
    assert (p.columns[0].edges, p.columns[0].covering, p.columns[0].kind) == (
        "spherical",
        None,
        "BINARY",
    )
    with pytest.raises(
        GeoParquetError, match="GeoParquet 1.1 has only planar and spherical edges"
    ):
        plan(
            [fi("g", "geometry(4326)", edges="vincenty")],
            {"types:g": [1]},
            version="1.1",
        )


def test_v11_srid0_text_is_the_geo_crs():
    # Settled decision 1 for 1.1: the geo crs is the PROJJSON; BINARY has no logical type to patch.
    p = plan([fi("g", "geometry(0)", crs=PJ_LCC)], {"types:g": [1]}, version="1.1")
    (col,) = p.columns
    assert (col.kind, col.logical_crs, col.logical_crs_set) == ("BINARY", None, None)
    assert col.geo_crs["type"] == "ProjectedCRS" and crs_equal(
        json.dumps(col.geo_crs), PJ_LCC
    )
    assert p.notes == (
        "column g: SRID 0; the geo crs is the inline PROJJSON of its CRS text",
    )
