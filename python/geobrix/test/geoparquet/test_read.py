"""The batch reader: the column plan (spec test 6) and end-to-end reads of 1.x files on local Spark.

Local Spark has no st_* functions: databricks.labs.gbx.bench.product_stand_ins registers st_geomfromwkb as a Python UDF
that returns EWKB (the SRID in the bytes), so the 1.x WKB and GeoArrow paths run here end to end. Logical-type files
need a Databricks runtime: docs/tests-dbr/python/formats/test_geoparquet_e2e.py reads them.
"""

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pyproj
import pytest
import shapely

from databricks.labs.gbx.geoparquet import _crs
from databricks.labs.gbx.geoparquet import _footer as F
from databricks.labs.gbx.geoparquet._caps import DBR19_CAPS, StaticCaps
from databricks.labs.gbx.geoparquet._plan import ReadOptions, build_plan
from databricks.labs.gbx.geoparquet._read import (
    apply_ops,
    column_ops,
    field_metadata,
    read_batch,
    warn_for,
)
from databricks.labs.gbx.geoparquet.errors import GeoParquetError, GeoParquetWarning

pytestmark = pytest.mark.usefixtures("no_backoff_sleep")
CAP = 64 * 1024 * 1024
ALL = StaticCaps()
GEOARROW = (
    "point",
    "linestring",
    "polygon",
    "multipoint",
    "multilinestring",
    "multipolygon",
)


@pytest.fixture(scope="module")
def stand_ins(spark):
    from databricks.labs.gbx.bench import product_stand_ins as psi

    names = psi.register(spark, ["st_geomfromwkb(g, 1)"])
    yield
    psi.drop(spark, names)


def _plan(fixtures_dir, rel, **opts):
    return build_plan(
        None,
        str(fixtures_dir / rel),
        ReadOptions(**opts).validate(),
        caps=ALL,
        cap_bytes=CAP,
    )


def _read(spark, fixtures_dir, rel, **opts):
    return read_batch(
        spark,
        str(fixtures_dir / rel),
        ReadOptions(**opts).validate(),
        caps=ALL,
        cap_bytes=CAP,
    )


def test_column_plan_order_and_metadata(fixtures_dir):
    rel = "b_gpq11_projjson_27700_bbox.parquet"
    plan = _plan(fixtures_dir, rel)
    outs, needs = column_ops(plan, ReadOptions())
    assert [o.name for o in outs] == [
        "id",
        "kind",
        "g",
        "g_srid_proj",
        "bbox",
    ] and needs == []
    g = outs[2]
    assert (g.expr, g.final, g.literal) == ("st_geomfromwkb(`g`, 27700)", None, None)
    crs_text = plan.columns[0].crs.crs_text
    assert g.metadata == {"geoparquet": {"version": "1.1.0", "edges": "planar", "crs": crs_text,
                                         "orientation": None, "encoding": "WKB"}}  # fmt: skip
    assert outs[3].literal == crs_text and json.loads(crs_text)["id"]["code"] == 27700
    assert (
        outs[4].metadata == {"geoparquet": {"covering_of": "g"}}
        and outs[4].final is None
    )

    opts = ReadOptions(to_crs=4326)
    outs, _ = column_ops(_plan(fixtures_dir, rel, to_crs=4326), opts)
    assert [o.name for o in outs] == ["id", "kind", "g", "bbox"]
    assert outs[2].expr == "st_transform(st_geomfromwkb(`g`, 27700), 4326)"
    assert outs[2].metadata["geoparquet"]["crs"] == "EPSG:4326"
    assert outs[3].final.startswith(
        "IF(st_xmin(`g`) IS NULL, NULL, named_struct('xmin', CAST(st_xmin(`g`) AS DOUBLE)"
    )
    outs, _ = column_ops(plan, ReadOptions(drop_crs_col=True, drop_bbox=True))
    assert [o.name for o in outs] == ["id", "kind", "g"]


def test_column_plan_of_logical_and_udf_columns(fixtures_dir):
    outs, needs = column_ops(
        _plan(fixtures_dir, "b_geom_projjson_27700_id.parquet"), ReadOptions()
    )
    assert [o.name for o in outs] == ["id", "kind", "g", "g_srid_proj"] and outs[
        2
    ].expr == "`g`"
    outs, needs = column_ops(
        _plan(fixtures_dir, "extra/gpq20_lcc.parquet", to_crs=4326),
        ReadOptions(to_crs=4326),
    )
    assert (
        len(needs) == 1 and needs[0].kind == "transform" and needs[0].dst_srid == 4326
    )
    assert outs[1].expr == f"st_geomfromwkb({needs[0].name}(st_asbinary(`g`)), 4326)"
    outs, needs = column_ops(
        _plan(fixtures_dir, "extra/geoarrow_point.parquet"), ReadOptions()
    )
    assert [n.name for n in needs] == ["gbx__gpq_geoarrow_point"]
    assert outs[1].expr == "st_geomfromwkb(gbx__gpq_geoarrow_point(`g`), 4326)"


def test_column_plan_leaves_unselected_geometry_columns_alone(fixtures_dir):
    plan = _plan(fixtures_dir, "extra/two_geoms.parquet", geometry_cols=("geom",))
    outs, _ = column_ops(plan, ReadOptions(geometry_cols=("geom",)))
    other = next(o for o in outs if o.name == "centroid")
    assert other.expr == "`centroid`" and other.metadata is None
    assert not any(o.name == "centroid_srid_proj" for o in outs)
    assert next(o for o in outs if o.name == "geom").metadata is not None


def test_metadata_crs_of_a_transformed_column_is_the_target_code_as_given(fixtures_dir):
    # Task 5 review M-8, decided here (spec 2.3: "the target code after to_crs"): the field metadata says the code the
    # caller passed, parsed to its canonical form. 4326 is EPSG:4326, OGC:CRS84 stays OGC:CRS84. The writer reads this
    # text back through decide_crs, and both spellings decode to SRID 4326 there, so the round trip loses nothing.
    rel = "b_geom_epsg_27700.parquet"
    for given, code in (
        (4326, "EPSG:4326"),
        ("EPSG:4326", "EPSG:4326"),
        ("OGC:CRS84", "OGC:CRS84"),
    ):
        plan = _plan(fixtures_dir, rel, to_crs=given)
        assert field_metadata(plan.columns[0])["geoparquet"]["crs"] == code
        back = _crs.decide_crs("g", _crs.STATE_VALUE, code, key_values={}, caps=ALL)
        assert back.srid == 4326 and back.identified


def test_read_wkb_file_end_to_end(spark, stand_ins, fixtures_dir):
    df = _read(spark, fixtures_dir, "b_gpq11_projjson_27700_bbox.parquet")
    assert df.columns == ["id", "kind", "g", "g_srid_proj", "bbox"]
    meta = df.schema["g"].metadata["geoparquet"]
    assert meta["version"] == "1.1.0" and meta["encoding"] == "WKB"
    assert df.schema["bbox"].metadata == {"geoparquet": {"covering_of": "g"}}
    rows = {r.id: r for r in df.collect()}
    g1 = shapely.from_wkb(bytes(rows[1].g))
    assert shapely.get_srid(g1) == 27700 and (g1.x, g1.y) == (530000.0, 180000.0)
    assert (
        rows[8].g is None
        and rows[8].bbox is None
        and json.loads(rows[1].g_srid_proj)["id"]["code"] == 27700
    )
    assert rows[3].bbox.xmax == 531000.0


@pytest.mark.parametrize("encoding", GEOARROW)
def test_read_geoarrow_matches_its_wkb_twin(spark, stand_ins, fixtures_dir, encoding):
    df = _read(spark, fixtures_dir, f"extra/geoarrow_{encoding}.parquet")
    for r in df.collect():
        if r.wkb_twin is None:
            assert r.g is None
            continue
        got, want = shapely.from_wkb(bytes(r.g)), shapely.from_wkb(bytes(r.wkb_twin))
        assert got.equals_exact(want, 0), (encoding, got.wkt, want.wkt)
        assert shapely.get_srid(got) == 4326


def test_read_transforms_an_unidentified_crs(spark, stand_ins, fixtures_dir):
    df = _read(spark, fixtures_dir, "extra/gpq11_lcc.parquet", to_crs=4326)
    assert (
        df.columns == ["id", "g"]
        and df.schema["g"].metadata["geoparquet"]["crs"] == "EPSG:4326"
    )
    p = shapely.from_wkb(bytes(df.orderBy("id").first().g))
    assert shapely.get_srid(p) == 4326
    assert p.x == pytest.approx(-95.0, abs=1e-6) and p.y == pytest.approx(
        39.0, abs=1e-6
    )


def test_read_quotes_odd_column_names(spark, stand_ins, fixtures_dir):
    df = _read(spark, fixtures_dir, "extra/odd_names.parquet")
    assert df.columns == ["id", "a.b", "geo m`x", "geo m`x_srid_proj", "b box"]
    assert df.schema["b box"].metadata == {"geoparquet": {"covering_of": "geo m`x"}}
    r = df.orderBy("id").first()
    assert (
        r["a.b"] == "x"
        and shapely.get_srid(shapely.from_wkb(bytes(r["geo m`x"]))) == 27700
    )


def test_srid0_crs_comes_from_the_inline_projjson_first(fixtures_dir, tmp_path):
    # Review Focus 5: the writer's SRID-0 form (Settled decision 1) has the inline PROJJSON in the logical crs and the
    # geo crs. The reader takes the CRS from the file through its CRS decision; GeoBrix row metadata is the secondary
    # source, used only when the file holds no CRS text. The row metadata here names another CRS to prove the order.
    from databricks.labs.gbx.geoparquet import _footer as F
    from databricks.labs.gbx.geoparquet._model import SPARK_ROW_METADATA

    body, fmd = F.split_file(
        (fixtures_dir / "extra" / "gpq20_lcc.parquet").read_bytes()
    )
    pj = json.loads(F.key_values(fmd)["geo"])["columns"]["g"]["crs"]
    meta = {"geoparquet": {"version": "2.0.0", "edges": "planar", "orientation": None, "encoding": "WKB",
                           "crs": "EPSG:27700"}}  # fmt: skip
    rm = {"type": "struct", "fields": [{"name": "id", "type": "integer", "nullable": True, "metadata": {}},
                                       {"name": "g", "type": "binary", "nullable": True, "metadata": meta}]}  # fmt: skip
    F.set_key_value(fmd, SPARK_ROW_METADATA, json.dumps(rm))
    (tmp_path / "w.parquet").write_bytes(F.join_file(body, fmd))
    plan = build_plan(
        None,
        str(tmp_path / "w.parquet"),
        ReadOptions().validate(),
        caps=ALL,
        cap_bytes=CAP,
    )
    c = plan.columns[0]
    assert (c.crs.srid, c.crs.kind, c.crs.identified) == (0, "full", False)
    assert json.loads(c.crs.crs_text) == pj and c.crs.meta_crs == c.crs.crs_text
    outs, _ = column_ops(plan, ReadOptions())
    assert [o.name for o in outs] == ["id", "g", "g_srid_proj"] and outs[
        2
    ].literal == c.crs.crs_text
    assert outs[1].metadata["geoparquet"]["crs"] == c.crs.crs_text


def test_read_restores_srid0_text_from_row_metadata(spark, stand_ins, fixtures_dir):
    # The secondary source: a file with SRID 0 and a null geo crs (the writer's fallback when a CRS text has no
    # PROJJSON form) gets its CRS text back from GeoBrix field metadata in Spark's row metadata.
    with pytest.warns(GeoParquetWarning, match="column g: .*GEOMETRY\\(0\\)"):
        df = _read(spark, fixtures_dir, "extra/gpq11_srid0_rowmeta.parquet")
    assert df.columns == ["id", "g", "g_srid_proj"]
    r = df.orderBy("id").first()
    text = r.g_srid_proj
    assert (
        json.loads(text)["type"] == "ProjectedCRS"
        and shapely.get_srid(shapely.from_wkb(bytes(r.g))) == 0
    )
    assert df.schema["g"].metadata["geoparquet"]["crs"] == text


def test_read_raises_the_first_error(spark, fixtures_dir):
    with pytest.raises(
        GeoParquetError, match=r"empty\.parquet: .*Fix: Remove the file"
    ):
        _read(spark, fixtures_dir, "folders/with_bad")


# ---- fix round 1 ---------------------------------------------------------------------------------------------------
def _ops(fixtures_dir, rel, caps=ALL, **opts):
    plan = build_plan(
        None,
        str(fixtures_dir / rel),
        ReadOptions(**opts).validate(),
        caps=caps,
        cap_bytes=CAP,
    )
    assert plan.errors() == [], plan.errors()
    return plan, *column_ops(plan, ReadOptions(**opts))


def test_ops_as_geography_from_wkb_and_from_a_logical_column(fixtures_dir, tmp_path):
    # a GEOGRAPHY logical column is read as GEOGRAPHY(n) by the schema already: no function
    _, outs, needs = _ops(
        fixtures_dir, "b_geog_spherical.parquet", DBR19_CAPS, as_geography=True
    )
    assert [o.expr for o in outs if o.name == "g"] == ["`g`"] and needs == []
    # a 1.x WKB column with spherical edges goes through st_geogfromwkb; 4269 takes its SRID from st_setsrid
    for crs, expr in (
        (None, "st_geogfromwkb(`g`)"),
        ("EPSG:4269", "st_setsrid(st_geogfromwkb(`g`), 4269)"),
    ):
        body, fmd = F.split_file(
            (fixtures_dir / "extra" / "gpq11_wkb_z.parquet").read_bytes()
        )
        geo = json.loads(F.key_values(fmd)["geo"])
        geo["columns"]["g"]["edges"] = "spherical"
        if crs:
            geo["columns"]["g"]["crs"] = crs
        F.set_key_value(fmd, "geo", json.dumps(geo))
        (tmp_path / "s.parquet").write_bytes(F.join_file(body, fmd))
        plan = build_plan(None, str(tmp_path / "s.parquet"), ReadOptions(as_geography=True).validate(),
                          caps=DBR19_CAPS, cap_bytes=CAP)  # fmt: skip
        assert plan.errors() == []
        outs, _ = column_ops(plan, ReadOptions(as_geography=True))
        assert next(o for o in outs if o.name == "g").expr == expr


def test_ops_geoarrow_with_to_crs_decodes_then_transforms(fixtures_dir):
    # 4326 -> 3857: the decode UDF, st_geomfromwkb at the source SRID, then st_transform
    _, outs, needs = _ops(fixtures_dir, "extra/geoarrow_point.parquet", to_crs=3857)
    assert [n.name for n in needs] == ["gbx__gpq_geoarrow_point"]
    assert next(o for o in outs if o.name == "g").expr == (
        "st_transform(st_geomfromwkb(gbx__gpq_geoarrow_point(`g`), 4326), 3857)"
    )


def test_ops_logical_srid0_columns_with_to_crs_use_the_python_transform(fixtures_dir):
    plan, outs, needs = _ops(fixtures_dir, "a_geom_ignf_lamb93.parquet", to_crs=4326)
    assert [n.kind for n in needs] == ["transform"] and needs[
        0
    ].src_text == "IGNF:LAMB93"
    assert (
        next(o for o in outs if o.name == "g").expr
        == f"st_geomfromwkb({needs[0].name}(st_asbinary(`g`)), 4326)"
    )
    assert not any(o.name == "g_srid_proj" for o in outs)


def test_ops_restored_text_with_to_crs_transforms_from_the_restored_text(fixtures_dir):
    plan, outs, needs = _ops(
        fixtures_dir, "extra/gpq11_srid0_rowmeta.parquet", to_crs=4326
    )
    text = plan.columns[0].crs.crs_text
    assert text and needs[0].src_text == text and needs[0].dst_srid == 4326
    assert (
        next(o for o in outs if o.name == "g").metadata["geoparquet"]["crs"]
        == "EPSG:4326"
    )


def test_ops_an_unselected_geometry_is_a_plain_column(fixtures_dir):
    _, outs, _ = _ops(fixtures_dir, "extra/two_geoms.parquet", geometry_cols=("geom",))
    other = next(o for o in outs if o.name == "centroid")
    assert (other.expr, other.final, other.metadata) == ("`centroid`", None, None)


def _covering_file(path, names, value_type, z=False):
    """A 1.1 file with a covering struct ``bb`` whose sub-fields are ``names`` (xmin, ymin, xmax, ymax; with ``z``
    the six GeoParquet 1.1 allows, in the order xmin, ymin, zmin, xmax, ymax, zmax)."""
    box = pa.struct([(n, value_type) for n in names])
    pts = [shapely.Point(530000.1234567, 180000.7654321), None, shapely.Point(1.0, 2.0)]
    wkb = [
        None if p is None else shapely.to_wkb(p, flavor="iso", byte_order=1)
        for p in pts
    ]
    roles = (
        ("xmin", "ymin", "zmin", "xmax", "ymax", "zmax")
        if z
        else ("xmin", "ymin", "xmax", "ymax")
    )

    def value(p, role):
        return {
            "xmin": p.x,
            "ymin": p.y,
            "xmax": p.x,
            "ymax": p.y,
            "zmin": 5.0,
            "zmax": 9.0,
        }[role]

    def typed(v):
        import decimal

        return decimal.Decimal(f"{v:.2f}") if pa.types.is_decimal(value_type) else v

    boxes = [
        None if p is None else {n: typed(value(p, r)) for n, r in zip(names, roles)}
        for p in pts
    ]
    table = pa.table(
        {
            "id": pa.array([1, 2, 3], pa.int32()),
            "g": pa.array(wkb, pa.binary()),
            "bb": pa.array(boxes, box),
        }
    )
    geo = {
        "version": "1.1.0",
        "primary_column": "g",
        "columns": {
            "g": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "crs": json.loads(pyproj.CRS.from_epsg(27700).to_json()),
                "covering": {"bbox": {r: ["bb", n] for r, n in zip(roles, names)}},
            }
        },
    }
    pq.write_table(table, path, store_schema=False)
    body, fmd = F.split_file(path.read_bytes())
    F.set_key_value(fmd, "geo", json.dumps(geo))
    path.write_bytes(F.join_file(body, fmd))


def _bb(names, cast="DOUBLE", z=None):
    fn = {"xmin": "st_xmin", "ymin": "st_ymin", "xmax": "st_xmax", "ymax": "st_ymax"}
    roles = (
        ("xmin", "ymin", "zmin", "xmax", "ymax", "zmax")
        if z
        else ("xmin", "ymin", "xmax", "ymax")
    )
    parts = [
        f"'{n}', CAST({fn[r] + '(`g`)' if r in fn else '`bb`.`' + n + '`'} AS {cast})"
        for n, r in zip(names, roles)
    ]
    return f"IF(st_xmin(`g`) IS NULL, NULL, named_struct({', '.join(parts)}))"


def _covering_final(tmp_path, names, value_type, z=False):
    path = tmp_path / "c.parquet"
    _covering_file(path, names, value_type, z)
    plan = build_plan(
        None, str(path), ReadOptions(to_crs=4326).validate(), caps=ALL, cap_bytes=CAP
    )
    outs, _ = column_ops(plan, ReadOptions(to_crs=4326))
    return next(o for o in outs if o.name == "bb").final


def test_recomputed_covering_is_double_with_the_files_sub_names_and_null_for_null(
    tmp_path,
):
    # GP-J: GeoParquet 1.1 is silent on float rounding, and a bbox narrower than its geometry drops edge rows from a
    # bbox filter, so the recomputed covering is DOUBLE (exact) whatever type the file had; the file's names stay
    names = ("minx", "miny", "maxx", "maxy")
    assert _covering_final(tmp_path, names, pa.float32()) == _bb(names)
    assert _covering_final(tmp_path, names, pa.float64()) == _bb(names)


def test_recomputed_3d_covering_keeps_the_files_z_values(tmp_path):
    # a horizontal st_transform leaves Z alone, so zmin / zmax keep the file's values (as DOUBLE, like their siblings)
    names = ("a", "b", "c", "d", "e", "f")
    assert _covering_final(tmp_path, names, pa.float64(), z=True) == _bb(names, z=True)


def test_recomputed_covering_accepts_a_decimal_typed_covering(tmp_path):
    names = ("xmin", "ymin", "xmax", "ymax")
    assert _covering_final(tmp_path, names, pa.decimal128(12, 2)) == _bb(names)


def test_default_covering_struct_is_null_for_null(fixtures_dir):
    _, outs, _ = _ops(fixtures_dir, "b_gpq11_projjson_27700_bbox.parquet", to_crs=4326)
    assert next(o for o in outs if o.name == "bbox").final == (
        "IF(st_xmin(`g`) IS NULL, NULL, named_struct("
        "'xmin', CAST(st_xmin(`g`) AS DOUBLE), 'ymin', CAST(st_ymin(`g`) AS DOUBLE), "
        "'xmax', CAST(st_xmax(`g`) AS DOUBLE), 'ymax', CAST(st_ymax(`g`) AS DOUBLE)))"
    )


def test_to_crs_equal_to_the_columns_srid_drops_the_crs_text_column(fixtures_dir):
    # spec 2.2: "With to_crs, no <g>_srid_proj: the output CRS is the code in the type"; 2.3: the target code
    _, outs, needs = _ops(
        fixtures_dir, "b_gpq11_projjson_27700_bbox.parquet", to_crs="EPSG:27700"
    )
    assert [o.name for o in outs] == ["id", "kind", "g", "bbox"] and needs == []
    g = next(o for o in outs if o.name == "g")
    assert g.expr == "st_geomfromwkb(`g`, 27700)"
    assert g.metadata["geoparquet"]["crs"] == "EPSG:27700"
    assert next(o for o in outs if o.name == "bbox").final is None


def test_warnings_point_at_the_caller_and_the_spherical_load_warns(
    spark, stand_ins, fixtures_dir
):
    with pytest.warns(GeoParquetWarning, match="GEOMETRY\\(0\\)") as seen:
        _read(spark, fixtures_dir, "extra/gpq11_srid0_rowmeta.parquet")
    assert seen[0].filename == __file__
    plan = _plan(fixtures_dir, "b_geog_vincenty.parquet", as_geography=True)
    with pytest.warns(
        GeoParquetWarning, match="VINCENTY edges loaded as spherical.*Fix:"
    ):
        warn_for(plan)


def test_alias_metadata_merges_with_the_columns_existing_metadata(spark):
    from pyspark.sql import functions as Fn

    from databricks.labs.gbx.geoparquet._read import OutputColumn

    df = spark.range(1).select(Fn.col("id").alias("bb", metadata={"comment": "kept"}))
    out = apply_ops(
        spark,
        df,
        [OutputColumn("bb", "`bb`", metadata={"geoparquet": {"covering_of": "g"}})],
        [],
    )
    assert out.schema["bb"].metadata == {
        "comment": "kept",
        "geoparquet": {"covering_of": "g"},
    }


@pytest.fixture()
def bounds_stand_ins(spark, stand_ins):
    # local Spark has no st_transform / st_xmin..st_ymax: the same functions over EWKB, so the SQL of the second select runs
    from pyspark.sql import functions as Fn
    from pyspark.sql.types import BinaryType, DoubleType

    def load(b):
        return None if b is None else shapely.from_wkb(bytes(b))

    def bound(i):
        def f(b):
            g = load(b)
            return None if g is None or g.is_empty else float(shapely.bounds(g)[i])

        return Fn.udf(f, DoubleType())

    def transform(b, srid):
        g = load(b)
        if g is None:
            return None
        tr = pyproj.Transformer.from_crs(shapely.get_srid(g), int(srid), always_xy=True)
        out = shapely.transform(
            g,
            lambda c: __import__("numpy").column_stack(tr.transform(c[:, 0], c[:, 1])),
        )
        return shapely.to_wkb(shapely.set_srid(out, int(srid)), include_srid=True)

    names = ["st_transform", "st_xmin", "st_ymin", "st_xmax", "st_ymax"]
    for n, i in zip(names[1:], range(4)):
        spark.udf.register(n, bound(i))
    spark.udf.register("st_transform", Fn.udf(transform, BinaryType()))
    yield
    for n in names:
        spark.sql(f"DROP TEMPORARY FUNCTION IF EXISTS {n}")


def test_to_crs_recomputes_the_covering_as_double_and_null_for_null(
    spark, bounds_stand_ins, tmp_path
):
    path = tmp_path / "c.parquet"
    _covering_file(path, ("minx", "miny", "maxx", "maxy"), pa.float32())
    df = read_batch(
        spark, str(path), ReadOptions(to_crs=4326).validate(), caps=ALL, cap_bytes=CAP
    )
    assert (
        df.schema["bb"].dataType.simpleString()
        == "struct<minx:double,miny:double,maxx:double,maxy:double>"
    )
    assert df.schema["bb"].metadata == {"geoparquet": {"covering_of": "g"}}
    rows = {r.id: r for r in df.collect()}
    assert rows[2].bb is None and rows[2].g is None
    assert shapely.get_srid(shapely.from_wkb(bytes(rows[1].g))) == 4326
    # the bound is the geometry's own, exact: a FLOAT cast could round it to the inside of the geometry
    x, y = shapely.from_wkb(bytes(rows[1].g)).x, shapely.from_wkb(bytes(rows[1].g)).y
    assert (rows[1].bb.minx, rows[1].bb.maxx) == (x, x) and (
        rows[1].bb.miny,
        rows[1].bb.maxy,
    ) == (y, y)
    assert float(__import__("numpy").float32(x)) != x  # float32 cannot hold this bound
