"""The batch reader: the column plan (spec test 6) and end-to-end reads of 1.x files on local Spark.

Local Spark has no st_* functions: databricks.labs.gbx.bench.product_stand_ins registers st_geomfromwkb as a Python UDF
that returns EWKB (the SRID in the bytes), so the 1.x WKB and GeoArrow paths run here end to end. Logical-type files
need a Databricks runtime: docs/tests-dbr/python/formats/test_geoparquet_e2e.py reads them.
"""

import json

import pytest
import shapely

from databricks.labs.gbx.geoparquet import _crs
from databricks.labs.gbx.geoparquet._caps import StaticCaps
from databricks.labs.gbx.geoparquet._plan import ReadOptions, build_plan
from databricks.labs.gbx.geoparquet._read import column_ops, field_metadata, read_batch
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
    assert outs[3].final == (
        "named_struct('xmin', st_xmin(`g`), 'ymin', st_ymin(`g`), 'xmax', st_xmax(`g`), 'ymax', st_ymax(`g`))"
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
