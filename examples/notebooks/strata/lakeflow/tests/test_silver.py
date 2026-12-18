"""Silver on fixtures: the CRS move, the repair, the merged wells and the NAD27 datum shift."""

import shapely
from _geo import GEOM, shift_distance_m
from _prep import harmonise_wells, prep_federal_land, prep_watersheds, prep_wells_tx, to_silver
from fixtures.make_fixtures import read_fixture
from pyspark.sql import functions as F
from shapely_geo import SHAPELY

import pytest

pytestmark = pytest.mark.filterwarnings("ignore")


def test_wells_harmonise_two_schemas(spark, fixtures):
    w = harmonise_wells(read_fixture(spark, fixtures["wells_tx"]), read_fixture(spark, fixtures["wells_nm"]), geo=SHAPELY)
    assert set(w.columns) >= {"well_id", "api", "state", "operator", "status", "spud_date", "geom", "source"}
    assert {r.state for r in w.select("state").distinct().collect()} == {"TX", "NM"}
    assert w.count() == 8
    assert w.select("well_id").distinct().count() == 8


def test_wells_field_mapping(spark, fixtures):
    w = harmonise_wells(read_fixture(spark, fixtures["wells_tx"]), read_fixture(spark, fixtures["wells_nm"]), geo=SHAPELY)
    by_id = {r.well_id: r for r in w.collect()}
    tx = by_id["TX-849731"]
    assert (tx.api, tx.operator, tx.status, tx.spud_date, tx.source) == ("42-389-34010", None, "Active", None, "TX RRC public viewer")
    assert by_id["TX-699787"].status == "Plugged"
    assert by_id["TX-798929"].status == "Permitted" and by_id["TX-798929"].api is None  # a 3-digit API is not a well API
    assert by_id["TX-798930"].status == "Dry Hole"
    nm = by_id["NM-AAAA-1"]
    assert (nm.api, nm.operator, nm.status, str(nm.spud_date), nm.state) == ("30-025-00001", "ACME OIL", "Active", "1961-02-27", "NM")
    assert by_id["NM-AAAA-2"].status == "Plugged" and by_id["NM-AAAA-2"].spud_date is None  # 9999 placeholder
    assert by_id["NM-AAAA-3"].status == "Permitted" and by_id["NM-AAAA-3"].spud_date is None  # 1900 placeholder
    assert by_id["NM-AAAA-4"].status == "Shut-in" and by_id["NM-AAAA-4"].status_raw == "Temporary Abandonment"


def test_wells_geometry_is_lon_lat(spark, fixtures):
    w = harmonise_wells(read_fixture(spark, fixtures["wells_tx"]), read_fixture(spark, fixtures["wells_nm"]), geo=SHAPELY)
    for r in w.collect():
        x, y = shapely.from_wkb(r.geom).coords[0]
        assert -105 < x < -102 and 31 < y < 33


def test_federal_land_silver_moves_to_4326_and_is_valid(spark, fixtures):
    silver = to_silver(prep_federal_land(read_fixture(spark, fixtures["padus_nm"]), SHAPELY), SHAPELY)
    assert silver.columns[:2] == ["asset_id", "feature_id"] and silver.columns[-1] == "geom"
    rows = silver.collect()
    assert len(rows) == 2
    for r in rows:
        g = shapely.from_wkb(r.geom)
        assert g.is_valid, r.feature_id  # the bowtie was repaired
        xmin, ymin, xmax, ymax = g.bounds
        assert -110 < xmin and xmax < -100 and 30 < ymin and ymax < 40
    assert "_source_path" not in silver.columns


def test_watersheds_keep_the_pecos_basin_at_three_levels(spark, fixtures):
    wbd = [read_fixture(spark, fixtures["wbd_pecos"], layer=name) for name in ("WBDHU4", "WBDHU8", "WBDHU12")]
    silver = to_silver(prep_watersheds(*wbd, geo=SHAPELY), SHAPELY)
    levels = {r.huc_level: r.n for r in silver.groupBy("huc_level").agg(F.count("*").alias("n")).collect()}
    assert levels == {4: 2, 8: 2, 12: 3}
    assert {r.huc for r in silver.collect()} .isdisjoint({"1310", "13100001", "131000010101"})


def test_nad27_point_moves_by_datum_shift(spark):
    """A NAD27 point near the basin moves tens of metres in WGS 84, not zero; NAD83 does not move."""
    moved = shift_distance_m(spark, lon=-103.5, lat=31.8, src=4267, geo=SHAPELY)
    assert 5 < moved < 100
    assert shift_distance_m(spark, lon=-103.5, lat=31.8, src=4269, geo=SHAPELY) < 1


def test_wells_without_a_geometry_are_left_out_of_silver(spark, fixtures):
    tx = read_fixture(spark, fixtures["wells_tx"]).withColumn(
        "geom_0", F.when(F.col("UNIQID") == 849731, F.lit(None).cast("binary")).otherwise(F.col("geom_0"))
    )
    nm = read_fixture(spark, fixtures["wells_nm"])
    w = harmonise_wells(tx, nm, geo=SHAPELY)
    assert w.count() == 7 and "TX-849731" not in {r.well_id for r in w.collect()}
    prepared = prep_wells_tx(tx, SHAPELY).withColumn(GEOM, F.when(F.col("well_id") == "TX-699787", F.lit(bytearray(shapely.to_wkb(shapely.Polygon())))).otherwise(F.col(GEOM)))
    assert to_silver(prepared, SHAPELY).count() == 2  # one NULL geometry and one empty one


def test_a_null_status_is_unknown_not_active(spark, fixtures):
    tx = read_fixture(spark, fixtures["wells_tx"]).withColumn(
        "GIS_SYMBOL_DESCRIPTION", F.when(F.col("UNIQID") == 849731, F.lit(None).cast("string")).otherwise(F.col("GIS_SYMBOL_DESCRIPTION"))
    )
    nm = read_fixture(spark, fixtures["wells_nm"]).withColumn(
        "status", F.when(F.col("id") == "30-025-00001", F.lit(None).cast("string")).otherwise(F.col("status"))
    )
    by_id = {r.well_id: r for r in harmonise_wells(tx, nm, geo=SHAPELY).collect()}
    assert by_id["TX-849731"].status == "Unknown" and by_id["NM-AAAA-1"].status == "Unknown"
    assert by_id["TX-699787"].status == "Plugged"
