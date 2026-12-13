"""Public and trust land: the three state and university sources prepared as `silver_public_land` rows, on fixtures."""

import math

import numpy as np
import shapely
from _geo import BASIN_BBOX, BASIN_WKT
from _prep import (
    CLASS_BLM,
    CLASS_NM_TRUST,
    CLASS_OTHER_FEDERAL,
    CLASS_TX_MINERALS,
    CLASS_TX_PSF,
    CLASS_UNIVERSITY,
    HERO_FEATURE_ID,
    OWNER_CLASSES,
    PSF_MINERALS,
    PSF_SURFACE,
    PUBLIC_LAND_SOURCES,
    prep_federal_land,
    prep_nm_trust,
    prep_padus_tx,
    prep_tx_psf,
    prep_tx_psf_minerals,
    prep_ul_sections,
    public_land,
    to_silver,
)
from fixtures.make_fixtures import read_fixture
from land import sources
from pyproj import Transformer
from shapely_geo import SHAPELY

import pytest

pytestmark = pytest.mark.filterwarnings("ignore")

# the fixture that stands for each bronze table of `PUBLIC_LAND_SOURCES`
BRONZE_FIXTURE = {"bronze_nmslo_trust": "nmslo_trust", "bronze_glo_psf": "glo_psf", "bronze_ul_sections": "ul_sections", "bronze_padus_tx": "padus_tx"}
COLUMNS = ["asset_id", "feature_id", "owner_class", "owner_name", "name", "state", "source", "acres", "geom"]


def _by(rows, key):
    return {getattr(r, key): r for r in rows}


def test_the_basin_window_is_the_one_the_land_task_stages():
    assert BASIN_BBOX == sources.BASIN_BBOX
    assert shapely.from_wkt(BASIN_WKT).equals(shapely.box(*sources.BASIN_BBOX))


def test_nm_trust_keeps_the_surface_in_the_window_and_dissolves_by_township_range_and_beneficiary(spark, fixtures):
    prepared = prep_nm_trust(read_fixture(spark, fixtures["nmslo_trust"]), SHAPELY)
    rows = prepared.collect()
    # eight subdivisions in the file: four touching surface ones become one, the subsurface-only one and the one at Albuquerque are left out
    assert sorted(r.feature_id for r in rows) == ["nm-trust-0190S-0300E-01", "nm-trust-0200S-0300E-02"]
    big = _by(rows, "feature_id")["nm-trust-0190S-0300E-01"]
    assert (big.owner_class, big.owner_name, big.state, big.asset_id) == (CLASS_NM_TRUST, "Common Schools", "NM", "strata.nm_trust")
    assert big.name == "State trust land, T19S R30E" and big.acres == pytest.approx(160.0)
    assert big.srid == 26913
    g = shapely.from_wkb(big.geom_src)
    assert g.geom_type == "Polygon" and g.is_valid  # one polygon, not four squares
    assert g.area == pytest.approx(4 * 402.34**2, rel=1e-6)
    assert _by(rows, "feature_id")["nm-trust-0200S-0300E-02"].owner_name == "University of New Mexico"


def test_nm_trust_names_every_beneficiary_of_the_state_land_office_domain():
    from _prep import NM_BENEFICIARY

    assert set(NM_BENEFICIARY) == {f"{i:02d}" for i in range(1, 46)}


def test_tx_psf_keeps_the_tracts_whose_surface_the_state_owns_and_measures_acres_from_the_geometry(spark, fixtures):
    rows = prep_tx_psf(read_fixture(spark, fixtures["glo_psf"]), SHAPELY).collect()
    assert len(rows) == 3  # 04, the 04 part with DeedAcres 0, and 17; the 07 and 28 tracts are mineral estate only
    assert {r.owner_class for r in rows} == {CLASS_TX_PSF} and {r.state for r in rows} == {"TX"}
    by_name = _by(rows, "name")
    assert set(by_name) == {"School land 04-020099", "Surface-only acquisition 17-000123"}
    t = Transformer.from_crs("EPSG:3857", "EPSG:5070", always_xy=True)
    for r in rows:
        want = shapely.transform(shapely.from_wkb(r.geom_src), lambda xy: np.column_stack(t.transform(xy[:, 0], xy[:, 1]))).area / 4046.8564224
        assert r.acres == pytest.approx(want, rel=1e-6)
    sizes = sorted(round(r.acres) for r in rows)
    assert sizes[0] > 0 and sizes[0] < sizes[1]  # the part that has no DeedAcres still has acres: a half-mile square is a quarter of a mile square
    assert len({r.feature_id for r in rows}) == 3 and all(r.feature_id.startswith("psf-") for r in rows)


def test_the_psf_codes_that_are_kept_are_none_of_the_sold_surface_codes():
    assert not {"07", "08", "15", "16", "28", "99"} & set(PSF_SURFACE)
    assert {"04", "12", "13", "14", "17", "18", "19"} <= set(PSF_SURFACE)
    assert not set(PSF_SURFACE) & set(PSF_MINERALS) and set(PSF_MINERALS) == {"07", "15", "16", "28"}  # 08 is a royalty only


def test_the_tracts_whose_surface_was_sold_are_their_own_class_of_mineral_estate(spark, fixtures):
    rows = prep_tx_psf_minerals(read_fixture(spark, fixtures["glo_psf"]), SHAPELY).collect()
    assert sorted(r.name for r in rows) == ["Hard minerals 28-000009", "Relinquishment Act minerals 07-034773"]
    assert {r.owner_class for r in rows} == {CLASS_TX_MINERALS} and {r.owner_name for r in rows} == {"Permanent School Fund (minerals)"}
    assert all(r.acres > 0 and r.asset_id == "strata.tx_psf_minerals" for r in rows)
    surface = prep_tx_psf(read_fixture(spark, fixtures["glo_psf"]), SHAPELY).collect()
    assert not {r.feature_id for r in rows} & {r.feature_id for r in surface}  # a tract is surface or minerals, not both


def test_texas_federal_land_is_blm_or_other_federal_and_only_federal(spark, fixtures):
    rows = _by(prep_padus_tx(read_fixture(spark, fixtures["padus_tx"]), SHAPELY).collect(), "name")
    assert set(rows) == {"Oklahoma Field Office", "Guadalupe Mountains National Park"}  # the town park is local
    assert (rows["Oklahoma Field Office"].owner_class, rows["Oklahoma Field Office"].owner_name) == (CLASS_BLM, "BLM")
    assert (rows["Guadalupe Mountains National Park"].owner_class, rows["Guadalupe Mountains National Park"].owner_name) == (CLASS_OTHER_FEDERAL, "NPS")
    assert {r.state for r in rows.values()} == {"TX"} and {r.asset_id for r in rows.values()} == {"strata.padus_tx"}
    assert rows["Oklahoma Field Office"].acres == 12029.0


def test_university_lands_sections(spark, fixtures):
    rows = _by(prep_ul_sections(read_fixture(spark, fixtures["ul_sections"]), SHAPELY).collect(), "feature_id")
    assert set(rows) == {"ul-9A42A818-0001", "ul-D2F8BA80-0002"}
    a = rows["ul-9A42A818-0001"]
    assert (a.owner_class, a.state, a.name) == (CLASS_UNIVERSITY, "TX", "Block 13, Section 5, Andrews County")
    assert a.owner_name == "University of Texas System (Permanent University Fund)"
    # a square of 1,609 m in web mercator at 32.3 N is 640 acres on the page and 640 * cos^2(lat) = 458 acres on the ground: acres are on the ground
    assert a.acres == pytest.approx(640 * math.cos(math.radians(32.3)) ** 2, rel=0.02)


def test_public_land_is_one_table_of_every_class_with_the_same_columns(spark, fixtures):
    fed = to_silver(prep_federal_land(read_fixture(spark, fixtures["padus_nm"]), SHAPELY), SHAPELY)
    # the silver federal table has the columns of `prep_federal_land` less the lineage
    out = public_land(fed, [src.prep(read_fixture(spark, fixtures[BRONZE_FIXTURE[src.bronze]]), SHAPELY) for src in PUBLIC_LAND_SOURCES], SHAPELY)
    assert out.columns == COLUMNS
    rows = out.collect()
    counts = {}
    for r in rows:
        counts[r.owner_class] = counts.get(r.owner_class, 0) + 1
    # the padus fixture: the dissolved BLM polygon and the NPS bowtie (federal); the local park is not federal
    # BLM: the dissolved New Mexico polygon and the Texas tract; other federal: the NPS bowtie of New Mexico and the Texas park
    assert counts == {CLASS_BLM: 2, CLASS_OTHER_FEDERAL: 2, CLASS_NM_TRUST: 2, CLASS_TX_PSF: 3, CLASS_TX_MINERALS: 2, CLASS_UNIVERSITY: 2}
    assert set(counts) <= set(OWNER_CLASSES)
    assert len({(r.asset_id, r.feature_id) for r in rows}) == len(rows)
    hero = [r for r in rows if r.feature_id == HERO_FEATURE_ID]
    assert len(hero) == 1 and hero[0].owner_class == CLASS_BLM and hero[0].asset_id == "strata.federal_land"
    other = [r for r in rows if r.owner_class == CLASS_OTHER_FEDERAL][0]
    assert other.owner_name == "NPS"
    for r in rows:
        g = shapely.from_wkb(r.geom)
        assert g.is_valid and -110 < g.bounds[0] and g.bounds[2] < -100 and 30 < g.bounds[1] and g.bounds[3] < 40, r.feature_id  # lon/lat, in the region
        assert r.acres is not None and r.acres > 0 and r.source and r.name


def test_every_public_land_source_has_a_bronze_table_a_registry_row_and_a_distinct_asset_id():
    from _bronze import BY_TABLE

    assert len({s.asset_id for s in PUBLIC_LAND_SOURCES}) == len(PUBLIC_LAND_SOURCES)
    for src in PUBLIC_LAND_SOURCES:
        assert src.bronze in BY_TABLE and src.fmt in ("Shapefile", "GeoJSON") and src.fixes and callable(src.prep)


def test_registry_counts_each_public_land_source_as_it_enters_silver(spark, fixtures):
    from _stats import registry_rows

    got = {}
    for src in PUBLIC_LAND_SOURCES:
        row = registry_rows(src.prep(read_fixture(spark, fixtures[BRONZE_FIXTURE[src.bronze]]), SHAPELY), src.asset_id, src.fmt, geo=SHAPELY, fixes=list(src.fixes)).collect()[0]
        got[src.asset_id] = (row.rows, row.source_crs)
    assert got == {
        "strata.nm_trust": (2, "EPSG:26913"),
        "strata.tx_psf": (3, "EPSG:3857"),
        "strata.tx_psf_minerals": (2, "EPSG:3857"),
        "strata.ul_sections": (2, "EPSG:3857"),
        "strata.padus_tx": (2, "EPSG:4326"),
    }
