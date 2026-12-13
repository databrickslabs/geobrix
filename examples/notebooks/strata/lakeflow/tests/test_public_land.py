"""Public and trust land: the three state and university sources prepared as `silver_public_land` rows, on fixtures."""

import math

import numpy as np
import shapely
from _geo import BASIN_BBOX, BASIN_WKT
from _prep import (
    CLASS_BLM,
    CLASS_NM_TRUST,
    CLASS_OTHER_FEDERAL,
    CLASS_TX_PSF,
    CLASS_UNIVERSITY,
    HERO_FEATURE_ID,
    OWNER_CLASSES,
    PSF_SURFACE,
    prep_federal_land,
    prep_nm_trust,
    prep_tx_psf,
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
    out = public_land(
        fed,
        prep_nm_trust(read_fixture(spark, fixtures["nmslo_trust"]), SHAPELY),
        prep_tx_psf(read_fixture(spark, fixtures["glo_psf"]), SHAPELY),
        prep_ul_sections(read_fixture(spark, fixtures["ul_sections"]), SHAPELY),
        SHAPELY,
    )
    assert out.columns == COLUMNS
    rows = out.collect()
    counts = {}
    for r in rows:
        counts[r.owner_class] = counts.get(r.owner_class, 0) + 1
    # the padus fixture: the dissolved BLM polygon and the NPS bowtie (federal); the local park is not federal
    assert counts == {CLASS_BLM: 1, CLASS_OTHER_FEDERAL: 1, CLASS_NM_TRUST: 2, CLASS_TX_PSF: 3, CLASS_UNIVERSITY: 2}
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
