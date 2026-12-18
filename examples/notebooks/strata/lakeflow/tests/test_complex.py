"""The complex polygons: triage, parts, H3 chips, the level-of-detail bands and the grid cells, on the host.

The geometry functions are stand-ins (tests/complex_geo.py); `gbx_st_subdivide` is the real one. The product `st_simplify`,
`st_makevalid` and `h3_tessellateaswkb` are checked by the dev run.
"""

import math

import numpy as np
import shapely
import complex
from complex import (
    BAND_TOLERANCE,
    BANDS,
    MIN_ZOOM,
    band_for_zoom,
    band_report,
    cells,
    complex_chips,
    complex_parts,
    hausdorff_fn,
    lod_bands,
    lod_violations,
    px_degrees,
    triage,
    zooms_of_band,
)
from complex_geo import COMPLEX_SHAPELY as GEO
from pyspark.sql import functions as F
from pyspark.sql.types import BinaryType, LongType, StringType, StructField, StructType

import pytest

pytestmark = pytest.mark.filterwarnings("ignore")

SCHEMA = StructType([StructField("asset_id", StringType()), StructField("feature_id", StringType()), StructField("geom", BinaryType())])


def _ring(cx, cy, r, n, seed, rough=0.03):
    """A star-shaped ring of `n` vertices: a circle with harmonics whose size falls with the frequency (a coast)."""
    rng = np.random.default_rng(seed)
    t = np.linspace(0, 2 * math.pi, n, endpoint=False)
    k = np.arange(1, 400)
    amp = rough / k**1.1
    rad = r * (1 + sum(a * np.sin(kk * t + p) for a, kk, p in zip(amp, k, rng.uniform(0, 6.28, len(k)))))
    return np.c_[cx + rad * np.cos(t), cy + rad * np.sin(t)]


def coast(n=12_000, holes=3, seed=1):
    """A polygon about 1 degree wide, with `n` vertices in its shell, `holes` holes and a second part."""
    shell = _ring(-103.5, 32.0, 0.5, n, seed)
    inner = [shapely.Polygon(_ring(-103.5 + dx, 32.0, 0.05, 600, seed + 10 + i, 0.05)) for i, dx in enumerate(np.linspace(-0.25, 0.25, holes))]
    main = shapely.Polygon(shell, [list(h.exterior.coords) for h in inner])
    island = shapely.Polygon(_ring(-102.4, 32.0, 0.1, 800, seed + 99))
    assert main.is_valid and island.is_valid
    return shapely.MultiPolygon([main, island])


def frame(spark, rows):
    return spark.createDataFrame([("strata.federal_land", fid, shapely.to_wkb(g)) for fid, g in rows], SCHEMA)


@pytest.fixture(scope="module")
def complex_fixture(spark):
    return frame(spark, [("hero", coast())])


def make_polys(spark, vertices):
    t = np.linspace(0, 2 * math.pi, 100)
    rows = []
    for i, n in enumerate(vertices):
        a = np.linspace(0, 2 * math.pi, n, endpoint=False)
        rows.append((f"f{i}", shapely.Polygon(np.c_[-103 + 0.1 * np.cos(a), 32 + 0.1 * np.sin(a)])))
    return frame(spark, rows).withColumn("vertices_expected", F.lit(0))


def test_triage_only_takes_complexes(spark):
    df = make_polys(spark, vertices=[10, 60000])
    got = triage(df, 50000, geo=GEO).collect()
    assert [r.vertices for r in got] == [60001]  # a closed ring repeats its first point
    assert [r.feature_id for r in got] == ["f1"]


def test_triage_threshold_is_strict(spark):
    df = make_polys(spark, vertices=[50, 51])
    assert [r.feature_id for r in triage(df, 51, geo=GEO).collect()] == ["f1"]


def test_band_for_zoom():
    assert [band_for_zoom(z) for z in (5, 7, 8, 10, 11, 13, 14, 15)] == [0, 0, 1, 1, 2, 2, 3, 3]
    assert band_for_zoom(20) == 3 and band_for_zoom(0) == 0


def test_zooms_of_band_cover_the_pyramid_once():
    zooms = [z for b in BANDS for z in zooms_of_band(b)]
    assert zooms == list(range(MIN_ZOOM, 16))
    assert zooms_of_band(1, lo=9) == [9, 10]


def test_bands_reduce_vertices_monotonically(complex_fixture):
    rows = lod_bands(complex_fixture, geo=GEO).groupBy("band").agg(F.sum(GEO.npoints(F.col("geom"))).alias("v")).orderBy("band").collect()
    assert [r.band for r in rows] == [0, 1, 2, 3]
    vs = [r.v for r in rows]
    assert vs == sorted(vs) and len(set(vs)) == 4, vs
    assert vs[0] < vs[-1] / 20, vs


def test_band_three_is_the_original(complex_fixture):
    orig = complex_fixture.collect()[0].geom
    band3 = lod_bands(complex_fixture, bands=(3,), geo=GEO).collect()[0].geom
    assert bytes(band3) == bytes(orig)


def test_every_band_geometry_is_valid(complex_fixture):
    out = lod_bands(complex_fixture, geo=GEO)
    assert out.count() == 4
    assert out.where(~GEO.isvalid(F.col("geom"))).count() == 0


@F.udf(BinaryType())
def _bowtie(b, tol):
    """A simplify that breaks validity: the shapely one never does (GEOS repairs its own Douglas-Peucker)."""
    g = shapely.from_wkb(b)
    x0, y0, x1, y1 = g.bounds
    return shapely.to_wkb(shapely.Polygon([(x0, y0), (x1, y1), (x1, y0), (x0, y1)]))


class BowtieGeo(type(GEO)):
    def simplify(self, g, tolerance):
        return _bowtie(g, F.lit(tolerance))


class NothingGeo(type(GEO)):
    """A simplify that reduces every geometry to nothing, as the product `st_simplify` does to a polygon below its tolerance."""

    def simplify(self, g, tolerance):
        return F.lit(None).cast("binary")


def test_a_repair_happens_where_simplify_breaks_validity(complex_fixture):
    geo = BowtieGeo()
    broken = complex_fixture.select(F.lit("a").alias("asset_id"), F.lit("f").alias("feature_id"), geo.simplify(F.col("geom"), 0.01).alias("geom"))
    assert broken.where(~geo.isvalid(F.col("geom"))).count() == 1  # the premise: simplify gives an invalid bow-tie
    out = lod_bands(complex_fixture, geo=geo)
    assert out.where(F.col("band") < 3).count() == 3
    assert out.where(~geo.isvalid(F.col("geom"))).count() == 0
    assert out.where(geo.npoints(F.col("geom")) == 0).count() == 0


def test_a_small_polygon_is_kept_in_every_band(spark):
    """The simplify keeps every ring, so a polygon far below the tolerance is not dropped (the product st_simplify drops it)."""
    tiny = shapely.Polygon([(-103, 32), (-103.0001, 32), (-103.0001, 32.0001), (-103, 32.0001)])
    out = lod_bands(frame(spark, [("tiny", tiny)]), geo=GEO).collect()
    assert sorted(r.band for r in out) == [0, 1, 2, 3]
    assert all(shapely.from_wkb(r.geom).geom_type == "Polygon" and not shapely.from_wkb(r.geom).is_empty for r in out)


def test_the_tolerance_is_half_a_pixel_at_the_top_zoom_of_the_band_at_32n():
    """A pixel is 360 / (512 * 2^z) * cos(32 deg) degrees: z7 0.004658, z10 0.000582, z13 0.0000728. The tolerance is half of that."""
    assert math.isclose(px_degrees(7), 360 / (512 * 2**7) * math.cos(math.radians(32)), rel_tol=1e-12)
    assert math.isclose(px_degrees(7), 0.004658, rel_tol=1e-3)
    assert [BAND_TOLERANCE[b] for b in (0, 1, 2)] == [0.5 * px_degrees(7), 0.5 * px_degrees(10), 0.5 * px_degrees(13)]
    assert BAND_TOLERANCE[3] is None
    assert all(BAND_TOLERANCE[b] <= px_degrees(complex.band_top_zoom(b)) for b in (0, 1, 2))
    assert 0.01 > 2 * px_degrees(7)  # the old fixed tolerance at z7 was 2.1 pixels


def stairs(step=0.012, n=40, x0=-103.8, y0=32.0):
    """A PLSS-like boundary: a staircase of square steps of `step` degrees, climbing, closed by a straight return, plus a hole
    and an island smaller than the old tolerance. The old 0.01 tolerance turns the steps into one diagonal."""
    ring = [(x0, y0)]
    for i in range(n):
        ring += [(x0 + (i + 1) * step, y0 + i * step), (x0 + (i + 1) * step, y0 + (i + 1) * step)]
    ring += [(x0 + n * step, y0 + n * step + 0.1), (x0 - 0.1, y0 + n * step + 0.1), (x0 - 0.1, y0)]
    hole = shapely.box(x0 + 0.1, y0 + 0.4, x0 + 0.1 + 0.008, y0 + 0.4 + 0.008)  # 0.008 degrees: under the old tolerance
    main = shapely.Polygon(ring, [list(hole.exterior.coords)])
    island = shapely.box(x0 - 0.05, y0 - 0.05, x0 - 0.05 + 0.008, y0 - 0.05 + 0.008)
    assert main.is_valid
    return shapely.MultiPolygon([main, island])


def test_every_band_is_within_a_pixel_of_the_original(spark):
    rep = band_report(frame(spark, [("plss", stairs())]), geo=GEO)
    assert [r.band for r in rep] == [0, 1, 2, 3]
    assert all(r.hausdorff_px <= 1.0 for r in rep), rep
    assert rep[3].hausdorff_px == 0.0 and lod_violations(rep) == []
    assert all(r.dropped == 0 and r.worst == "plss" for r in rep)
    # the hole and the island stay: band 0 has the main polygon's two rings and the island
    band0 = lod_bands(frame(spark, [("plss", stairs())]), bands=(0,), geo=GEO).collect()[0].geom
    g = shapely.from_wkb(band0)
    assert len(g.geoms) == 2 and sum(len(p.interiors) for p in g.geoms) == 1


def test_the_check_fails_with_the_old_fixed_tolerances(spark, monkeypatch):
    """The old 0.01 degrees at z7 is 2.1 px north-south at 32N (the dev run measured 3.9 px against the real boundary)."""
    monkeypatch.setattr(complex, "BAND_TOLERANCE", {0: 0.01, 1: 0.001, 2: 0.0001, 3: None})
    rep = band_report(frame(spark, [("plss", stairs())]), geo=GEO)
    bad = lod_violations(rep)
    assert [r.band for r in rep if r.hausdorff_px > 1.0] == [0], rep
    assert len(bad) == 1 and bad[0].startswith("band 0 lies ") and "z7" in bad[0] and "plss" in bad[0]


def test_hausdorff_matches_shapely_on_outlines_and_counts_a_dropped_ring():
    h = hausdorff_fn()
    a = shapely.LineString([(0, 0), (1, 0.5), (2, 0), (3, 1)])
    b = shapely.LineString([(0, 0), (3, 1)])
    assert math.isclose(h(shapely.to_wkb(a), shapely.to_wkb(b)), shapely.hausdorff_distance(a, b), rel_tol=1e-12)
    big = shapely.box(0, 0, 10, 10)
    small = shapely.box(4, 4, 4.5, 4.5)
    with_hole = shapely.Polygon(big.exterior.coords, [small.exterior.coords])
    d = h(shapely.to_wkb(with_hole), shapely.to_wkb(big))  # the hole's ring is gone from `big`
    assert math.isclose(d, shapely.hausdorff_distance(with_hole.boundary, big.boundary), rel_tol=1e-12) and d > 3
    assert h(shapely.to_wkb(big), shapely.to_wkb(big)) == 0.0
    assert math.isclose(h(shapely.to_wkb(small), None), math.hypot(0.5, 0.5))  # the whole feature is gone: its diagonal
    assert h(None, shapely.to_wkb(big)) is None


def test_parts_are_small_and_cover_the_polygon(spark, complex_fixture):
    parts = complex_parts(complex_fixture, 256, geo=GEO)
    rows = parts.collect()
    assert len(rows) > 12_000 / 256
    assert sorted(r.part for r in rows) == list(range(1, len(rows) + 1))
    geoms = [shapely.from_wkb(r.geom) for r in rows]
    # a part may keep a few over the limit when a cut cannot settle: the bulk is under it
    assert sum(shapely.get_num_coordinates(g) <= 256 for g in geoms) >= 0.95 * len(geoms)
    whole = shapely.from_wkb(complex_fixture.collect()[0].geom)
    assert math.isclose(sum(g.area for g in geoms), whole.area, rel_tol=1e-9)
    assert {r.feature_id for r in rows} == {"hero"}


def test_chips_cover_the_part_and_core_cells_are_whole(spark):
    poly = shapely.Polygon(_ring(-103.5, 32.0, 0.12, 200, 5))
    parts = frame(spark, [("hero", poly)]).withColumn("part", F.lit(1))
    rows = complex_chips(parts, 8, geo=GEO).collect()
    assert rows and len({r.cell for r in rows}) == len(rows)
    assert {r.core for r in rows} == {True, False}
    chips = [shapely.from_wkb(r.chip) for r in rows]
    assert math.isclose(sum(c.area for c in chips), poly.area, rel_tol=1e-6)
    for r, c in zip(rows, chips):
        assert c.within(poly.buffer(1e-9)), r.cell
    assert set(parts.columns) >= {"asset_id", "feature_id"}
    assert complex_chips(parts, 8, geo=GEO).columns == ["asset_id", "feature_id", "cell", "core", "chip"]


def test_cells_cut_along_the_grid_and_lose_nothing(spark, complex_fixture):
    out = cells(complex_fixture, zoom=9, geo=GEO).collect()
    assert len(out) > 4
    whole = shapely.from_wkb(complex_fixture.collect()[0].geom)
    pieces = [shapely.from_wkb(r.geom) for r in out]
    assert math.isclose(sum(p.area for p in pieces), whole.area, rel_tol=1e-9)
    assert math.isclose(shapely.union_all(pieces).area, whole.area, rel_tol=1e-9)
    n = 2**9
    for p in pieces:  # each piece sits in one cell of 360/512 degrees
        x0, _, x1, _ = p.bounds
        assert math.floor((x0 + 180) / 360 * n + 1e-9) == math.floor((x1 + 180) / 360 * n - 1e-9)
    assert {r.feature_id for r in out} == {"hero"} and out[0].asset_id == "strata.federal_land"


def test_a_piece_that_is_a_geometry_collection_keeps_its_polygons(spark):
    """A part that only touches a cell edge makes a line there: the intersection is a polygon and a line. Only the polygon stays."""
    west = shapely.box(-103.8, 31.5, -103.5, 31.7)  # inside the cell [-104.0625, -103.359375] at z9
    touching = shapely.box(-103.359375, 31.5, -103.2, 31.7)  # shares the cell's east edge
    both = shapely.MultiPolygon([west, touching])
    raw = shapely.intersection(both, shapely.box(-104.0625, 31.0, -103.359375, 32.0))
    assert raw.geom_type == "GeometryCollection"  # the premise
    out = cells(frame(spark, [("f", both)]), zoom=9, geo=GEO).collect()
    pieces = {(r.cell_x, r.cell_y): shapely.from_wkb(r.geom) for r in out}
    assert all(g.geom_type in ("Polygon", "MultiPolygon") for g in pieces.values()), {k: g.geom_type for k, g in pieces.items()}
    assert math.isclose(sum(g.area for g in pieces.values()), both.area, rel_tol=1e-9)
    mine = [g for k, g in pieces.items() if g.intersects(west)]
    assert mine and math.isclose(mine[0].area, west.area, rel_tol=1e-9)


def test_band_report_counts_the_repairs_and_the_vanished(spark, complex_fixture):
    geo = BowtieGeo()
    rows = {r.band: (r.rows, r.repaired, r.dropped) for r in band_report(complex_fixture, geo=geo)}
    assert rows[0] == (1, 1, 0) and rows[1] == (1, 1, 0) and rows[2] == (1, 1, 0)  # the bow-tie is invalid: one repair each
    assert rows[3] == (1, 0, 0)  # the original is valid
    tiny = frame(spark, [("tiny", shapely.Polygon([(-103, 32), (-103.0001, 32), (-103.0001, 32.0001), (-103, 32.0001)]))])
    plain = {r.band: (r.rows, r.repaired, r.dropped) for r in band_report(tiny, geo=GEO)}
    assert plain[0] == (1, 0, 0) and plain[3] == (1, 0, 0)  # a small polygon is kept now: the simplify preserves every ring
    gone = {r.band: r.dropped for r in band_report(tiny, geo=NothingGeo())}
    assert gone == {0: 1, 1: 1, 2: 1, 3: 0}
