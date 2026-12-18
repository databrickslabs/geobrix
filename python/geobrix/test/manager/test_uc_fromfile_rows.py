"""The fixtures of the ranged COG read behind gbx_rst_fromfile (oracle_tables/raster_constructor.py): their expected
values, the fixture files examples/tests/uc_fixtures.py builds, and the wording of the private planner's refusals.
gbx_rst_fromfile has no Unity Catalog function, so no oracle row runs on a warehouse; these tests pin the fixtures.
"""

import importlib.util
import sys
from pathlib import Path
from test._cog_fixture import cog_bytes

import numpy as np
from rasterio.io import MemoryFile

from databricks.labs.gbx.bench import oracles
from databricks.labs.gbx.bench.oracle_tables import raster_constructor as rc
from databricks.labs.gbx.bench.oracle_tables._uc_tile import recipe
from databricks.labs.gbx.pyrx.core import cog_ranges as cr

REPO = Path(__file__).resolve().parents[4]


def _fixtures_module():
    spec = importlib.util.spec_from_file_location(
        "uc_fixtures", REPO / "examples" / "tests" / "uc_fixtures.py"
    )
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_the_pixel_expectations_come_from_the_fixtures_generator():
    d = rc.cog_pixels()
    with MemoryFile(cog_bytes()) as mf, mf.open() as ds:
        assert np.array_equal(ds.read(), d)
    assert d.shape == rc.COG_SHAPE
    want = [float(d[b, 400:1000, 500:1200].mean()) for b in range(3)]
    assert (
        rc._clip_avg() == want
    )  # the clip box is 700 x 600 pixels from column 500, row 400


def test_the_fixture_files_have_the_layout_the_rows_assume(tmp_path):
    sizes = _fixtures_module().build(tmp_path)
    assert set(sizes) == {
        "cog.tif",
        "cog_prefixed.tif",
        "striped.tif",
        "notiff.bin",
        "nogeo.tif",
        "nocrs.tif",
    }
    cog = (tmp_path / "cog.tif").read_bytes()
    assert (tmp_path / "cog_prefixed.tif").read_bytes()[
        rc.FIXTURE_PREFIX_BYTES :
    ] == cog
    assert len(cog) > cr.HEAD_BYTES  # the window's blocks are fetched by ranges
    with MemoryFile((tmp_path / "striped.tif").read_bytes()) as mf, mf.open() as ds:
        assert ds.profile.get("tiled") is not True
    assert not (tmp_path / "notiff.bin").read_bytes().startswith((b"II", b"MM"))


def test_the_clip_window_needs_more_than_one_range_past_the_head():
    from databricks.labs.gbx.uc import tier_b

    class G:
        def getBytes(self):  # noqa: N802
            import shapely.geometry as sg

            return sg.box(405000, 3990000, 412000, 3996000).wkb

        def getSrid(self):  # noqa: N802
            return 32614

    blob = cog_bytes()
    plan = tier_b.fromfile_plan(blob[: cr.HEAD_BYTES], len(blob), G(), None, None)
    assert len(plan["offs"]) > 1 and plan["offs"][0] >= cr.HEAD_BYTES


def test_a_recipe_list_of_doubles_that_arrives_as_text_is_judged_by_value():
    c = recipe(
        "uc_fromfile_clip_pixels",
        "gbx_rst_fromfile",
        "SELECT 1 AS out",
        "approx",
        rc._clip_avg,
    )
    want = rc._clip_avg()
    assert (
        oracles.check_uc_results(
            [c], {c.cid: {"value": [repr(v) for v in want]}}, "/tmp"
        )
        == []
    )
    bad = oracles.check_uc_results(
        [c], {c.cid: {"value": ["1.0", "2.0", "3.0"]}}, "/tmp"
    )
    assert len(bad) == 1 and "uc_fromfile_clip_pixels" in bad[0]


def test_the_4326_width_is_computed_apart_from_the_function():
    from test.manager.test_uc_fromfile import _Geom, _pixels

    import shapely

    from databricks.labs.gbx.uc import tier_b

    ring = list(rc._CLIP_4326_RING)
    assert (
        rc._CLIP_4326_WKT
        == "POLYGON((" + ",".join(f"{x!r} {y!r}" for x, y in ring + ring[:1]) + "))"
    )
    want = rc._clip_4326_width()
    assert want == 702  # pyproj on the ring's vertices and the fixture's grid
    blob = cog_bytes()
    poly = shapely.Polygon(ring)
    plan = tier_b.fromfile_plan(
        blob[: cr.HEAD_BYTES], len(blob), _Geom(poly, 4326), None, None
    )
    chunks = [blob[o : o + n] for o, n in zip(plan["offs"], plan["lens"])]
    tile = tier_b.fromfile_read(
        blob[: cr.HEAD_BYTES],
        len(blob),
        plan["offs"],
        chunks,
        _Geom(poly, 4326),
        None,
        plan["level"],
        "GTiff",
    )
    assert _pixels(tile)[0].shape[2] == want  # the function agrees with it


def test_the_refusals_pin_the_wording_the_planner_raises(tmp_path):
    import pytest

    from databricks.labs.gbx.uc import tier_b

    _fixtures_module().build(tmp_path)
    for expect, name in (
        ("the GeoTIFF is striped. Fix: write it as a COG", "striped.tif"),
        ("reads tiled GeoTIFF/COG files only. Fix:", "notiff.bin"),
    ):
        blob = (tmp_path / name).read_bytes()
        with pytest.raises(ValueError) as exc:
            tier_b.fromfile_plan(blob, len(blob), None, None, None)
        assert expect in str(exc.value)


def test_the_unplaceable_files_pin_the_wording_and_the_levels_agree(tmp_path):
    """No geotransform and no CRS: the planner raises the reason the session gives as an error tile; the fixtures are such files."""
    from test.manager.test_uc_fromfile import _Geom

    import pytest
    import shapely.geometry as sg

    from databricks.labs.gbx.pyrx.functions import _fromfile_impl
    from databricks.labs.gbx.uc import tier_b

    _fixtures_module().build(tmp_path)
    poly = sg.box(405000, 3990000, 412000, 3996000)
    for name, why in (("nogeo.tif", "no geotransform"), ("nocrs.tif", "no CRS")):
        blob = (tmp_path / name).read_bytes()
        with pytest.raises(ValueError) as exc:
            tier_b.fromfile_plan(
                blob[: cr.HEAD_BYTES], len(blob), _Geom(poly, 32614), None, None
            )
        assert f"the raster has {why}" in str(exc.value) and "Fix:" in str(exc.value)
        tile = _fromfile_impl(
            str(tmp_path / name), "GTiff", True, geom=poly.wkb, clip_crs="EPSG:32614"
        )
        assert (
            why in tile["metadata"]["last_error"]
        )  # the session's error tile says the same thing
