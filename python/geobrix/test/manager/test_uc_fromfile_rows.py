"""The workspace rows of gbx_rst_fromfile (oracle_tables/raster_constructor.py, _UC_FROMFILE): their `{vol}` fixtures, their
expected values, and the fixture files the gate stages. The rows run on a warehouse; these tests pin what does not need one.
"""

import importlib.util
import sys
from pathlib import Path
from test._cog_fixture import cog_bytes

import numpy as np
from rasterio.io import MemoryFile

from databricks.labs.gbx.bench import oracles, probes
from databricks.labs.gbx.bench.oracle_tables import raster_constructor as rc
from databricks.labs.gbx.pyrx.core import cog_ranges as cr

REPO = Path(__file__).resolve().parents[4]
UC_ROWS = {c.cid: c for c in rc._UC_FROMFILE}
READ_ROWS = {
    c.cid: c for c in rc._UC_FROMFILE_READS
}  # what the function gives for a FILE it may read


def _fixtures_module():
    spec = importlib.util.spec_from_file_location(
        "uc_fixtures", REPO / "examples" / "tests" / "uc_fixtures.py"
    )
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_the_rows_are_uc_recipes_of_fromfile_in_the_slice():
    assert set(UC_ROWS) == {
        "uc_fromfile_clip", "uc_fromfile_clip_pixels", "uc_fromfile_clip_ranges", "uc_fromfile_full_pixels",
        "uc_fromfile_resolution", "uc_fromfile_outside_null", "uc_fromfile_geom4326", "uc_fromfile_offset_file",
        "uc_fromfile_striped_refused", "uc_fromfile_not_tiff_refused",
        "uc_fromfile_no_geotransform_refused", "uc_fromfile_no_crs_refused", "uc_fromfile_external_file_canary",
    }  # fmt: skip
    in_slice = {c.cid for c in probes.uc_slice_cases(("RASTER_CONSTRUCTOR",))}
    assert set(UC_ROWS) <= in_slice
    assert all(
        c.fn == "gbx_rst_fromfile" and c.surfaces == ("uc",) and c.sql
        for c in UC_ROWS.values()
    )


def test_rows_that_read_an_external_file_expect_the_platform_refusal():
    """Databricks SQL 2026.49 refuses a UC function that reads an external FILE's bytes when the statement runs. Every
    row that calls the installed function on one expects that refusal; the one that casts at the top level still reads.
    """
    refused = {cid for cid, c in UC_ROWS.items() if c.kind == "raises"}
    assert refused == set(UC_ROWS) - {"uc_fromfile_clip_ranges"}
    assert len(refused) == 12  # the 11 rows that called the function, and the canary
    assert all(UC_ROWS[cid].expect == rc.FILE_ACCESS_REFUSED for cid in refused)
    assert UC_ROWS["uc_fromfile_clip_ranges"].kind == "exact"
    # the statements are the read rows' own: only the judgement changed
    assert all(UC_ROWS[cid].sql == READ_ROWS[cid].sql for cid in READ_ROWS)


def test_the_canary_reads_a_whole_external_file_and_is_judged_by_the_refusal():
    c = UC_ROWS["uc_fromfile_external_file_canary"]
    assert "to_file('{vol}/fixtures/cog.tif')" in c.sql and "gbx_rst_fromfile(" in c.sql
    msg = "[FILE_ACCESS_IN_CATALOG_OBJECT.READ] File access in the function X is limited to reading BLOBs."
    assert oracles.check_uc_results([c], {c.cid: {"error": msg}}, "/tmp") == []
    # a warehouse before 2026.49 reads the file: the row fails there, and says so
    bad = oracles.check_uc_results([c], {c.cid: {"value": 2000}}, "/tmp")
    assert len(bad) == 1 and "uc_fromfile_external_file_canary" in bad[0]
    other = oracles.check_uc_results(
        [c], {c.cid: {"error": "the GeoTIFF is striped"}}, "/tmp"
    )
    assert len(other) == 1 and "FILE_ACCESS_IN_CATALOG_OBJECT" in other[0]


def test_vol_and_q_are_substituted_and_an_unset_vol_names_no_real_folder():
    sql = UC_ROWS["uc_fromfile_clip"].sql
    out = oracles.render_recipe(sql, "`c`.`s`.", vol="/Volumes/c/s/v/uc-it/abc/")
    assert "to_file('/Volumes/c/s/v/uc-it/abc/fixtures/cog.tif')" in out
    assert (
        "`c`.`s`.gbx_rst_fromfile(" in out and "{vol}" not in out and "{q}" not in out
    )
    assert oracles.FIXTURES_VOL_UNSET in oracles.render_recipe(sql, "")
    ((cid, stmt),) = oracles.uc_sql(
        [UC_ROWS["uc_fromfile_clip"]], "c", "s", "/tmp", vol="/Volumes/x/y/z"
    )
    assert "/Volumes/x/y/z/fixtures/cog.tif" in stmt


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
    c = READ_ROWS["uc_fromfile_clip_pixels"]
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


def test_the_refusal_rows_pin_the_wording_the_function_raises(tmp_path):
    import pytest

    from databricks.labs.gbx.uc import tier_b

    _fixtures_module().build(tmp_path)
    for cid, name in (
        ("uc_fromfile_striped_refused", "striped.tif"),
        ("uc_fromfile_not_tiff_refused", "notiff.bin"),
    ):
        row = READ_ROWS[cid]
        assert row.kind == "raises" and "Fix:" in row.expect
        blob = (tmp_path / name).read_bytes()
        with pytest.raises(ValueError) as exc:
            tier_b.fromfile_plan(blob, len(blob), None, None, None)
        assert row.expect in str(exc.value)
        assert oracles.check_error(row, RuntimeError(str(exc.value))) is None
        assert (
            oracles.check_error(row, RuntimeError("some other error. Fix: do x"))
            is not None
        )


def test_the_unplaceable_rows_pin_the_wording_and_the_levels_agree(tmp_path):
    """No geotransform and no CRS: UC raises the reason the session gives as an error tile, and the fixtures are such files."""
    from test.manager.test_uc_fromfile import _Geom

    import pytest
    import shapely.geometry as sg

    from databricks.labs.gbx.pyrx.functions import _fromfile_impl
    from databricks.labs.gbx.uc import tier_b

    _fixtures_module().build(tmp_path)
    poly = sg.box(405000, 3990000, 412000, 3996000)
    for cid, name, why in (
        ("uc_fromfile_no_geotransform_refused", "nogeo.tif", "no geotransform"),
        ("uc_fromfile_no_crs_refused", "nocrs.tif", "no CRS"),
    ):
        row = READ_ROWS[cid]
        assert row.kind == "raises" and why in row.expect
        blob = (tmp_path / name).read_bytes()
        with pytest.raises(ValueError) as exc:
            tier_b.fromfile_plan(
                blob[: cr.HEAD_BYTES], len(blob), _Geom(poly, 32614), None, None
            )
        assert row.expect in str(exc.value) and "Fix:" in str(exc.value)
        assert oracles.check_error(row, RuntimeError(str(exc.value))) is None
        tile = _fromfile_impl(
            str(tmp_path / name), "GTiff", True, geom=poly.wkb, clip_crs="EPSG:32614"
        )
        assert (
            why in tile["metadata"]["last_error"]
        )  # the session's error tile says the same thing
