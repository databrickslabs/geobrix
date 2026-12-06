"""land: the arguments the job passes, the reference files it stages, and what it adopts from a Volume."""

import json
import os
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

LAKEFLOW = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(LAKEFLOW / "transformations"))

pytest.importorskip("pyspark")
import _config as C  # noqa: E402
import yaml  # noqa: E402

from land import land_task as L  # noqa: E402

B = yaml.safe_load((LAKEFLOW / "databricks.yml").read_text())
PARAMS = B["resources"]["jobs"]["raster_genie_lf_job"]["tasks"][0]["spark_python_task"]["parameters"]


def test_the_job_parameters_parse_to_the_variable_defaults():
    defaults = {k: v["default"] for k, v in B["variables"].items()}
    argv = [defaults[p[len("${var.") : -1]] if p.startswith("${var.") else p for p in PARAMS]
    c = C.cfg_from_args(L.parse_args(argv))
    assert c["schema"] == "raster_genie_lf" and c["quarters"] == ["Q1", "Q2", "Q3", "Q4"] and c["standard_res_m"] == 20


def test_defaults_give_the_series_settings():
    c = C.cfg_from_args(L.parse_args([]))
    assert c["standard_year"] == 2024 and c["quarters"] == ["Q1", "Q2", "Q3", "Q4"] and c["standard_res_m"] == 20
    assert c["enhanced_years"] == [2023, 2024] and c["enhanced_cadence"] == "monthly"
    assert C.raw_dir(c) == "/Volumes/geospatial_docs/raster_genie_lf/data/raster-genie"


def test_a_raw_dir_wins_and_the_flags_are_read():
    ns = L.parse_args(
        [
            "--raw-dir",
            "/Volumes/a/b/c/rg",
            "--quarters",
            "Q1",
            "--enhanced-years",
            "2024,2023",
            "--standard-res-m",
            "10",
        ]
    )
    c = C.cfg_from_args(ns)
    assert (
        C.raw_dir(c) == "/Volumes/a/b/c/rg"
        and c["quarters"] == ["Q1"]
        and c["enhanced_years"] == [2023, 2024]
        and c["standard_res_m"] == 10
    )


@pytest.mark.parametrize(
    "flag,value",
    [("--quarters", "Q5"), ("--standard-res-m", "30"), ("--enhanced-cadence", "weekly"), ("--enhanced-years", "x")],
)
def test_a_bad_setting_is_refused_with_a_fix(flag, value):
    with pytest.raises(ValueError, match="Fix|quarters|standard_res_m|enhanced_cadence|years"):
        C.cfg_from_args(L.parse_args([flag, value]))


def test_land_finds_the_bundle_folder_from_its_own_file_and_from_the_path():
    assert Path(L.lakeflow_dir(str(LAKEFLOW / "land" / "land_task.py"))) == LAKEFLOW
    assert Path(L.lakeflow_dir(None)).name in ("lakeflow",)


def test_the_staged_paths_are_the_ones_the_pipeline_reads():
    raw = "/Volumes/c/s/v/raster-genie"
    assert C.counties_path(raw) == f"{raw}/context/counties_48.parquet"
    assert C.block_groups_path(raw) == f"{raw}/context/block_groups_48.parquet"
    assert C.wells_path(raw) == f"{raw}/enhanced/wells/wells.parquet"
    assert C.fire_path(raw) == f"{raw}/fire/smokehouse_creek.parquet"
    assert C.state_path(raw) == f"{raw}/context/state_48.parquet"
    # tiger_counties writes where the pipeline reads
    assert os.path.join(C.dirs(raw)["context"], "counties_48.parquet") == C.counties_path(raw)


def _counties(tmp_path):
    import pyarrow as pa
    import shapely
    from shapely.geometry import box

    from land import sources

    geoms = {"48001": box(0, 0, 1, 1), "48003": box(1, 0, 2, 1), "48005": box(5, 5, 6, 6)}
    table = pa.table(
        {
            "geoid": pa.array(list(geoms), pa.string()),
            "name": pa.array(["a", "b", "c"], pa.string()),
            "geom_wkb": pa.array([shapely.to_wkb(g) for g in geoms.values()], pa.binary()),
        }
    )
    return sources._write_geoparquet(table, str(tmp_path / "counties_48.parquet"))


def test_the_state_outline_is_the_union_of_the_counties(tmp_path):
    counties = _counties(tmp_path)
    dest = L.write_state_outline(counties, str(tmp_path / "state_48.parquet"))
    (outline,) = L.geometries(dest)
    assert outline.area == pytest.approx(3.0) and outline.geom_type == "MultiPolygon"
    assert L.write_state_outline(counties, dest) == dest  # an existing file is kept


def test_counties_meeting_a_box_are_listed_by_fips(tmp_path):
    assert L.counties_meeting(_counties(tmp_path), [(0.5, 0.5, 1.5, 0.6)]) == ["001", "003"]
    assert L.counties_meeting(_counties(tmp_path), [(9, 9, 10, 10)]) == []


def test_wells_become_a_parquet_file_with_the_columns_the_pipeline_selects(tmp_path):
    import pyarrow.parquet as pq

    gj = tmp_path / "wells.geojson"
    gj.write_text(
        json.dumps(
            {
                "features": [
                    {
                        "geometry": {"type": "Point", "coordinates": [-101.5, 32.0]},
                        "properties": {
                            "API": 42001,
                            "CompanyName": "Op",
                            "ZoneStatus": "OA",
                            "HoleDirection": "V",
                            "SpudDate": 0,
                            "County": "Andrews",
                        },
                    },
                    {"geometry": None, "properties": {}},
                ]
            }
        )
    )
    dest = L.write_wells_parquet(str(gj), str(tmp_path / "wells.parquet"))
    t = pq.read_table(dest)
    assert t.column_names == ["api", "operator", "status", "type", "spud_date", "county", "lon", "lat"]
    assert t.num_rows == 1 and t.column("api").to_pylist() == ["0000042001"]


def test_wc_tile_names_the_three_degree_tile():
    assert L.wc_tile("ESA_WorldCover_10m_2021_v200_N30W099_Map") == "N30W099"
    assert L.wc_tile("odd id!") == "odd_id"


def _x(tmp_path, held=()):
    X = MagicMock()
    X.downloads = "c.s.downloads"
    return X


def test_a_master_that_is_on_the_volume_and_valid_is_adopted_not_fetched(tmp_path, monkeypatch):
    good, bad, gone = tmp_path / "good.tif", tmp_path / "bad.tif", tmp_path / "gone.tif"
    good.write_bytes(b"x" * 10)
    bad.write_bytes(b"y" * 5)
    monkeypatch.setattr(L, "valid_master", lambda p, current=True, res_m=None: p.endswith("good.tif") and res_m == 20)
    recorded = []
    monkeypatch.setattr(L.ledger, "held", lambda spark, table, product, keys: {"in_ledger"})
    monkeypatch.setattr(L.ledger, "record", lambda spark, table, rows: recorded.extend(rows))
    pairs = [("in_ledger", str(tmp_path / "x.tif")), ("good", str(good)), ("bad", str(bad)), ("gone", str(gone))]
    held, adopted = L.held_or_adopt(_x(tmp_path), "s2_l2a", pairs, res_m=20)
    assert held == {"in_ledger", "good"} and adopted == 1
    assert recorded == [dict(asset_id="good", product="s2_l2a", path=str(good), size=10, valid=True)]


def test_an_unreadable_master_is_not_valid(tmp_path):
    f = tmp_path / "a.tif"
    f.write_bytes(b"not a tiff")
    assert L.valid_master(str(f)) is False
    assert L.valid_master(str(tmp_path / "missing.tif")) is False


def test_stage_scene_takes_the_grid_band_of_the_standard_tier(monkeypatch):
    from land import scenes

    seen = {}

    def fake_stack(files, out, bands, ref, boa_offset, mask_scl, stats, block_cache=None, scratch=None):
        seen.update(ref=ref, mask=mask_scl)
        raise RuntimeError("stop")

    monkeypatch.setattr(scenes, "stack_scene", fake_stack)
    res = scenes.stage_scene("{}", "/x.tif", "05.10", mask_scl=False, ref="B11")
    assert seen == {"ref": "B11", "mask": False} and res[2].startswith("RuntimeError")
    scenes.stage_scene("{}", "/x.tif", "05.10")
    assert seen == {"ref": "B04", "mask": True}


def test_land_writes_no_table_the_pipeline_owns():
    """The pipeline owns aois, wells, population_bg, coverage and index_summary: land saves only s2_scene_assets as a table."""
    src = (LAKEFLOW / "land" / "land_task.py").read_text()
    assert src.count("saveAsTable(") == 1 and "saveAsTable(X.scene_assets)" in src


def _cog(path, res=20.0, version=None):
    """A small seven-band GeoTIFF with overviews, the pixel size `res`, and the stack-version tag `version` (None: no tag)."""
    import numpy as np
    import rasterio
    from rasterio.enums import Resampling
    from rasterio.transform import from_origin

    data = np.ones((7, 64, 64), dtype="uint16")
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=64,
        height=64,
        count=7,
        dtype="uint16",
        crs="EPSG:32614",
        transform=from_origin(500000, 3600000, res, res),
    ) as dst:
        dst.write(data)
        dst.build_overviews([2, 4], Resampling.average)
        if version is not None:
            dst.update_tags(GBX_STACK_VERSION=str(version))
    return str(path)


def test_a_current_master_at_the_asked_pixel_size_is_valid(tmp_path):
    from land.scenes import STACK_VERSION

    f = _cog(tmp_path / "a.tif", 20.0, STACK_VERSION)
    assert L.valid_master(f, res_m=20) is True and L.valid_master(f) is True


def test_a_stale_master_is_not_adopted(tmp_path):
    """An old stack version, no version tag (an unmasked scene from before the mask), or the wrong pixel size."""
    from land.scenes import STACK_VERSION

    assert L.valid_master(_cog(tmp_path / "old.tif", 20.0, STACK_VERSION - 1)) is False
    assert L.valid_master(_cog(tmp_path / "untagged.tif", 20.0, None)) is False
    ten = _cog(tmp_path / "ten.tif", 10.0, STACK_VERSION)
    assert L.valid_master(ten, res_m=20) is False and L.valid_master(ten, res_m=10) is True


def test_every_stage_asks_for_the_pixel_size_of_its_tier():
    src = (LAKEFLOW / "land" / "land_task.py").read_text()
    assert src.count('held_or_adopt(X, "s2_l2a"') == 3
    assert src.count('res_m=c["standard_res_m"])') == 1 and src.count("res_m=10)") == 2
    assert "current=False" not in src
