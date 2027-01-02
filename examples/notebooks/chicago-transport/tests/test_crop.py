"""The per-site crop of Part 4: the files, the metadata and the SQL that composes the rasters (fake raster bytes, no LiDAR file)."""
import json
import os

import pytest

from lidar_lots import crop

FAKE_TIF = b"II*\x00fake GeoTIFF bytes"
FAKE_PNG = b"\x89PNG\r\n\x1a\nfake"
FAKE_JPG = b"\xff\xd8\xff\xe0fake"


def _site():
    return {"site_id": 3153550684542959116, "site_h3_15": 644733937034387456, "name": "Pilot Travel Center", "site_class": "truck_stop",
            "lon": -87.7009, "lat": 41.6634, "utm_epsg": 32616, "workunit": "IL_4County_Cook_2017", "project": "IL_4_County_QL1_LiDAR_2016_B16",
            "ql": "QL1", "p_method": "Geiger-mode LIDAR", "density_m2": 16.3, "naip_year": 2023, "naip_gsd_m": 0.3, "window_half_m": 250,
            "passes": [{"pass_id": 1, "start_local": "2017-04-17 02:39 CDT", "duration_s": 32.0, "lot_points": 131331},
                       {"pass_id": 2, "start_local": "2017-04-23 00:40 CDT", "duration_s": 16.0, "lot_points": 106851}]}


@pytest.fixture(scope="module")
def lidar_spark(spark):
    from databricks.labs import gbx

    gbx.register(spark)
    return spark


def test_build_crop_writes_every_path(lidar_spark, tmp_path):
    pts = lidar_spark.createDataFrame([(440000.0 + i, 4612000.0 + i, 180.0 + 0.1 * i) for i in range(50)], "x double, y double, z double")
    rasters = {"dsm": FAKE_TIF, "dtm": FAKE_TIF, "ndsm": FAKE_TIF, "hillshade": FAKE_PNG}
    naip = {"cog": FAKE_TIF, "jpg": FAKE_JPG}
    out = crop.build_crop(_site(), rasters, naip, pts, str(tmp_path / "3153550684542959116"))
    assert set(out) == set(crop.PATH_KEYS)
    for k in crop.PATH_KEYS:
        assert os.path.getsize(out[k]) > 0, k
    assert out["laz_path"].endswith("points.laz") and out["hillshade_path"].endswith("hillshade.png")
    assert open(out["naip_jpg_path"], "rb").read() == FAKE_JPG
    back = lidar_spark.read.format("lidar_gbx").load(out["laz_path"])
    assert back.count() == 50
    meta = json.load(open(out["meta_path"]))
    assert meta["site_id"] == "3153550684542959116" and meta["site_h3_15"] == "644733937034387456"   # ids as text: JSON readers lose 64-bit ints
    assert [p["start_local"] for p in meta["passes"]] == ["2017-04-17 02:39 CDT", "2017-04-23 00:40 CDT"]
    assert "x, y and z" in meta["laz"] and "site_points" in meta["laz"] and "EPSG:32616" in meta["laz"]
    assert meta["lidar"]["ql"] == "QL1" and meta["naip"]["year"] == 2023
    assert any("USGS" in c for c in meta["credits"]) and any("USDA" in c for c in meta["credits"])
    assert set(meta["files"]) == {os.path.basename(out[k]) for k in crop.PATH_KEYS if k != "meta_path"}


def test_build_crop_without_naip_writes_no_naip_file(lidar_spark, tmp_path):
    pts = lidar_spark.createDataFrame([(1.0, 2.0, 3.0)], "x double, y double, z double")
    rasters = {"dsm": FAKE_TIF, "dtm": FAKE_TIF, "ndsm": FAKE_TIF, "hillshade": FAKE_PNG}
    site = dict(_site(), naip_year=None, naip_gsd_m=None)
    out = crop.build_crop(site, rasters, None, pts, str(tmp_path / "s"))
    assert out["naip_cog_path"] is None and out["naip_jpg_path"] is None
    assert json.load(open(out["meta_path"]))["naip"] is None


def test_build_crop_refuses_a_missing_raster(lidar_spark, tmp_path):
    pts = lidar_spark.createDataFrame([(1.0, 2.0, 3.0)], "x double, y double, z double")
    with pytest.raises(ValueError, match="hillshade"):
        crop.build_crop(_site(), {"dsm": FAKE_TIF, "dtm": FAKE_TIF, "ndsm": FAKE_TIF}, None, pts, str(tmp_path / "s"))


def test_crop_sql_composes_the_geobrix_raster_functions():
    q = crop.crop_sql("site_rasters")
    for fn in ("gbx_rst_hillshade", "gbx_rst_cog_convert", "gbx_rst_asformat", "gbx_rst_frombands", "gbx_rst_band"):
        assert fn in q, fn
    assert "'PNG'" in q and "'JPEG'" in q and "FROM site_rasters" in q
