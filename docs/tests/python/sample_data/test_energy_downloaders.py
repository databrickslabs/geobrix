"""
Tests for the HRRR and EIA pipeline downloader pages: each example runs with the downloader's offline seam.

Documentation: docs/docs/sample-data/hrrr-zarr-downloader.mdx, eia-pipelines-downloader.mdx
Run: gbx:test:python-docs --path sample_data/test_energy_downloaders.py --skip-build
"""
import datetime as dt
import inspect
import json

import numpy as np
import pytest

from . import energy_downloaders as ex

BOX = "(-104.0, 30.0, -100.0, 33.0)"


def _fake_hour(path, t):
    """One HRRR hour as the archive serves it, cut to the box's corner of the real grid."""
    import xarray as xr

    var = path.rstrip("/").split("/")[-1]
    y = -1_000_000.0 + 3000.0 * np.arange(300)
    x = -700_000.0 + 3000.0 * np.arange(300)
    v = np.full((300, 300), t.hour + {"TMP": 270.0, "UGRD": 5.0, "VGRD": -5.0}[var], "f2")
    dims = ("projection_y_coordinate", "projection_x_coordinate")
    return xr.Dataset(
        {var: (dims, v, {"units": "K" if var == "TMP" else "m s-1"})},
        coords={"projection_y_coordinate": y, "projection_x_coordinate": x},
    )


def _pipelines(url, params):
    n = 31 if "Crude" in url else 1229
    if params.get("returnCountOnly"):
        return {"count": n}
    feats = [
        {
            "type": "Feature",
            "properties": {"objectid": i},
            "geometry": {"type": "LineString", "coordinates": [[-102.0, 31.0], [-101.5, 31.5]]},
        }
        for i in range(n)
    ]
    return {"type": "FeatureCollection", "features": feats}


@pytest.mark.structure
def test_the_hrrr_example_names_real_options():
    from databricks.labs.gbx.sample import HrrrZarrDownloader

    params = set(inspect.signature(HrrrZarrDownloader.download).parameters)
    for opt in ("start", "end", "bbox", "name"):
        assert opt in params and f"{opt}=" in ex.HRRR_CUBE
    compile(ex.HRRR_CUBE, "hrrr", "exec")
    compile(ex.HRRR_READ, "hrrr_read", "exec")


@pytest.mark.structure
def test_the_eia_example_names_the_real_call():
    from databricks.labs.gbx.sample import EiaPipelinesDownloader

    assert list(inspect.signature(EiaPipelinesDownloader.download).parameters) == ["self", "bbox", "out_dir"]
    compile(ex.EIA_PIPELINES, "eia", "exec")
    compile(ex.EIA_READ, "eia_read", "exec")


def test_the_hrrr_example_runs(spark, tmp_path, monkeypatch):
    import xarray as xr

    import databricks.labs.gbx.sample as sample
    from databricks.labs.gbx.sample.hrrr_zarr import HrrrZarrDownloader

    class Offline(HrrrZarrDownloader):
        def __init__(self, *a, **k):
            super().__init__(*a, _open=_fake_hour, **k)

        def download(self, *a, **k):
            assert k["spark"] is spark  # the example passes the session
            return super().download(*a, **k)

    monkeypatch.setattr(sample, "HrrrZarrDownloader", Offline)
    code = ex.HRRR_CUBE.replace("/Volumes/main/geo/energy", str(tmp_path))
    short = code.replace("dt.datetime(2021, 2, 20, 23)", "dt.datetime(2021, 2, 13, 2)")
    assert short != code  # the test runs three hours, not 192
    ns: dict = {}
    ns["spark"] = spark
    exec(short, ns)
    assert ns["cube"] == str(tmp_path / "uri_hrrr.zarr")
    ds = xr.open_zarr(ns["cube"], consolidated=False)
    assert sorted(v for v in ds.data_vars if v != "spatial_ref") == ["TMP", "UGRD", "VGRD"]
    assert ds.sizes["time"] == 3 and ds["TMP"].dims == ("time", "y", "x")
    assert ds["TMP"].attrs["grid_mapping"] == "spatial_ref"
    assert ds.y.values[0] > ds.y.values[-1]  # north-up
    assert "Lambert" in ds["spatial_ref"].attrs["crs_wkt"]
    read = ex.HRRR_READ.replace("/Volumes/main/geo/energy", str(tmp_path))
    exec(read, {})


def test_the_eia_example_runs(spark, tmp_path, monkeypatch):
    import databricks.labs.gbx.sample as sample
    from databricks.labs.gbx.sample.eia_pipelines import EiaPipelinesDownloader

    class Offline(EiaPipelinesDownloader):
        def __init__(self):
            super().__init__(_get=_pipelines)

    monkeypatch.setattr(sample, "EiaPipelinesDownloader", Offline)
    assert BOX in ex.EIA_PIPELINES
    code = ex.EIA_PIPELINES.replace("/Volumes/main/geo/energy", str(tmp_path))
    ns: dict = {}
    exec(code, ns)
    assert ns["counts"] == {"crude_oil_pipelines": 31, "natural_gas_pipelines": 1229}
    gj = json.loads((tmp_path / "pipelines" / "crude_oil_pipelines.geojson").read_text())
    assert len(gj["features"]) == 31 and gj["features"][0]["geometry"]["type"] == "LineString"
    lines = spark.read.format("geojson_gbx").load(str(tmp_path / "pipelines"))
    assert lines.count() == 31 + 1229
    lines.select("geom_0", "geom_0_srid").show(3)
