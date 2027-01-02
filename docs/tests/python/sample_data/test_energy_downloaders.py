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


def _fake_run(path, t):
    """One HRRR forecast store as the archive serves it: 18 steps labelled by forecast_period, and a value that
    codes the run's hour and the step (100 * run hour + step), so the test sees which run and step the cube holds."""
    import re

    import xarray as xr

    run_hour = int(re.search(r"_(\d{2})z_fcst\.zarr/", path).group(1))
    var = path.rstrip("/").split("/")[-1]
    y = 200_000.0 + 3000.0 * np.arange(150)  # the Indiana shore's part of the real grid
    x = 700_000.0 + 3000.0 * np.arange(150)
    fp = np.arange(1, 19, dtype="i8")
    v = (100.0 * run_hour + fp)[:, None, None] * np.ones((1, 150, 150), "f4")
    dims = ("time", "projection_y_coordinate", "projection_x_coordinate")
    return xr.Dataset(
        {var: (dims, v.astype("f4"), {"long_name": f"surface/{var}"})},  # as the archive: no units on these
        coords={
            "projection_y_coordinate": y,
            "projection_x_coordinate": x,
            "forecast_period": ("time", fp, {"standard_name": "forecast_period", "units": "hours"}),
        },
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
def test_the_hrrr_forecast_example_names_real_options():
    from databricks.labs.gbx.sample import HrrrZarrDownloader

    assert "lead" in inspect.signature(HrrrZarrDownloader).parameters and "lead=1" in ex.HRRR_FORECAST
    params = set(inspect.signature(HrrrZarrDownloader.download).parameters)
    for opt in ("start", "end", "bbox", "name"):
        assert opt in params and f"{opt}=" in ex.HRRR_FORECAST
    compile(ex.HRRR_FORECAST, "hrrr_forecast", "exec")
    compile(ex.HRRR_FORECAST_READ, "hrrr_forecast_read", "exec")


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


def test_the_hrrr_forecast_example_runs(spark, tmp_path, monkeypatch, capsys):
    import xarray as xr

    import databricks.labs.gbx.sample as sample
    from databricks.labs.gbx.sample.hrrr_zarr import HrrrZarrDownloader

    opened = []

    def seam(path, t):
        opened.append(path)
        return _fake_run(path, t)

    class Offline(HrrrZarrDownloader):
        def __init__(self, *a, **k):
            super().__init__(*a, _open=seam, **k)

    monkeypatch.setattr(sample, "HrrrZarrDownloader", Offline)
    code = ex.HRRR_FORECAST.replace("/Volumes/main/geo/weather", str(tmp_path))
    short = code.replace("dt.datetime(2026, 1, 30, 12)", "dt.datetime(2026, 1, 31, 0)").replace(
        "dt.datetime(2026, 1, 31, 11)", "dt.datetime(2026, 1, 31, 2)"
    )
    assert short != code  # the test runs three hours, not 24
    ns: dict = {"spark": spark}
    exec(short, ns)
    assert ns["snow"] == str(tmp_path / "lake_effect_f01.zarr")
    assert opened and all("_fcst.zarr/surface/" in p for p in opened)  # never the analysis
    ds = xr.open_zarr(ns["snow"], consolidated=False)
    assert sorted(v for v in ds.data_vars if v != "spatial_ref") == ["APCP_1hr_acc_fcst", "CSNOW"]
    assert [str(t)[:13] for t in ds.time.values] == ["2026-01-31T00", "2026-01-31T01", "2026-01-31T02"]
    # each valid hour is step f01 of the run an hour before: 23Z, 00Z and 01Z
    assert ds["CSNOW"].isel(y=0, x=0).values.tolist() == [2301.0, 1.0, 101.0]
    capsys.readouterr()
    read = ex.HRRR_FORECAST_READ.replace("/Volumes/main/geo/weather", str(tmp_path))
    exec(read, {})
    printed = capsys.readouterr().out.splitlines()
    lines = ex.HRRR_FORECAST_READ.splitlines()
    shown = [b[2:] for a, b in zip(lines, lines[1:]) if a.startswith("print(") and b.startswith("# ")]
    assert printed == shown == ["2026-01-31T00 1", "('time', 'y', 'x') 1"]  # the page shows what the code prints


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
