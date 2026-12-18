"""Host-level tests of how the h3-pixels-crop-yield notebooks treat a season that CSB or FTW does not cover.

Each test runs the notebook's own cell on stubs (no Spark, no network):
- NB01's FTW and Sentinel-2 cells stage only the seasons FTW's second edition covers, and say so for the others.
- NB09's labels cell says when a training season's fields come from the rotation proxy.
- NB10's forecast chart draws without a matplotlib warning and gives each map its own readable title.
"""

import datetime as dt
import functools
import json
import os
import sys
import types
import warnings
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

NOTEBOOKS = Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield"
CONFIG_NB = NOTEBOOKS / "config_nb.ipynb"


def cell(name, marker):
    nb = json.loads((NOTEBOOKS / name).read_text())
    return next("".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code" and marker in "".join(c["source"]))


def config_helpers():
    """`FTW_SEASONS`, `ftw_seasons` and `detect_season` from config_nb's own cell, and the proxy helper from its last cell."""
    import ast

    tree = ast.parse(cell("config_nb.ipynb", "def ftw_seasons"))
    keep = [n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name in ("ftw_seasons", "detect_season"))
            or (isinstance(n, ast.Assign) and any(getattr(t, "id", "") == "FTW_SEASONS" for t in n.targets))]
    ns = {}
    exec(compile(ast.Module(keep, []), "config_nb", "exec"), ns)  # noqa: S102 - the notebook's own definitions
    exec(cell("config_nb.ipynb", "def proxy_season"), ns)  # noqa: S102
    return ns


# ---- config helpers -----------------------------------------------------------------------------------------------

def test_ftw_covers_2017_to_2025_and_notebook_08_takes_the_latest_covered_season():
    ns = config_helpers()
    assert ns["ftw_seasons"]([2022, 2023, 2024, 2025, 2026]) == [2022, 2023, 2024, 2025]
    assert ns["detect_season"]([2022, 2023, 2024, 2025, 2026]) == 2025
    assert ns["detect_season"]([2023]) == 2023
    assert ns["detect_season"]([2026, 2024]) == 2024


def test_no_covered_season_is_an_error_that_names_the_fix():
    with pytest.raises(ValueError, match="STAGE_FIELD_DETECTION = False"):
        config_helpers()["detect_season"]([2026])


# ---- NB01 cells ----------------------------------------------------------------------------------------------------

def nb01_namespace(seasons, calls):
    ns = config_helpers()
    frame = MagicMock(name="frame")
    frame.withColumn.return_value = frame
    frame.collect.return_value = []
    recorded = MagicMock(name="recorded")
    recorded.where.return_value.count.return_value = 0
    fields = MagicMock(name="fields")
    fields.count.return_value = 7
    fields.agg.return_value.first.return_value = {"median_m2": 5e4}

    def ftw_published_assets(bbox, season):
        calls["assets"].append(season)
        return []

    def read_ftw_published(season, bbox=None):
        calls["read"].append(season)
        return fields

    def stage_s2_season(client, season, bbox, out_dir, sos, eos):
        calls["s2"].append(season)
        scene = {"season": season, "window": "planting", "mgrs_tile": "T15TVG", "item_id": "S2A_x", "scene_date": f"{season}-03-20",
                 "cloud_cover": 1.0, "nodata_pct": 0.0, "processing_baseline": "05.09", "dn_offset": 1000, "rank_used": 1,
                 "sos_day": 88, "eos_day": 316, "window_start": f"{season}-03-15", "window_end": f"{season}-04-12",
                 "paths": {a: "/p" for a in ("B02", "B03", "B04", "B08", "SCL")}}
        return [scene], [], []

    stac = types.ModuleType("databricks.labs.gbx.stac")
    stac.StacClient = MagicMock()
    ns.update({
        "STAGE_FIELD_DETECTION": True, "SEASONS": seasons, "FORCE_REBUILD": False, "FULL_AOI": False, "spark": MagicMock(), "F": MagicMock(),
        "get_aoi_bbox": lambda: (-94.2, 41.8, -93.1, 42.3), "utm_zones": lambda bbox: [15], "fetch_files": lambda *a, **k: frame,
        "ftw_published_assets": ftw_published_assets, "ftw_parquet_valid": MagicMock(), "FTW_DIR": "/v/ftw", "S2_DIR": "/v/s2",
        "FTW_CALENDAR_FILES": {"sos": "a.tiff", "eos": "b.tiff"}, "FTW_CALENDAR_URL": "u/", "raster_valid": MagicMock(),
        "season_days": lambda *a: (88, 316), "S2_STAC_URL": "u", "S2_COLLECTION": "c", "S2_ASSETS": ("B02", "B03", "B04", "B08", "SCL"),
        "dbutils": MagicMock(), "stage_s2_season": stage_s2_season, "read_ftw_published": read_ftw_published,
        "record_downloads": lambda df, dataset: recorded, "_persist": lambda df, name, **k: MagicMock(), "display": lambda *a: None,
        "DOWNLOAD_COLS": ["dataset"], "DOWNLOAD_SEASON_DDL": "x", "DataFrame": MagicMock(), "functools": functools, "dt": dt,
    })
    return ns, stac


@pytest.fixture
def calls():
    return {"assets": [], "read": [], "s2": []}


def run_cell(marker, seasons, calls, capsys):
    ns, stac = nb01_namespace(seasons, calls)
    saved = sys.modules.get("databricks.labs.gbx.stac")
    sys.modules["databricks.labs.gbx.stac"] = stac
    try:
        exec(cell("01_download.ipynb", marker), ns)  # noqa: S102 - the notebook's own cell
    finally:
        if saved is None:
            sys.modules.pop("databricks.labs.gbx.stac", None)
        else:
            sys.modules["databricks.labs.gbx.stac"] = saved
    return capsys.readouterr().out


def test_the_ftw_cell_loops_over_the_covered_seasons_only_and_skips_2026_with_a_line(calls, capsys):
    out = run_cell("ftw_published_assets(bbox, season)", [2022, 2023, 2024, 2025, 2026], calls, capsys)
    assert calls["assets"] == [2022, 2023, 2024, 2025] and calls["read"] == [2022, 2023, 2024, 2025, 2022]  # the last read is the preview
    assert out.count("has no predictions for it") == 1 and "... 2026: FTW's second edition has no predictions" in out


def test_the_ftw_cell_with_every_season_covered_prints_no_skip_line(calls, capsys):
    out = run_cell("ftw_published_assets(bbox, season)", [2023], calls, capsys)
    assert calls["assets"] == [2023] and "no predictions" not in out


def test_the_sentinel2_cell_stages_the_season_notebook_08_uses_and_says_so(calls, capsys):
    out = run_cell("StacClient(catalog=S2_STAC_URL", [2022, 2023, 2024, 2025, 2026], calls, capsys)
    assert calls["s2"] == [2025]
    assert "Sentinel-2 for season 2025 only" in out and "[2022, 2023, 2024, 2026]" in out


def test_the_sentinel2_cell_with_one_season_stages_it_and_prints_no_extra_line(calls, capsys):
    out = run_cell("StacClient(catalog=S2_STAC_URL", [2023], calls, capsys)
    assert calls["s2"] == [2023] and "only" not in out


def test_both_cells_refuse_a_run_with_no_covered_season(calls, capsys):
    for marker in ("StacClient(catalog=S2_STAC_URL", "ftw_published_assets(bbox, season)"):
        with pytest.raises(ValueError, match="STAGE_FIELD_DETECTION = False"):
            run_cell(marker, [2026], calls, capsys)
    assert calls == {"assets": [], "read": [], "s2": []}


def test_notebook_08_detects_the_latest_covered_season():
    assert "DETECT_SEASON = detect_season(SEASONS)" in cell("08_detect_fields.ipynb", "DETECT_SEASON =")


# ---- NB09 labels cell: the rotation proxy ----------------------------------------------------------------------------

def run_labels(labelled_seasons, capsys, all_seasons=None):
    ns = config_helpers()
    seasons = all_seasons or labelled_seasons
    counties = [f"19{i:03d}" for i in range(60)]
    cf = pd.DataFrame([(c, s) for s in seasons for c in counties], columns=["county_fips", "season"])
    labels = pd.DataFrame([(c, s, 200.0, 10, "North") for s in labelled_seasons for c in counties],
                          columns=["county_fips", "season", "yield_bu_ac", "ag_district", "ag_district_name"])
    spark = MagicMock()
    spark.table.return_value.where.return_value.select.return_value.toPandas.return_value = labels
    ns.update({"spark": spark, "F": MagicMock(), "LABEL_TABLE": "nass_county_yield", "SEASONS": seasons, "cf": cf,
               "MIN_LABELLED": 50, "EXPECTED_LABELLED": {}, "pd": pd})
    exec(cell("09_train_yield_model.ipynb", "LABELLED = sorted"), ns)  # noqa: S102 - the notebook's own cell
    return ns, capsys.readouterr().out


def test_a_training_season_after_csb_says_its_fields_are_the_rotation_proxy(capsys):
    ns, out = run_labels([2024, 2025, 2026], capsys)
    assert ns["LABELLED"] == [2024, 2025, 2026]
    assert "... 2026: trained on, but its fields are the CSB polys of 2024 (the rotation proxy)" in out
    assert out.count("rotation proxy") == 1


def test_a_season_csb_holds_or_a_season_with_no_yield_prints_no_proxy_line(capsys):
    _, out = run_labels([2024, 2025], capsys, all_seasons=[2024, 2025, 2026])
    assert "rotation proxy" not in out and "2026: no NASS yield yet" in out


# ---- NB10 forecast chart -------------------------------------------------------------------------------------------

def chart_namespace():
    import geopandas as gpd
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np
    import shapely

    rng = np.random.default_rng(1)
    fips = [f"19{2 * i + 1:03d}" for i in range(99)]
    polys = [shapely.box((i % 10) * 0.5 - 96, (i // 10) * 0.4 + 40.5, (i % 10) * 0.5 - 95.5, (i // 10) * 0.4 + 40.9) for i in range(99)]
    counties = gpd.GeoDataFrame({"county_fips": fips}, geometry=polys, crs=4326)
    rows, state = [], []
    for h in (1, 2, 3, 4):
        p50 = 200 + 3 * h + rng.normal(0, 4, 99)
        rows.append(pd.DataFrame({"county_fips": fips, "season": 2026, "h": h, "p50": p50}))
        state.append({"season": 2026, "h": h, "p10": p50.mean() - 8, "p50": p50.mean(), "p90": p50.mean() + 9})
    return plt, {"FORECAST_SEASONS": [2026], "state": pd.DataFrame(state), "H": 2, "LAST": 2025, "HISTORIES": [1, 2, 3, 4],
                 "NASS_FILE": "/nonexistent", "os": os, "plt": plt, "counties": counties, "fc": pd.concat(rows, ignore_index=True), "STATE": "IA"}


def test_the_forecast_chart_draws_without_a_warning_and_each_map_has_its_own_title(monkeypatch):
    pytest.importorskip("geopandas")
    plt, ns = chart_namespace()
    figs = []
    monkeypatch.setattr(plt, "show", lambda: figs.append(plt.gcf()))
    with warnings.catch_warnings():
        warnings.simplefilter("error")  # the one-row Series made matplotlib raise a FutureWarning
        exec(cell("10_score_fields.ipynb", "if FORECAST_SEASONS:"), ns)  # noqa: S102 - the notebook's own cell
    fig = figs[0]
    assert fig.get_layout_engine() is not None  # constrained: the titles cannot run into each other
    titles = [a.get_title() for a in fig.axes if a.get_title().startswith("h = ")]
    assert titles == ["h = 1\n2025", "h = 2\n2024 to 2025\n(NB09's choice)", "h = 3\n2023 to 2025", "h = 4\n2022 to 2025"]
    plt.close(fig)
