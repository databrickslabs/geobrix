"""least_cloud_per_tile and quarter_periods: pure, no Spark."""

from land import scenes


def item(tile, cc, nod, dt):
    return {
        "id": f"{tile}-{dt}",
        "properties": {
            "s2:mgrs_tile": tile,
            "eo:cloud_cover": str(cc),
            "s2:nodata_pixel_percentage": nod,
            "datetime": f"{dt}T17:00:00Z",
        },
    }


def test_least_cloud_then_least_nodata_then_earliest_per_tile_and_quarter():
    q = scenes.quarter_periods(2024)
    items = [
        item("14SKA", 5, 10, "2024-01-10"),
        item("14SKA", "2.5", 40, "2024-02-01"),
        item("14SKA", 2.5, 1, "2024-03-01"),
        item("14SKA", 2.5, 1, "2024-02-20"),
        item("14SKA", 0, 0, "2024-04-02"),
        item("13SGR", 9, 0, "2024-01-05"),
    ]
    got = scenes.least_cloud_per_tile(items, q)
    assert got[("14SKA", "Q1")]["id"] == "14SKA-2024-02-20"
    assert got[("14SKA", "Q2")]["id"] == "14SKA-2024-04-02"
    assert got[("13SGR", "Q1")]["id"] == "13SGR-2024-01-05"
    assert ("13SGR", "Q2") not in got


def test_quarters_cover_the_year():
    q = scenes.quarter_periods(2024)
    assert q["Q1"] == ("2024-01-01", "2024-03-31")
    assert q["Q4"] == ("2024-10-01", "2024-12-31")


def test_an_item_outside_every_period_is_left_out():
    q = {"Q1": ("2024-01-01", "2024-03-31")}
    assert scenes.least_cloud_per_tile([item("14SKA", 1, 0, "2023-12-31")], q) == {}


def test_config_knobs_are_plain_settings():
    import json
    from pathlib import Path

    nb = json.loads(
        (Path(__file__).resolve().parents[2] / "config_nb.ipynb").read_text()
    )
    cell = next(
        "".join(c["source"])
        for c in nb["cells"]
        if c["cell_type"] == "code" and "USER SETTINGS" in "".join(c["source"])
    )
    ns: dict = {}
    exec(cell, ns)
    assert ns["AOI"] == "texas" and ns["STANDARD_YEAR"] == 2024
    assert ns["QUARTERS"] == ("Q1", "Q2", "Q3", "Q4")
    assert ns["ENHANCED_YEARS"] == (2023, 2024) and ns["STANDARD_MAX_CLOUD"] == 30
    assert set(ns["FOCUS_AREAS"]) == {"permian", "high_plains", "hill_country"}
    for a in ns["FOCUS_AREAS"].values():
        w, s, e, n = a["bbox"]
        assert set(a) == {"name", "bbox", "description"} and w < e and s < n


def test_each_focus_area_holds_its_anchor_city():
    import json
    from pathlib import Path

    nb = json.loads(
        (Path(__file__).resolve().parents[2] / "config_nb.ipynb").read_text()
    )
    cell = next(
        "".join(c["source"])
        for c in nb["cells"]
        if c["cell_type"] == "code" and "USER SETTINGS" in "".join(c["source"])
    )
    ns: dict = {}
    exec(cell, ns)
    anchors = {  # (lat, lon)
        "permian": [("Midland", 31.997, -102.078)],
        "high_plains": [("Lubbock", 33.577, -101.855)],
        "hill_country": [("Austin", 30.267, -97.743), ("Kerrville", 30.047, -99.140)],
    }
    for key, cities in anchors.items():
        w, s, e, n = ns["FOCUS_AREAS"][key]["bbox"]
        for name, lat, lon in cities:
            assert w <= lon <= e and s <= lat <= n, f"{name} is outside {key}"
