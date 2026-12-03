"""Host-level test of `missing_score_pairs` in the h3-pixels-crop-yield `config_nb`, on plain rows.

NB07 scores again when the layer holds a (dataset, attribute) pair that its score table was not built from. The table
records those pairs in a property; a table from before the property is judged by the pairs its rows have. The function is read from
the notebook's own cell, so the test follows the notebook. A row is a dict, as a Spark Row is indexed by name.
"""

import datetime as dt
import json
from pathlib import Path

import pytest

CONFIG_NB = Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield" / "config_nb.ipynb"


def _namespace():
    nb = json.loads(CONFIG_NB.read_text())
    cell = next("".join(c["source"]) for c in nb["cells"] if "def missing_score_pairs" in "".join(c["source"]))
    ns = {}
    exec(cell[cell.index("SCORED_PAIRS_KEY") :], ns)
    return ns


@pytest.fixture(scope="module")
def missing_score_pairs():
    return _namespace()["missing_score_pairs"]


@pytest.fixture(scope="module")
def ns():
    return _namespace()


def row(dataset, attr, year=2023, month=7):
    return {"dataset": dataset, "attr_name": attr, "collect_date": dt.date(year, month, 1)}


UNIVERSE = [row("stage4", "precip_mm", month=5), row("stage4", "precip_mm", month=6), row("hls", "ndvi"),
            row("grace", "gws_inst"), row("gridmet_heat", "tmax_k")]


def test_nothing_is_missing_when_the_scores_cover_the_layer(missing_score_pairs):
    scored = [("stage4", "precip_mm"), ("hls", "ndvi"), ("grace", "gws_inst"), ("gridmet_heat", "tmax_k")]
    assert missing_score_pairs(UNIVERSE, [2023], scored) == []


def test_a_dataset_the_layer_gained_is_named(missing_score_pairs):
    scored = [("stage4", "precip_mm"), ("hls", "ndvi")]
    assert missing_score_pairs(UNIVERSE, [2023], scored) == [("grace", "gws_inst"), ("gridmet_heat", "tmax_k")]


def test_a_new_attribute_of_a_scored_dataset_is_named(missing_score_pairs):
    scored = [("stage4", "precip_mm"), ("hls", "ndvi"), ("grace", "gws_inst")]
    universe = UNIVERSE + [row("grace", "sfsm_inst")]
    assert missing_score_pairs(universe, [2023], scored) == [("grace", "sfsm_inst"), ("gridmet_heat", "tmax_k")]


def test_extra_scored_pairs_are_not_missing(missing_score_pairs):
    scored = [("stage4", "precip_mm"), ("hls", "ndvi"), ("hls", "ndvi_aug_mean"), ("grace", "gws_inst"), ("gridmet_heat", "tmax_k")]
    assert missing_score_pairs(UNIVERSE, [2023], scored) == []


def test_dates_outside_the_seasons_do_not_count(missing_score_pairs):
    universe = UNIVERSE + [row("hls", "fmask", year=2019)]
    scored = [("stage4", "precip_mm"), ("hls", "ndvi"), ("grace", "gws_inst"), ("gridmet_heat", "tmax_k")]
    assert missing_score_pairs(universe, [2023], scored) == []
    assert missing_score_pairs(universe, [2019, 2023], scored) == [("hls", "fmask")]


def test_an_empty_score_table_misses_every_pair(missing_score_pairs):
    assert len(missing_score_pairs(UNIVERSE, [2023], [])) == 4


def test_a_recorded_property_decides_not_the_rows(missing_score_pairs, ns):
    recorded = ns["parse_score_pairs"](ns["score_pairs_property"](ns["layer_score_pairs"](UNIVERSE, [2023])))
    # The rows lack two pairs, but the build covered them: nothing to score again.
    assert missing_score_pairs(UNIVERSE, [2023], [("stage4", "precip_mm")], recorded) == []


def test_a_pair_with_no_rows_does_not_trigger_a_new_scoring(missing_score_pairs, ns):
    recorded = ns["parse_score_pairs"](ns["score_pairs_property"](ns["layer_score_pairs"](UNIVERSE, [2023])))
    rows = [p for p in ns["layer_score_pairs"](UNIVERSE, [2023]) if p != ("grace", "gws_inst")]  # grace never yields a row
    assert missing_score_pairs(UNIVERSE, [2023], rows, recorded) == []
    # Without the property the same table looks stale, which is the fallback for tables from before it.
    assert missing_score_pairs(UNIVERSE, [2023], rows, None) == [("grace", "gws_inst")]


def test_a_recorded_property_still_names_a_gained_pair(missing_score_pairs, ns):
    recorded = ns["parse_score_pairs"](ns["score_pairs_property"]([("stage4", "precip_mm"), ("hls", "ndvi")]))
    assert missing_score_pairs(UNIVERSE, [2023], [], recorded) == [("grace", "gws_inst"), ("gridmet_heat", "tmax_k")]


def test_no_property_falls_back_to_the_rows(missing_score_pairs, ns):
    assert ns["parse_score_pairs"](None) is None and ns["parse_score_pairs"]("") is None
    scored = [("stage4", "precip_mm"), ("hls", "ndvi"), ("grace", "gws_inst"), ("gridmet_heat", "tmax_k")]
    assert missing_score_pairs(UNIVERSE, [2023], scored, None) == []  # nothing missing: NB07 records the property, no scoring


def test_the_property_text_is_stable_and_round_trips(ns):
    a = ns["score_pairs_property"]([("hls", "ndvi"), ("grace", "gws_inst")])
    b = ns["score_pairs_property"]([("grace", "gws_inst"), ("hls", "ndvi")])
    assert a == b == '[["grace", "gws_inst"], ["hls", "ndvi"]]'
    assert ns["parse_score_pairs"](a) == {("grace", "gws_inst"), ("hls", "ndvi")}
