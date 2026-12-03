"""Host-level test of `missing_score_pairs` in the h3-pixels-crop-yield `config_nb`, on plain rows.

NB07 scores again when the layer holds a (dataset, attribute) pair that its score table lacks. The function is read from
the notebook's own cell, so the test follows the notebook. A row is a dict, as a Spark Row is indexed by name.
"""

import datetime as dt
import json
from pathlib import Path

import pytest

CONFIG_NB = Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield" / "config_nb.ipynb"


@pytest.fixture(scope="module")
def missing_score_pairs():
    nb = json.loads(CONFIG_NB.read_text())
    cell = next("".join(c["source"]) for c in nb["cells"] if "def missing_score_pairs" in "".join(c["source"]))
    ns = {}
    exec(cell[cell.index("def missing_score_pairs") :], ns)
    return ns["missing_score_pairs"]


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
