"""Host-level test of the per-season score helpers in the h3-pixels-crop-yield `config_nb`, on plain rows.

NB07 scores a season again when the layer holds a (dataset, attribute, season) triple that its score table was not built
from. The table records those triples in a property; a property from before seasons was a list of (dataset, attribute) pairs, and a
table from before any property is judged by the triples its rows have. `season_status` says which seasons of the geometry
table are missing, stale or orphaned. The functions are read from the notebook's own cell, so the test follows the notebook.
A row is a dict, as a Spark Row is indexed by name.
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
    exec(cell, ns)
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
SCORED_2023 = [("stage4", "precip_mm", 2023), ("hls", "ndvi", 2023), ("grace", "gws_inst", 2023), ("gridmet_heat", "tmax_k", 2023)]
BOTH = UNIVERSE + [row("stage4", "precip_mm", year=2022, month=5), row("hls", "ndvi", year=2022)]


def test_nothing_is_missing_when_the_scores_cover_the_layer(missing_score_pairs):
    assert missing_score_pairs(UNIVERSE, [2023], SCORED_2023) == []


def test_a_dataset_the_layer_gained_is_named(missing_score_pairs):
    scored = SCORED_2023[:2]
    assert missing_score_pairs(UNIVERSE, [2023], scored) == [("grace", "gws_inst", 2023), ("gridmet_heat", "tmax_k", 2023)]


def test_a_new_attribute_of_a_scored_dataset_is_named(missing_score_pairs):
    universe = UNIVERSE + [row("grace", "sfsm_inst")]
    assert missing_score_pairs(universe, [2023], SCORED_2023) == [("grace", "sfsm_inst", 2023)]


def test_extra_scored_triples_are_not_missing(missing_score_pairs):
    assert missing_score_pairs(UNIVERSE, [2023], SCORED_2023 + [("hls", "ndvi_aug_mean", 2023)]) == []


def test_dates_outside_the_seasons_do_not_count(missing_score_pairs):
    universe = UNIVERSE + [row("hls", "fmask", year=2019)]
    assert missing_score_pairs(universe, [2023], SCORED_2023) == []
    assert missing_score_pairs(universe, [2019, 2023], SCORED_2023) == [("hls", "fmask", 2019)]


def test_a_season_the_scores_lack_is_missing_whole(missing_score_pairs, ns):
    missing = missing_score_pairs(BOTH, [2022, 2023], SCORED_2023)
    assert missing == [("hls", "ndvi", 2022), ("stage4", "precip_mm", 2022)]
    assert ns["gained_seasons"](missing) == [2022]  # only 2022 is scored; 2023 is held


def test_a_triple_the_layer_gained_in_a_held_season_names_that_season(missing_score_pairs, ns):
    scored = SCORED_2023 + [("hls", "ndvi", 2022), ("stage4", "precip_mm", 2022)]
    universe = BOTH + [row("grace", "gws_inst", year=2022)]
    missing = missing_score_pairs(universe, [2022, 2023], scored)
    assert missing == [("grace", "gws_inst", 2022)] and ns["gained_seasons"](missing) == [2022]


def test_an_empty_score_table_misses_every_triple(missing_score_pairs):
    assert len(missing_score_pairs(UNIVERSE, [2023], [])) == 4


def test_a_recorded_property_decides_not_the_rows(missing_score_pairs, ns):
    recorded = ns["parse_score_pairs"](ns["score_pairs_property"](ns["layer_score_pairs"](UNIVERSE, [2023])))
    # The rows lack two triples, but the build covered them: nothing to score again.
    assert missing_score_pairs(UNIVERSE, [2023], [("stage4", "precip_mm", 2023)], recorded) == []


def test_a_triple_with_no_rows_does_not_trigger_a_new_scoring(missing_score_pairs, ns):
    recorded = ns["parse_score_pairs"](ns["score_pairs_property"](ns["layer_score_pairs"](UNIVERSE, [2023])))
    rows = [p for p in ns["layer_score_pairs"](UNIVERSE, [2023]) if p != ("grace", "gws_inst", 2023)]  # grace never yields a row
    assert missing_score_pairs(UNIVERSE, [2023], rows, recorded) == []
    # Without the property the same table looks stale, which is the fallback for tables from before it.
    assert missing_score_pairs(UNIVERSE, [2023], rows, None) == [("grace", "gws_inst", 2023)]


def test_a_recorded_property_still_names_a_gained_triple(missing_score_pairs, ns):
    recorded = ns["parse_score_pairs"](ns["score_pairs_property"]([("stage4", "precip_mm", 2023), ("hls", "ndvi", 2023)]))
    assert missing_score_pairs(UNIVERSE, [2023], [], recorded) == [("grace", "gws_inst", 2023), ("gridmet_heat", "tmax_k", 2023)]


def test_no_property_falls_back_to_the_rows(missing_score_pairs, ns):
    assert ns["parse_score_pairs"](None) is None and ns["parse_score_pairs"]("") is None
    assert missing_score_pairs(UNIVERSE, [2023], SCORED_2023, None) == []  # nothing missing: NB07 records the property, no scoring


def test_an_old_property_of_pairs_covers_every_season_the_table_holds(missing_score_pairs, ns):
    old = json.dumps([["grace", "gws_inst"], ["gridmet_heat", "tmax_k"], ["hls", "ndvi"], ["stage4", "precip_mm"]])
    recorded = ns["parse_score_pairs"](old, seasons=[2023])
    assert recorded == set(SCORED_2023) | {("stage4", "precip_mm", 2023)} and len(recorded) == 4
    assert missing_score_pairs(UNIVERSE, [2023], [], recorded) == []  # the migrated table is held: no scoring
    # A season the table does not hold is not covered by the old pairs, so it is scored.
    assert ns["gained_seasons"](missing_score_pairs(BOTH, [2022, 2023], [], recorded)) == [2022]


def test_the_property_text_is_stable_and_round_trips(ns):
    a = ns["score_pairs_property"]([("hls", "ndvi", 2023), ("grace", "gws_inst", 2022)])
    b = ns["score_pairs_property"]([("grace", "gws_inst", 2022), ("hls", "ndvi", 2023)])
    assert a == b == '[["grace", "gws_inst", 2022], ["hls", "ndvi", 2023]]'
    assert ns["parse_score_pairs"](a) == {("grace", "gws_inst", 2022), ("hls", "ndvi", 2023)}


def test_building_a_season_again_forgets_only_its_triples(ns):
    recorded = {("hls", "ndvi", 2022), ("hls", "ndvi", 2023), ("stage4", "precip_mm", 2023)}
    assert ns["kept_score_pairs"](recorded, [2022]) == {("hls", "ndvi", 2023), ("stage4", "precip_mm", 2023)}
    assert ns["kept_score_pairs"](None, [2022]) == set()


def test_with_no_record_the_held_seasons_keep_the_triples_their_rows_and_the_layer_have(ns):
    scored = [("hls", "ndvi", 2022), ("hls", "ndvi", 2023)]
    layer = [("hls", "ndvi", 2022), ("hls", "ndvi", 2023), ("grace", "gws_inst", 2023)]  # grace yields no rows
    kept = ns["kept_score_pairs"](None, [2022], scored, layer)
    assert kept == {("hls", "ndvi", 2023), ("grace", "gws_inst", 2023)}  # 2023 stays covered, so it is not scored again
    assert ns["kept_score_pairs"](set(), [2022], scored, layer) == set()  # a record, even an empty one, wins


def test_a_leftover_stage_is_reused_only_for_the_same_seasons_and_layer(ns):
    layer = [("hls", "ndvi", 2022), ("stage4", "precip_mm", 2022), ("hls", "ndvi", 2023)]
    sig = ns["stage_signature"](layer, [2022])
    assert sig == ns["stage_signature"](list(reversed(layer)), [2022])
    assert sig != ns["stage_signature"](layer, [2022, 2023])
    assert sig != ns["stage_signature"](layer + [("grace", "gws_inst", 2022)], [2022])  # the layer gained a dataset
    assert sig == ns["stage_signature"](layer + [("grace", "gws_inst", 2024)], [2022])  # another season's change does not matter


# ---- the seasons properties and the status of a season -------------------------------------------------------------------


def test_a_seasons_property_round_trips(ns):
    assert ns["seasons_property"]([2023, 2022, 2023]) == "2022,2023"
    assert ns["parse_seasons_property"]("2022,2023") == {2022, 2023}
    assert ns["seasons_property"]([]) == "-" and ns["parse_seasons_property"]("-") == set()
    assert ns["parse_seasons_property"](None) is None and ns["parse_seasons_property"]("") is None


def d(season, have, want, diff):
    return {"season": season, "n_have": have, "n_want": want, "n_diff": diff}


def test_a_season_is_held_when_its_field_sets_agree(ns):
    assert ns["season_status"]([d(2023, 5250, 5250, 0)]) == {2023: "held"}


def test_a_season_the_geometry_lacks_is_missing(ns):
    assert ns["season_status"]([d(2023, 5250, 5250, 0), d(2022, 0, 5000, 5000)]) == {2023: "held", 2022: "missing"}


def test_a_season_whose_fields_changed_is_stale_and_only_that_one(ns):
    rows = [d(2023, 5250, 5250, 0), d(2022, 5000, 5001, 3)]
    assert ns["season_status"](rows) == {2023: "held", 2022: "stale"}


def test_a_season_the_fields_table_dropped_is_an_orphan(ns):
    assert ns["season_status"]([d(2023, 5250, 5250, 0), d(2021, 4000, 0, 4000)]) == {2023: "held", 2021: "orphan"}
