"""`apps/strata/content/sources.yaml` (the cards of the Sources step) keeps to the sources the land task stages.

The app's panel is read from that file, so a source added to `land/sources.py` with no card, or a card whose format or CRS has drifted from the
spec, fails here and not in front of an audience.
"""

from pathlib import Path

import pytest
import yaml
from land import scale_aoi, scale_task, sources

APP = Path(__file__).resolve().parents[4] / "apps" / "strata"
CARDS = yaml.safe_load((APP / "content" / "sources.yaml").read_text())
ACTS = yaml.safe_load((APP / "content" / "acts.yaml").read_text())
STEP_IDS = {s["id"] for a in ACTS["acts"] for s in a["steps"]}

# What the scale tier stages that is not a key of SOURCES (a source of its own, not a bigger cut of one): key -> whether the tier names it.
SCALE_ONLY = {
    "overture_scale": lambda: {"building", "place", "infrastructure", "connector", "water"} <= {t for _, t in scale_task.OVERTURE_TYPES},
    "blm_leases": lambda: any(n.startswith("blm_leases") for _, specs in scale_task.ARCGIS_PARTS.items() for n, *_ in specs),
    "glo_leases": lambda: any(n == "glo_leases" for _, specs in scale_task.ARCGIS_PARTS.items() for n, *_ in specs),
    "rrc_pipelines": lambda: any(n.startswith("rrc_pipelines") for _, specs in scale_task.ARCGIS_PARTS.items() for n, *_ in specs),
    "rrc_surveys": lambda: any(n == "rrc_surveys" for _, specs in scale_task.ARCGIS_PARTS.items() for n, *_ in specs),
    "tigerweb_counties": lambda: "tigerweb.geo.census.gov" in scale_aoi.TIGERWEB,
}
FIELDS = {"name", "publisher", "via", "use", "format", "crs", "licence", "link", "group", "steps"}


def test_the_cards_are_the_staged_sources_and_nothing_else():
    assert set(CARDS["sources"]) == set(sources.SOURCES) | set(SCALE_ONLY)
    assert not set(SCALE_ONLY) & set(sources.SOURCES)  # a scale-only key is not one of SOURCES


@pytest.mark.parametrize("key", sorted(SCALE_ONLY))
def test_each_scale_only_card_is_staged_by_the_scale_tier(key):
    assert SCALE_ONLY[key](), f"{key} is not something scale_task stages. Fix: drop the card or name what stages it."


@pytest.mark.parametrize("key", sorted(sources.SOURCES))
def test_a_card_says_the_format_and_crs_its_spec_says(key):
    card, spec = CARDS["sources"][key], sources.SOURCES[key]
    assert card["format"] == spec.fmt, key
    assert card["crs"] == spec.expected_crs, key


def test_every_card_has_its_fields_and_they_are_plain_text():
    for key, card in CARDS["sources"].items():
        assert FIELDS <= set(card), (key, FIELDS - set(card))
        for f in FIELDS - {"steps"}:
            assert isinstance(card[f], str) and card[f].strip(), (key, f)
        assert card["link"].startswith("https://"), key
        assert card["group"] in {g["id"] for g in CARDS["groups"]}, key
        assert card["format"] in sources.ALLOWED_FORMATS, key


def test_every_step_a_card_names_is_a_step_of_the_script():
    for key, card in CARDS["sources"].items():
        assert card["steps"], f"{key} feeds no step"
        assert set(card["steps"]) <= STEP_IDS, (key, set(card["steps"]) - STEP_IDS)
        assert "reg-sources" not in card["steps"], key  # the step that shows the cards is not one they feed


def test_every_group_has_a_card_and_the_ids_are_unique():
    ids = [g["id"] for g in CARDS["groups"]]
    assert len(ids) == len(set(ids))
    used = {c["group"] for c in CARDS["sources"].values()}
    assert used == set(ids)


def test_a_licence_is_one_the_source_notes_state_or_says_none_is_stated():
    """Nothing is invented: a card whose publisher names no licence says so, with the attribution the notes give."""
    for key, card in CARDS["sources"].items():
        lic = card["licence"]
        assert lic.startswith(("Public domain", "No licence stated")), (key, lic)
        if lic.startswith("No licence stated"):
            assert "ttribution:" in lic, key
