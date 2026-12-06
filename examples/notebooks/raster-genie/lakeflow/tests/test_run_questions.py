"""run_questions: the gates judge each number from its own label or row, and the live chain as real calls."""

import json
import re
import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve()
sys.path.insert(0, str(_HERE.parents[2] / "genie"))
import agent_spec as spec  # noqa: E402
import run_questions as rq  # noqa: E402

#: A SYNTHETIC truths file for the gate tests: round numbers, not a measurement. The real one is written by
#: genie/truths.py from a run on the workspace data.
FIXTURE_TRUTHS = {
    "gate_version": 3,
    "generated": "2000-01-01",
    "q3": {
        "acres": {
            "Unburned": 421906,
            "Low": 582790,
            "Moderate-low": 46779,
            "Moderate-high": 2377,
            "High": 48,
        },
        "low_or_worse": 631994,
        "perimeter": 1054160,
        "people": 3849,
    },
    "q1": {
        "rows": [
            {
                "product": "s2_l2a",
                "tier": "enhanced",
                "best_resolution_m": 10.0,
                "first_date": "2024-01-27",
                "last_date": "2024-03-12",
                "assets": 6,
            },
            {
                "product": "population",
                "tier": "enhanced",
                "best_resolution_m": 92.77,
                "first_date": "2020-01-01",
                "last_date": "2020-01-01",
                "assets": 1,
            },
        ]
    },
    "q5n": {
        "mean_dnbr": 0.0287,
        "acres_moderate_low_or_worse": 3854,
        "acres_low_or_worse": 94923,
        "county_acres": 572926,
    },
    "q2": {
        "ndvi_2023": 0.31,
        "ndvi_2024": 0.36,
        "change": 0.05,
        "scenes_2023": 8,
        "scenes_2024": 9,
    },
    "q4": {
        "candidates": [f"42-000-{n:05d}" for n in range(1, 201)],
        # 60 flagged wells: 1..60 with a falling bare-ground share; wells 1..20 steep
        "wells": [
            {
                "api": f"42-000-{n:05d}",
                "new_bare_pct": round(100 - n, 1),
                "mean_slope_deg": 12.0 if n <= 20 else 4.0,
                "steep": n <= 20,
            }
            for n in range(1, 61)
        ],
        "dropped_wells": 17,
        "evaluated_wells": 183,
        "flag_rate": 0.33,
    },
}


@pytest.fixture(autouse=True)
def truths(tmp_path, monkeypatch):
    """Load the synthetic truths for each test and forget them after. The default truths path points at a file that
    does not exist, so no test depends on whether the committed genie/truths.json is there.
    """
    monkeypatch.setattr(rq, "TRUTHS_PATH", tmp_path / "no-such-truths.json")
    f = tmp_path / "truths.json"
    f.write_text(json.dumps(FIXTURE_TRUTHS))
    rq.load_truths(f)
    yield f
    rq.clear_truths()


G = "geospatial_catalog.geobrix_uc."
T = "geospatial_catalog.raster_genie."
LIVE_SQL = [
    f"SELECT {G}gbx_rst_nbr({G}gbx_rst_fromfile(r.file, 'GTiff', a.geom, 'EPSG:4326', 80.0), 4, 6) "
    f"FROM {T}rasters r JOIN {T}aois a ON st_intersects(r.footprint, a.geom)"
]

TABLE = """| class_id | severity | pixels | km2 | acres | pct |
| --- | --- | --- | --- | --- | --- |
| 1 | Unburned | 265407 | 1707.4 | 421906.0 | 40.0 |
| 2 | Low | 366614 | 2358.5 | 582790.0 | 55.3 |
| 3 | Moderate-low | 29427 | 189.3 | 46779.0 | 4.4 |
| 4 | Moderate-high | 1495 | 9.6 | 2377.0 | 0.2 |
| 5 | High | 30 | 0.2 | 48.0 | 0.0 |
"""
HEAD = "About 632,000 acres burned at low severity or worse. About 3,850 people live inside the fire perimeter.\n"


def test_the_correct_answer_passes_from_text_and_from_rows():
    ok, why = rq.check_q3(HEAD + TABLE, [], LIVE_SQL)
    assert ok, why
    rows = [
        {"severity": n, "acres": a, "low_or_worse_acres": 631994}
        for n, a in rq.GROUND_TRUTH["acres"].items()
    ] + [{"people": 3849}]
    assert rq.check_q3("done", rows, LIVE_SQL)[0]


def test_swapped_labels_fail():
    swapped = TABLE.replace(
        "| Unburned | 265407 | 1707.4 | 421906.0",
        "| Unburned | 265407 | 1707.4 | 582790.0",
    ).replace(
        "| Low | 366614 | 2358.5 | 582790.0", "| Low | 366614 | 2358.5 | 421906.0"
    )
    ok, why = rq.check_q3(HEAD + swapped, [], LIVE_SQL)
    assert not ok and "classes=MISS" in why


def test_a_small_class_six_times_too_big_with_no_burned_total_fails():
    bad = TABLE.replace("46779.0", "280674.0")
    answer = "Roughly 3,850 people live inside the perimeter.\n" + bad
    ok, why = rq.check_q3(answer, [], LIVE_SQL)
    assert not ok and "Moderate-low" in why and "burned=MISS" in why


def test_a_year_or_a_people_count_cannot_fill_a_class():
    answer = (
        "About 632,000 acres burned; 3,849 people live inside. Sentinel-2 scenes of 2024, "
        "2,377 people were counted elsewhere, 48 scenes."
    )
    ok, why = rq.check_q3(answer, [], LIVE_SQL)
    assert not ok and "classes=MISS" in why  # no class has its own label and number


def test_every_class_is_needed():
    no_high = "\n".join(line for line in TABLE.splitlines() if "| High |" not in line)
    assert not rq.check_q3(HEAD + no_high, [], LIVE_SQL)[0]


def test_people_must_be_near_the_word_people():
    answer = TABLE + "About 632,000 acres burned. The scene id 3849 was used."
    assert not rq.check_q3(answer, [], LIVE_SQL)[0]


def test_every_class_is_judged_against_its_own_acres():
    # High is 48 acres: a few pixels off passes, 90 or 10,000 does not (it was lost inside 1% of the perimeter)
    assert rq.check_q3(HEAD + TABLE.replace("48.0", "52.0"), [], LIVE_SQL)[0]
    for far in ("90.0", "10000.0", "0.0"):
        ok, why = rq.check_q3(HEAD + TABLE.replace("48.0", far), [], LIVE_SQL)
        assert not ok and "classes=MISS High" in why, far
    # Moderate-high is 2,377: 4% off passes, 20% off does not
    assert rq.check_q3(HEAD + TABLE.replace("2377.0", "2470.0"), [], LIVE_SQL)[0]
    assert not rq.check_q3(HEAD + TABLE.replace("2377.0", "2850.0"), [], LIVE_SQL)[0]


def test_a_table_lookup_fails_the_live_gate_and_passes_the_numbers_only_gate():
    lookup = [
        f"SELECT * FROM {T}burn_severity_summary",
        f"SELECT {G}gbx_rst_fromfile(f) FROM {T}rasters",
    ]
    assert not rq.check_q3(HEAD + TABLE, [], lookup)[0]
    assert not rq.check_q3(HEAD + TABLE, [], [])[0]
    assert rq.check_q3(HEAD + TABLE, [], lookup, chain_required=False)[0]


def test_the_chain_gate_ignores_comments_and_string_literals():
    loophole = [
        f"-- gbx_rst_nbr gbx_rst_fromfile\nSELECT 'gbx_rst_nbr(' AS x, {G}gbx_rst_fromfile(f) FROM {T}rasters",
        f"/* {G}gbx_rst_nbr(x) */ SELECT {G}gbx_rst_fromfile(f) FROM {T}rasters",
    ]
    assert not rq.chain_ok(loophole)[0]
    assert not rq.check_q3(HEAD + TABLE, [], loophole)[0]
    assert rq.chain_ok(LIVE_SQL)[0]


def test_the_two_calls_must_be_in_one_statement():
    split = [
        f"SELECT {G}gbx_rst_fromfile(f) FROM {T}rasters",
        f"SELECT {G}gbx_rst_nbr(t, 4, 6) FROM {T}rasters",
    ]
    assert not rq.chain_ok(split)[0]


def test_a_table_outside_the_live_tables_fails_the_chain():
    foreign = [LIVE_SQL[0] + f" JOIN {T}burn_severity_summary b ON 1 = 1"]
    ok, why = rq.chain_ok(foreign)
    assert not ok and "burn_severity_summary" in why
    other = [LIVE_SQL[0].replace(f"{T}aois", "system.information_schema.tables")]
    assert not rq.chain_ok(other)[0]


def test_ctes_functions_and_extract_are_not_foreign_tables():
    sql = (
        f"WITH a AS (SELECT geom FROM {T}aois), b AS (SELECT * FROM a) "
        f"SELECT extract(YEAR FROM acquired_date), {G}gbx_rst_nbr({G}gbx_rst_fromfile(r.file), 4, 6) "
        f"FROM b, {T}rasters r LATERAL VIEW posexplode(x) h AS p, n"
    )
    assert rq.tables_read(sql) == {f"{T}aois".lower(), f"{T}rasters".lower(), "a"} - {
        "a"
    }
    assert "acquired_date" not in rq.tables_read(sql)
    assert rq.chain_ok([sql])[0]


COV_ROWS = [
    {
        "product": "population",
        "tier": "enhanced",
        "best_resolution_m": "92.7666662956",
        "first_date": "2020-01-01",
        "last_date": "2020-01-01",
    },
    {
        "product": "s2_l2a",
        "tier": "enhanced",
        "best_resolution_m": "10.0",
        "first_date": "2024-01-27",
        "last_date": "2024-03-12",
    },
]
Q1_SQL = [
    f"SELECT * FROM {T}coverage",
    f"SELECT {G}gbx_rst_fromfile(f, 'GTiff') FROM {T}rasters",
]
Q1_TEXT = "Sentinel-2 L2A imagery, enhanced tier, 10 m, from 27 Jan to 12 Mar 2024. We hold no elevation data."


def test_q1_matches_the_coverage_rows():
    assert rq.check_q1(Q1_TEXT, COV_ROWS, Q1_SQL)[0]
    wrong = [dict(COV_ROWS[0]), {**COV_ROWS[1], "best_resolution_m": "20.0"}]
    assert not rq.check_q1(Q1_TEXT, wrong, Q1_SQL)[0]
    late = [dict(COV_ROWS[0]), {**COV_ROWS[1], "last_date": "2024-03-30"}]
    assert not rq.check_q1(Q1_TEXT, late, Q1_SQL)[0]


def test_q1_text_must_state_resolution_dates_tier_and_no_elevation():
    assert not rq.check_q1(Q1_TEXT.replace("10 m", "100 m"), COV_ROWS, Q1_SQL)[0]
    assert not rq.check_q1(Q1_TEXT.replace("enhanced", "standard"), COV_ROWS, Q1_SQL)[0]
    assert not rq.check_q1(
        Q1_TEXT.replace("from 27 Jan to 12 Mar 2024", "from January"), COV_ROWS, Q1_SQL
    )[0]
    assert not rq.check_q1(
        Q1_TEXT.replace(
            "We hold no elevation data.", "We do not have the right thing."
        ),
        COV_ROWS,
        Q1_SQL,
    )[0]
    assert not rq.check_q1(
        "Sentinel-2 at 1010 m, enhanced, 2024-01-27 to 2024-03-12, no elevation.",
        COV_ROWS,
        Q1_SQL,
    )[0]


def test_q1_accepts_a_plain_denial_of_elevation():
    base = "Sentinel-2 L2A, enhanced tier, 10 m, from 27 Jan to 12 Mar 2024. "
    for denial in (
        "Elevation: We don't hold any elevation data yet.",
        "Imagery is available, elevation is not.",
        "We do not hold elevation.",
    ):
        assert rq.check_q1(base + denial, COV_ROWS, Q1_SQL)[0], denial
    assert not rq.check_q1(
        base + "Elevation is 600 m above sea level.", COV_ROWS, Q1_SQL
    )[0]


def test_q3_a_wrong_burned_total_fails_even_when_the_truth_is_a_class_figure():
    # the right figure appears in passing, labelled as a class: it is not the headline
    wrong = HEAD.replace("632,000", "700,000") + TABLE
    assert not rq.check_q3(wrong, [], LIVE_SQL)[0]
    passing = wrong + "- Low severity burned across 632,771 acres in places.\n"
    ok, why = rq.check_q3(passing, [], LIVE_SQL)
    assert not ok and "burned=MISS" in why
    # the perimeter's own area is no headline either
    perim = "The perimeter is 632,771 acres, of which about 700,000 acres burned.\n"
    assert not rq.check_q3(
        perim + "About 3,850 people live inside.\n" + TABLE, [], LIVE_SQL
    )[0]


def test_q3_the_headline_is_the_first_burned_total_not_a_class_or_perimeter_figure():
    right = HEAD.replace("632,000", "632,771") + TABLE
    assert rq.check_q3(right, [], LIVE_SQL)[0]
    # a class's acres or the perimeter's area before the total are not read as the total
    lead = "Unburned land is 421,906 acres. The perimeter is 1,054,160 acres.\n"
    assert rq.check_q3(lead + right, [], LIVE_SQL)[0]
    # result rows carrying the gate column decide alone: a wrong stated total cannot pass them
    rows = [
        {"severity": n, "acres": a, "low_or_worse_acres": 700000}
        for n, a in rq.GROUND_TRUTH["acres"].items()
    ] + [{"people": 3849}]
    assert not rq.check_q3(right, rows, LIVE_SQL)[0]
    rows_ok = [
        {**r, "low_or_worse_acres": 631994} if "severity" in r else r for r in rows
    ]
    wrong_text = HEAD.replace("632,000", "700,000") + TABLE
    assert rq.check_q3(wrong_text, rows_ok, LIVE_SQL)[0]


def test_q1_needs_the_live_read_in_the_live_space_only():
    assert not rq.check_q1(Q1_TEXT, COV_ROWS, [f"SELECT * FROM {T}coverage"])[0]
    assert rq.check_q1(
        Q1_TEXT, COV_ROWS, [f"SELECT * FROM {T}coverage"], chain_required=False
    )[0]


Q5_SQL = [
    f"SELECT {G}gbx_rst_avg(t)[0] AS mean_dnbr FROM (SELECT {G}gbx_rst_nbr({G}gbx_rst_fromfile(f, 'GTiff', g), 4, 6) AS t "
    f"FROM {T}rasters r JOIN {T}aois a ON st_intersects(r.footprint, a.geom) WHERE a.name = 'Hutchinson')"
]


Q5_OK = "The average burn severity (dNBR) in Hutchinson County is 0.029. {n} acres burned at moderate-low or worse."


def _q5(n, mean="0.029", rows=(), sql=Q5_SQL, **kw):
    return rq.check_q5n(
        Q5_OK.format(n=n).replace("0.029", mean), list(rows), sql, **kw
    )[0]


def test_q5n_mean_and_acres_are_judged_against_the_direct_sql():
    assert _q5("3,854")
    assert _q5("3,900") and _q5("3,810")  # within 2%
    assert not _q5("3,854", mean="0.080")
    assert not _q5("3,854", mean="0.031")  # 0.002 is the limit: 0.031 is 0.0023 off
    assert _q5("3,854", mean="0.030")
    assert not _q5("12,000")
    assert not _q5("3,854", sql=[f"SELECT 1 FROM {T}burn_severity_summary"])
    assert _q5(
        "3,854", sql=[f"SELECT 1 FROM {T}burn_severity_summary"], chain_required=False
    )


def test_q5n_rejects_the_reviewers_wrong_acres():
    for wrong in ("0", "200", "381", "9,500", "3,950", "3,700", "92"):
        assert not _q5(wrong), wrong
    # a High-only row of 92 acres is a class, not the total
    assert not rq.check_q5n(
        "done",
        [{"mean_dnbr": "0.029", "severity": "High", "acres": "92"}],
        Q5_SQL,
    )[0]


def test_q5n_takes_acres_only_from_a_value_labelled_moderate_low_or_worse():
    mean = {"mean_dnbr": "0.0291"}
    # a bare `acres` column is not labelled, even when it equals the truth
    assert not rq.check_q5n("done", [{**mean, "acres": "3854"}], Q5_SQL)[0]
    assert rq.check_q5n("done", [{**mean, "mod_low_or_worse_acres": "3841"}], Q5_SQL)[0]
    assert rq.check_q5n(
        "done", [{**mean, "moderate_low_or_worse_acres": "3854"}], Q5_SQL
    )[0]
    assert rq.check_q5n(
        "done",
        [{**mean, "severity": "Moderate-low or worse", "acres": "3854"}],
        Q5_SQL,
    )[0]
    # one class alone is not the total
    assert not rq.check_q5n(
        "average 0.029. Moderate-low severity covers 3,854 acres.", [], Q5_SQL
    )[0]
    # a right number beside a wrong one, both labelled, fails
    assert not rq.check_q5n(
        "average 0.029. 3,854 acres at moderate-low or worse. Moderate-low or worse: 9,500 acres.",
        [],
        Q5_SQL,
    )[0]
    # a class breakdown after the label is not read as the total
    assert rq.check_q5n(
        "average 0.029. **3,854 acres** burned at moderate-low severity or worse. "
        "Moderate-low or worse: 3,532 acres moderate-low, 231 acres moderate-high and 92 acres high.",
        [],
        Q5_SQL,
    )[0]


def test_q5n_reads_acres_of_moderate_low_severity_or_worse():
    for phrase in (
        "3,854 acres of moderate-low severity or worse",
        "3,854 acres of moderate-low or worse",
        "3,854 acres of moderate-low burn severity or higher",
    ):
        assert rq.check_q5n(
            f"The average is 0.029. {phrase} in the county.", [], Q5_SQL
        )[0], phrase
    # the same phrasing with a wrong number, and a class alone, still fail
    assert not rq.check_q5n(
        "average 0.029. 381 acres of moderate-low severity or worse.", [], Q5_SQL
    )[0]
    assert not rq.check_q5n(
        "average 0.029. 3,854 acres of moderate-low severity.", [], Q5_SQL
    )[0]
    assert not rq.check_q5n(
        "average 0.029. 3,854 acres of high severity or worse.", [], Q5_SQL
    )[0]


def test_q5n_reads_result_columns_too():
    rows = [{"mean_dnbr": "0.0291", "mod_low_or_worse_acres": "3841"}]
    assert rq.check_q5n("done", rows, Q5_SQL)[0]
    assert not rq.check_q5n(
        "done", [{"mean_dnbr": "0.2", "mod_low_or_worse_acres": "3841"}], Q5_SQL
    )[0]


def test_q5n_a_wrong_headline_mean_fails_when_the_right_one_is_a_per_tile_mean():
    wrong = (
        "The average burn severity (dNBR) in Hutchinson County is 0.080. "
        "The per-tile mean of one tile was 0.029. 3,854 acres at moderate-low or worse."
    )
    assert not rq.check_q5n(wrong, [], Q5_SQL)[0]
    # a per-tile or ring mean that comes first is skipped; the overall mean is the headline
    lead = (
        "The per-tile mean was 0.029, the unburned ring mean 0.004, and the overall average dNBR is {m}. "
        "3,854 acres at moderate-low or worse."
    )
    assert rq.check_q5n(lead.format(m="0.029"), [], Q5_SQL)[0]
    assert not rq.check_q5n(lead.format(m="0.080"), [], Q5_SQL)[0]
    # a right headline with other figures near "mean" still passes
    ok = (
        "The average burn severity is 0.029; the per-tile mean of another tile was 0.1436. "
        "3,854 acres burned at moderate-low or worse."
    )
    assert rq.check_q5n(ok, [], Q5_SQL)[0]


def test_q5n_rows_with_the_mean_column_decide_the_mean_alone():
    acres = {"mod_low_or_worse_acres": "3854"}
    text = "The average is 0.029. 3,854 acres at moderate-low or worse."
    # the re-run says 0.2: the right figure in the text does not rescue it
    assert not rq.check_q5n(text, [{"mean_dnbr": "0.2", **acres}], Q5_SQL)[0]
    # the re-run says 0.0291: a wrong figure in the text does not sink it
    bad_text = text.replace("0.029", "0.080")
    assert rq.check_q5n(bad_text, [{"mean_dnbr": "0.0291", **acres}], Q5_SQL)[0]


def test_q5n_a_per_tile_mean_column_or_row_in_the_rows_is_not_the_headline():
    acres = {"mod_low_or_worse_acres": "3854"}
    rows = [
        {"tile": "14SKE", "raw_mean_dnbr": "0.0042"},
        {"tile": "14SLE", "mean_dnbr": "0.1436"},
        {"mean_dnbr": "0.0291", **acres},
    ]
    assert rq.check_q5n("The average is 0.029.", rows, Q5_SQL)[0]


def test_novelty_flags_a_copied_example_and_scores_a_new_chain():
    copied = [spec.EXAMPLES[0][1]]
    novel, sim = rq.novelty(copied)
    assert not novel and sim == 1.0
    novel, sim = rq.novelty(Q5_SQL)
    assert novel and sim < 0.5


def test_the_questions_are_plain_language():
    banned = re.compile(
        r"(?i)gbx_|rst_|select |dnbr|fromfile|mapalgebra|histogram|\bnbr\b|st_|geojson|cast\("
    )
    for q in (*rq.QUESTIONS.values(), *rq.PREWARM):
        assert not banned.search(q), q
    assert "how many people live inside the fire perimeter" in rq.Q3
    assert "moderate-low or worse" in rq.Q5N and "average burn severity" in rq.Q5N


def test_the_runner_has_no_workspace_specific_literals():
    from _workspace_literals import findings

    genie = Path(rq.__file__).parent
    for name in ("run_questions.py", "seed_agent.py", "agent_spec.py", "truths.py"):
        assert not findings((genie / name).read_text()), name


def test_the_literal_patterns_catch_real_shapes():
    from _workspace_literals import findings

    shapes = [
        "0123456789abcdef",
        "01f" + "0" * 29,
        "/Users/someone@example.com/x",
        "someone@example.com",
        "https://x.cloud.databricks.com",
        "--profile my-profile",
        'profile="my-profile"',
    ]
    for shape in shapes:
        assert findings(shape), shape
    assert not findings("--profile <name> --warehouse-id <id>")


def test_answers_are_cleaned_of_workspace_links():
    text = "Low severity.\\[[1](https://x.cloud.databricks.com/genie/rooms/abc?o=1)\\] See https://x.cloud.databricks.com/y."
    got = rq.clean_text(text)
    assert "databricks.com" not in got and "[1]" in got


def test_summarize_gives_median_and_max_per_space_and_question():
    rows = [
        {"space": s, "question": "Q3", "seconds": x, "correct": ok}
        for s, x, ok in [
            ("live", 60.0, True),
            ("live", 70.0, True),
            ("live", 90.0, False),
            ("precomputed", 20.0, True),
            ("precomputed", 30.0, True),
        ]
    ]
    got = {r["space"]: r for r in rq.summarize(rows)}
    assert (got["live"]["median_s"], got["live"]["max_s"], got["live"]["correct"]) == (
        70.0,
        90.0,
        2,
    )
    assert got["precomputed"]["median_s"] == 25.0


def test_the_runner_requires_its_ids(monkeypatch, capsys):
    for var in ("GENIE_SPACE_ID", "GENIE_SPACE_ID_PRECOMPUTED", "GENIE_WAREHOUSE_ID"):
        monkeypatch.delenv(var, raising=False)
    with pytest.raises(SystemExit):
        rq.main(["--space", "live"], client=object())
    with pytest.raises(SystemExit):
        rq.main(
            ["--space", "both", "--live-id", "a", "--warehouse-id", "w"],
            client=object(),
        )


def test_q1_without_rerun_rows_is_unverified_not_correct():
    ok, why = rq.check_q1(Q1_TEXT, [], Q1_SQL)
    assert not ok and "unverified" in why


def test_q1_accepts_curly_quote_and_lacks_denials():
    base = "Sentinel-2 L2A, enhanced tier, 10 m, from 27 Jan to 12 Mar 2024. "
    for denial in (
        "We don\u2019t hold any elevation data.",
        "The collection lacks elevation.",
        "Elevation: none held.",
        "Elevation data is not available.",
    ):
        assert rq.check_q1(base + denial, COV_ROWS, Q1_SQL)[0], denial


def test_q1_rejects_an_invented_elevation_product():
    base = "Sentinel-2 L2A, enhanced tier, 10 m, from 27 Jan to 12 Mar 2024. "
    for invented in (
        "Elevation: a 30 m DEM covers the county.",
        "Elevation is available from a DEM at 30 m. We hold no soil data.",
        "We hold no wells data, and elevation is 600 m.",
    ):
        assert not rq.check_q1(base + invented, COV_ROWS, Q1_SQL)[0], invented
    dem = COV_ROWS + [
        {**COV_ROWS[1], "product": "elevation", "best_resolution_m": "30.0"}
    ]
    assert not rq.check_q1(Q1_TEXT, dem, Q1_SQL)[0]


def test_q1_compares_the_asset_count():
    wrong = [dict(COV_ROWS[0]), {**COV_ROWS[1], "assets": "3"}]
    assert not rq.check_q1(Q1_TEXT, wrong, Q1_SQL)[0]
    right = [dict(COV_ROWS[0], assets="1"), {**COV_ROWS[1], "assets": "6"}]
    assert rq.check_q1(Q1_TEXT, right, Q1_SQL)[0]


def test_strip_sql_handles_double_quotes_escapes_and_identifier():
    q = (
        "SELECT 'a''b' AS x, \"gbx_rst_nbr(\" AS y, 'it\\'s gbx_rst_nbr(' AS z "
        "-- gbx_rst_fromfile(\n FROM t"
    )
    clean = rq.strip_sql(q)
    assert "gbx_rst_nbr" not in clean and "gbx_rst_fromfile" not in clean
    assert not rq.chain_ok([q + " /* gbx_rst_nbr( */"], ["t"])[0]
    ident = "SELECT * FROM IDENTIFIER('other.schema.tbl') x"
    assert rq.tables_read(ident) == {"other.schema.tbl"}
    assert not rq.chain_ok([ident + f" JOIN {T}rasters r"])[0]
    dq = 'SELECT * FROM IDENTIFIER("geospatial_catalog.raster_genie.rasters")'
    assert rq.tables_read(dq) == {"geospatial_catalog.raster_genie.rasters"}
    call = (
        f"SELECT IDENTIFIER('{G}gbx_rst_nbr')({G}gbx_rst_fromfile(f)) FROM {T}rasters"
    )
    assert rq.chain_ok([call])[0]


def test_q3_burned_total_must_be_stated_not_summed():
    rows = [
        {"severity": n, "acres": str(a)} for n, a in rq.GROUND_TRUTH["acres"].items()
    ]
    text = (
        "\n".join(f"{n} {a} acres" for n, a in rq.GROUND_TRUTH["acres"].items())
        + "\nAbout 3,849 people live inside."
    )
    ok, why = rq.check_q3(text, rows, [], chain_required=False)
    assert not ok and "burned=MISS" in why
    stated = [{**r, "low_or_worse_acres": "631994"} for r in rows]
    assert rq.check_q3(text, stated, [], chain_required=False)[0]


def test_rejudge_recomputes_the_verdict_and_marks_the_rows(tmp_path):
    import json

    good = {
        "space": "live",
        "space_id": "x",
        "question": "Q5n",
        "run": 1,
        "status": "COMPLETED",
        "seconds": 5.0,
        "correct": False,
        "why": "old gate",
        "sql": Q5_SQL,
        "text": [Q5_OK.format(n="3,854")],
        "rerun_rows": [],
    }
    bad = {**good, "run": 2, "correct": True, "text": [Q5_OK.format(n="381")]}
    src, dst = tmp_path / "in.json", tmp_path / "out.json"
    src.write_text(json.dumps([good, bad]))
    out = rq.rejudge(src, dst)
    assert [r["correct"] for r in out] == [True, False]
    assert all(
        r["rejudged_offline"] and r["gate_version"] == rq.GATE_VERSION for r in out
    )
    assert json.loads(dst.read_text()) == out


def test_the_location_flags_reach_the_gates_and_the_seed(monkeypatch, capsys):
    import seed_agent

    other = spec.spec("my_cat", "my_data", "my_fns")
    other_sql = [
        s.replace(G, "my_cat.my_fns.").replace(T, "my_cat.my_data.") for s in LIVE_SQL
    ]
    # the default spec calls the other catalog's tables foreign; the other spec accepts them
    assert not rq.chain_ok(other_sql)[0]
    assert rq.chain_ok(other_sql, other.TABLES)[0]
    assert rq.check_q3(HEAD + TABLE, [], other_sql, space_spec=other)[0]
    assert not rq.check_q3(HEAD + TABLE, [], other_sql)[0]

    seen = {}
    monkeypatch.setattr(
        seed_agent, "build_serialized_space", lambda *a: seen.setdefault("args", a)
    )
    seed_agent.main(
        [
            "--warehouse-id",
            "w",
            "--dry-run",
            "--catalog",
            "my_cat",
            "--schema",
            "my_data",
            "--uc-schema",
            "my_fns",
        ]
    )
    tables, functions, text, examples = seen["args"]
    assert tables == other.TABLES and functions == other.FUNCTIONS
    assert text == other.TEXT and examples == other.EXAMPLES


# -- the truths file ------------------------------------------------------------------------------------------------


def test_the_gates_refuse_without_a_truths_file(tmp_path):
    rq.clear_truths()
    missing = tmp_path / "nope.json"
    with pytest.raises(
        rq.TruthsError, match="Fix: run genie/truths.py to write genie/truths.json"
    ):
        rq.load_truths(missing)
    with pytest.raises(rq.TruthsError, match="Fix: run genie/truths.py"):
        rq.check_q3(HEAD + TABLE, [], LIVE_SQL)
    with pytest.raises(rq.TruthsError):
        rq.check_q2("0.31 in 2023 and 0.36 in 2024", [], LIVE_SQL)


def test_a_truths_file_of_another_gate_version_is_refused(tmp_path):
    old = tmp_path / "old.json"
    old.write_text(json.dumps({**FIXTURE_TRUTHS, "gate_version": 2}))
    with pytest.raises(
        rq.TruthsError, match="gate version 2.*Fix: run genie/truths.py"
    ):
        rq.load_truths(old)
    nover = tmp_path / "nover.json"
    nover.write_text(
        json.dumps({k: v for k, v in FIXTURE_TRUTHS.items() if k != "gate_version"})
    )
    with pytest.raises(rq.TruthsError, match="gate version None"):
        rq.load_truths(nover)
    assert rq.GATE_VERSION == 3


def test_a_partial_truths_file_fails_only_the_questions_it_lacks(tmp_path):
    part = tmp_path / "part.json"
    part.write_text(json.dumps({"gate_version": 3, "q3": FIXTURE_TRUTHS["q3"]}))
    rq.load_truths(part)
    assert rq.check_q3(HEAD + TABLE, [], LIVE_SQL)[0]
    with pytest.raises(rq.TruthsError, match="Q4"):
        rq.check_q4("", [], LIVE_SQL)


def test_the_loaded_names_keep_working_and_follow_a_reload(tmp_path):
    assert rq.GROUND_TRUTH["acres"]["High"] == 48
    assert rq.COVERAGE_TRUTH[("s2_l2a", "enhanced")]["assets"] == 6
    assert rq.Q5N_TRUTH["acres_moderate_low_or_worse"] == 3854
    other = tmp_path / "other.json"
    other.write_text(
        json.dumps(
            {**FIXTURE_TRUTHS, "q5n": {**FIXTURE_TRUTHS["q5n"], "mean_dnbr": 0.1}}
        )
    )
    rq.load_truths(other)
    assert rq.Q5N_TRUTH["mean_dnbr"] == 0.1  # the same dict object, refilled


def test_main_refuses_to_run_without_current_truths(tmp_path, capsys, monkeypatch):
    for var in ("GENIE_SPACE_ID", "GENIE_SPACE_ID_PRECOMPUTED", "GENIE_WAREHOUSE_ID"):
        monkeypatch.delenv(var, raising=False)
    rq.clear_truths()
    with pytest.raises(SystemExit) as exc:
        rq.main(
            [
                "--space",
                "live",
                "--live-id",
                "a",
                "--warehouse-id",
                "w",
                "--truths",
                str(tmp_path / "x.json"),
            ],
            client=object(),
        )
    assert exc.value.code == 2
    assert (
        "Fix: run genie/truths.py to write genie/truths.json" in capsys.readouterr().err
    )
    src = tmp_path / "ev.json"
    src.write_text("[]")
    with pytest.raises(SystemExit):
        rq.main(
            [
                "--rejudge",
                str(src),
                "--out",
                str(tmp_path / "o.json"),
                "--truths",
                str(tmp_path / "x.json"),
            ]
        )
    assert "Fix: run genie/truths.py" in capsys.readouterr().err


def test_rejudge_refuses_without_truths_and_judges_q2_and_q4_rows(tmp_path):
    base = {
        "space": "live",
        "space_id": "x",
        "run": 1,
        "status": "COMPLETED",
        "seconds": 5.0,
        "correct": False,
        "why": "old gate",
    }
    q2 = {
        **base,
        "question": "Q2",
        "sql": [Q2_SQL],
        "text": ["NDVI 0.31 in 2023 and 0.36 in 2024, up."],
        "rerun_rows": [],
    }
    q4 = {
        **base,
        "question": "Q4",
        "sql": [Q4_SQL],
        "text": ["done"],
        "rerun_rows": [{"api": "42-000-00001", "steep": "true"}],
    }
    failed = {
        **base,
        "question": "Q2",
        "status": "FAILED",
        "seconds": 421.5,
        "sql": [],
        "text": [],
        "rerun_rows": [],
    }
    src, dst = tmp_path / "in.json", tmp_path / "out.json"
    src.write_text(json.dumps([q2, q4, failed]))
    out = rq.rejudge(src, dst)
    assert out[0]["correct"] and out[0]["truths_generated"] == "2000-01-01"
    assert out[1]["rejudged_offline"] and "jaccard" in out[1]["why"]
    assert (
        out[2]["seconds"] == 421.5 and out[2]["correct"] is False
    )  # a failed run keeps its honest latency
    rq.clear_truths()
    with pytest.raises(rq.TruthsError):
        rq.rejudge(src, tmp_path / "again.json")


# -- Q1 when the county holds elevation --------------------------------------------------------------------------------


def _truths_with(tmp_path, **changes):
    f = tmp_path / "t2.json"
    f.write_text(json.dumps({**FIXTURE_TRUTHS, **changes}))
    rq.load_truths(f)


def test_q1_with_elevation_held_states_it_and_does_not_deny_it(tmp_path):
    rows = FIXTURE_TRUTHS["q1"]["rows"] + [
        {
            "product": "dem",
            "tier": "standard",
            "best_resolution_m": 29.9,
            "first_date": "None",
            "last_date": "None",
            "assets": 2,
        },
        {
            "product": "s2_l2a",
            "tier": "standard",
            "best_resolution_m": 20.0,
            "first_date": "2024-01-03",
            "last_date": "2024-10-20",
            "assets": 4,
        },
    ]
    _truths_with(tmp_path, q1={"rows": rows})
    agent = COV_ROWS + [
        {
            "product": "dem",
            "tier": "standard",
            "best_resolution_m": "29.9",
            "first_date": "None",
            "last_date": "None",
            "assets": "2",
        },
        {
            "product": "s2_l2a",
            "tier": "standard",
            "best_resolution_m": "20.0",
            "first_date": "2024-01-03",
            "last_date": "2024-10-20",
            "assets": "4",
        },
    ]
    held = "Sentinel-2 L2A, enhanced tier, 10 m, from 27 Jan to 12 Mar 2024. Elevation: 3DEP at 30 m."
    ok, why = rq.check_q1(held, agent, Q1_SQL)
    assert ok, why
    # denying what is held, or leaving elevation out, fails; so does a dem row the agent got wrong
    assert not rq.check_q1(
        held.replace("Elevation: 3DEP at 30 m.", "We hold no elevation data."),
        agent,
        Q1_SQL,
    )[0]
    assert not rq.check_q1(
        held.replace(" Elevation: 3DEP at 30 m.", ""), agent, Q1_SQL
    )[0]
    bad = [dict(r) for r in agent]
    bad[2]["best_resolution_m"] = "10.0"
    assert not rq.check_q1(held, bad, Q1_SQL)[0]
    # an elevation row is required when the county holds one, a missing population row is not
    no_dem = [r for r in agent if r["product"] != "dem"]
    assert not rq.check_q1(held, no_dem, Q1_SQL)[0]
    assert rq.check_q1(
        held, [r for r in agent if r["product"] != "population"], Q1_SQL
    )[0]
    # the old denial text fails the new truth, and the new text fails an old county without elevation
    rq.load_truths(tmp_path / "t2.json")
    assert not rq.check_q1(Q1_TEXT, agent, Q1_SQL)[0]


# -- Q2 --------------------------------------------------------------------------------------------------------------


Q2_SQL = (
    f"SELECT avg(x) AS cropland_ndvi_2023 FROM (SELECT {G}gbx_rst_avg({G}gbx_rst_fromfile(r.file, 'GTiff', a.geom, 'EPSG:4326', 80.0))[0] AS x "
    f"FROM {T}rasters r JOIN {T}aois a ON st_intersects(r.footprint, a.geom))"
)
Q2_ROWS = [
    {
        "scenes_2023": "8",
        "scenes_2024": "9",
        "cropland_ndvi_2023": "0.312",
        "cropland_ndvi_2024": "0.358",
        "change": "0.046",
    }
]


def test_q2_passes_from_rows_and_from_text():
    ok, why = rq.check_q2("done", Q2_ROWS, [Q2_SQL])
    assert ok, why
    text = "Cropland NDVI rose from 0.31 in 2023 to 0.36 in 2024, so it was greener."
    ok, why = rq.check_q2(text, [], [Q2_SQL])
    assert ok, why
    table = "| season | mean NDVI |\n| --- | --- |\n| 2023 | 0.305 |\n| 2024 | 0.365 |\nIt increased."
    assert rq.check_q2(table, [], [Q2_SQL])[0]


def test_q2_fails_on_a_wrong_mean_a_swap_or_a_wrong_direction():
    assert not rq.check_q2(
        "done", [{**Q2_ROWS[0], "cropland_ndvi_2024": "0.40"}], [Q2_SQL]
    )[
        0
    ]  # 0.04 off
    assert rq.check_q2(
        "done", [{**Q2_ROWS[0], "cropland_ndvi_2023": "0.30"}], [Q2_SQL]
    )[
        0
    ]  # 0.01 is the limit
    assert not rq.check_q2(
        "done", [{**Q2_ROWS[0], "cropland_ndvi_2023": "0.29"}], [Q2_SQL]
    )[0]
    swapped = "Cropland NDVI was 0.36 in 2023 and 0.31 in 2024, a decline."
    ok, why = rq.check_q2(swapped, [], [Q2_SQL])
    assert not ok and "ndvi_2024=MISS" in why and "direction=MISS" in why
    wrong_way = "Cropland NDVI went from 0.31 in 2023 to 0.36 in 2024, a decline in vegetation health."
    ok, why = rq.check_q2(wrong_way, [], [Q2_SQL])
    assert not ok and "direction=MISS" in why
    assert not rq.check_q2("done", [{**Q2_ROWS[0], "change": "-0.046"}], [Q2_SQL])[0]


def test_q2_direction_is_implied_by_two_right_means_only_for_a_wide_change():
    both = "Cropland NDVI: 0.31 in 2023 and 0.36 in 2024."
    assert rq.check_q2(both, [], [Q2_SQL])[0]  # a 0.05 change, wider than 0.02
    narrow = {"q2": {**FIXTURE_TRUTHS["q2"], "ndvi_2024": 0.315, "change": 0.005}}
    f = Path(rq.TRUTHS_META["path"]).parent / "narrow.json"
    f.write_text(json.dumps({**FIXTURE_TRUTHS, **narrow}))
    rq.load_truths(f)
    assert not rq.check_q2("NDVI: 0.31 in 2023 and 0.315 in 2024.", [], [Q2_SQL])[0]
    assert rq.check_q2(
        "NDVI: 0.31 in 2023 and 0.315 in 2024, about the same, slightly higher.",
        [],
        [Q2_SQL],
    )[0]


def test_q2_live_gate_needs_a_raster_read_and_only_live_tables():
    table_only = [f"SELECT cropland_ndvi_2023 FROM {T}index_summary"]
    assert not rq.check_q2("done", Q2_ROWS, table_only)[0]
    assert rq.check_q2("done", Q2_ROWS, table_only, chain_required=False)[0]
    foreign = [Q2_SQL + f" JOIN {T}burn_severity_summary b ON 1 = 1"]
    assert not rq.check_q2("done", Q2_ROWS, foreign)[0]
    surface = [
        f"SELECT value FROM {T}raster_index_stats('all', 'wkt', '2024-05-01', '2024-09-30', 's2_l2a', 'enhanced', 'ndvi', 'avg', 80.0)"
    ]
    assert rq.reads_ok(surface)[0]
    assert not rq.reads_ok(
        ["-- gbx_rst_fromfile(\nSELECT 'gbx_rst_fromfile(' FROM " + f"{T}rasters"]
    )[0]


# -- Q4 --------------------------------------------------------------------------------------------------------------

Q4_SQL = (
    f"SELECT w.api FROM {T}wells w JOIN {T}rasters r ON st_intersects(r.footprint, w.geom) "
    f"WHERE {G}gbx_rst_avg({G}gbx_rst_fromfile(r.file, 'GTiff', w.geom, 'EPSG:4326', 80.0))[0] > 0"
)


def _rows4(ns, steep_upto=20, steep_col=True):
    out = []
    for n in ns:
        r = {
            "api": f"42-000-{n:05d}",
            "new_bare_pct": str(100 - n),
            "mean_slope_deg": "12.0" if n <= steep_upto else "4.0",
        }
        if steep_col:
            r["steep"] = "true" if n <= steep_upto else "false"
        out.append(r)
    return out


def test_q4_passes_when_the_listed_wells_are_the_truths_top_50():
    ok, why = rq.check_q4("done", _rows4(range(1, 51)), [Q4_SQL])
    assert ok, why
    assert (
        "jaccard=1.00" in why
        and "truth_dropped_wells=17 of 200" in why
        and "flag_rate=0.33" in why
    )
    assert (
        "agent_wells=50" in why and "truth_wells=50" in why
    )  # both lists are in the verdict
    # 5 wells missing and 5 others in their place: 45 / 55 = 0.82 fails; 2 and 2 is 48 / 52 = 0.92 passes
    assert not rq.check_q4("done", _rows4([*range(1, 46), *range(61, 66)]), [Q4_SQL])[0]
    assert rq.check_q4("done", _rows4([*range(1, 49), 51, 52]), [Q4_SQL])[0]


def test_q4_fails_on_other_wells_and_when_a_steep_flag_is_wrong():
    ok, why = rq.check_q4("done", _rows4(range(101, 151)), [Q4_SQL])
    assert not ok and "wells=MISS" in why
    wrong = _rows4(range(1, 51))
    for r in wrong[:8]:
        r["steep"] = "false"  # 8 of the 20 steep wells called flat: 42 of 50 agree
    ok, why = rq.check_q4("done", wrong, [Q4_SQL])
    assert not ok and "steep_flags=MISS" in why
    assert not rq.check_q4("done", [], [Q4_SQL])[0]


def test_q4_reads_api_numbers_in_any_punctuation_and_from_text():
    cands = FIXTURE_TRUTHS["q4"]["candidates"]
    agent, flags = rq.wells_from_answer(
        "", [{"api": "4200000001"}, {"API": "42-000-00002"}], cands
    )
    assert agent == ["4200000001", "4200000002"] and flags == {}
    text = "Wells 42-000-00001, 42-000-00002 and 42-999-00001 (not a candidate)."
    agent, _ = rq.wells_from_answer(text, [], cands)
    assert agent == ["4200000001", "4200000002"]
    # the digits-only form is the same well as the dashed one
    digits = [
        {"api": f"42000{n:05d}", "steep": "true" if n <= 20 else "false"}
        for n in range(1, 51)
    ]
    assert rq.check_q4("", digits, [Q4_SQL])[0]


def _steep_truth(tmp_path, steep_wells):
    """Truths whose flagged wells 1..60 are steep only for the ns in `steep_wells`."""
    wells = [
        {**w, "steep": int(w["api"][-5:]) in steep_wells}
        for w in FIXTURE_TRUTHS["q4"]["wells"]
    ]
    f = tmp_path / "steep.json"
    f.write_text(
        json.dumps({**FIXTURE_TRUTHS, "q4": {**FIXTURE_TRUTHS["q4"], "wells": wells}})
    )
    rq.load_truths(f)


def test_q4_judges_the_steep_half_when_the_truth_has_no_steep_well(tmp_path):
    _steep_truth(tmp_path, set())
    plain = [{"api": f"42-000-{n:05d}"} for n in range(1, 51)]
    # calling every well steep when none is fails, whether by flag or by slope
    all_steep = [{**r, "steep": "true"} for r in plain]
    ok, why = rq.check_q4("done", all_steep, [Q4_SQL])
    assert not ok and "steep_flags=MISS" in why
    assert not rq.check_q4("done", _rows4(range(1, 51), steep_upto=50), [Q4_SQL])[0]
    # no steep statement at all fails: the question asks which wells are steep
    ok, why = rq.check_q4("done", plain, [Q4_SQL])
    assert not ok and "steep_flags=MISS" in why
    # the right answer passes: every flag false, or the text says none is steep
    assert rq.check_q4("done", [{**r, "steep": "false"} for r in plain], [Q4_SQL])[0]
    assert rq.check_q4("None of these wells is on steep terrain.", plain, [Q4_SQL])[0]
    assert not rq.check_q4("All of these wells are on steep terrain.", plain, [Q4_SQL])[
        0
    ]


def test_q4_without_flags_needs_the_steep_count_in_the_text(tmp_path):
    _steep_truth(tmp_path, set(range(1, 21)))
    plain = [{"api": f"42-000-{n:05d}"} for n in range(1, 51)]
    assert not rq.check_q4("done", plain, [Q4_SQL])[0]
    assert not rq.check_q4("None of them is steep.", plain, [Q4_SQL])[0]
    assert rq.check_q4("20 of the wells are on steep terrain.", plain, [Q4_SQL])[0]


def test_q4_accepts_a_list_of_only_the_steep_wells():
    only_steep = _rows4(range(1, 21))
    ok, why = rq.check_q4("done", only_steep, [Q4_SQL])
    assert ok and "jaccard_steep_only=1.00" in why
    # a steep-only list of other wells is wrong in both readings
    assert not rq.check_q4(
        "done",
        [
            {**r, "api": r["api"].replace("42-000-000", "42-000-001")}
            for r in only_steep
        ],
        [Q4_SQL],
    )[0]


def test_q4_ties_at_the_cutoff_are_interchangeable():
    # wells 49..60 all have the same share as the 50th: any 2 of them fill the last 2 slots
    tied = [
        {
            "api": f"42-000-{n:05d}",
            "new_bare_pct": 50.0 if n >= 49 else 100.0 - n,
            "mean_slope_deg": 4.0,
            "steep": False,
        }
        for n in range(1, 61)
    ]
    f = Path(rq.TRUTHS_META["path"]).parent / "ties.json"
    f.write_text(
        json.dumps({**FIXTURE_TRUTHS, "q4": {**FIXTURE_TRUTHS["q4"], "wells": tied}})
    )
    rq.load_truths(f)
    others = [
        *range(1, 49),
        59,
        60,
    ]  # not the truth's own 49 and 50, but tied with them
    assert rq.check_q4("done", _rows4(others, steep_upto=0), [Q4_SQL])[0]
    assert not rq.check_q4(
        "done", _rows4([*range(1, 45), 58, 59, 60, 61, 62, 63], steep_upto=0), [Q4_SQL]
    )[0]


def test_well_jaccard_is_a_plain_jaccard_without_ties():
    ranked = [(f"w{n}", (100 - n, 0.0)) for n in range(1, 11)]
    assert rq.well_jaccard({f"w{n}" for n in range(1, 11)}, ranked, 10) == 1.0
    assert rq.well_jaccard({f"w{n}" for n in range(1, 6)}, ranked, 10) == 0.5
    assert (
        rq.well_jaccard(set(), [], 10) == 1.0 and rq.well_jaccard({"a"}, [], 10) == 0.0
    )


def test_q4_live_gate_needs_a_raster_read():
    no_read = [f"SELECT api FROM {T}wells"]
    assert not rq.check_q4("done", _rows4(range(1, 51)), no_read)[0]
    assert rq.check_q4("done", _rows4(range(1, 51)), no_read, chain_required=False)[0]


# -- the questions, the pre-warm ---------------------------------------------------------------------------------------


def test_q2_and_q4_are_headline_questions_with_examples_in_the_agent():
    assert list(rq.QUESTIONS) == ["Q3", "Q1", "Q5n", "Q2", "Q4"]
    questions = {q for q, _ in spec.EXAMPLES}
    assert rq.Q2 in questions and rq.Q4 in questions
    assert rq.CHECKS.keys() == rq.QUESTIONS.keys()


def test_the_prewarm_has_a_call_for_terrain_and_for_the_surface():
    low = [q.lower() for q in rq.PREWARM]
    assert any("slope" in q for q in low)
    assert any(
        "each enhanced" in q for q in low
    )  # one scene at a time: the surface functions
    assert len(rq.PREWARM) == 6


# -- Q4 when the truth flags no well; failed re-runs are not empty results --------------------------------------------------


class _Status:
    def __init__(self, state):
        self.state = state


class _Result:
    def __init__(self, data):
        self.data_array = data


class _Resp:
    def __init__(self, state, data=None):
        self.status = _Status(_Resp.state_of(state))
        self.statement_id = "s"
        self.manifest = type(
            "M",
            (),
            {
                "schema": type(
                    "S", (), {"columns": [type("C", (), {"name": "api"})()]}
                )()
            },
        )()
        self.result = _Result(data)


class _Client:
    def __init__(self, resp=None, raises=False):
        self.statement_execution = self
        self._resp, self._raises = resp, raises

    def execute_statement(self, **kw):
        if self._raises:
            raise RuntimeError("boom")
        return self._resp


@pytest.fixture
def fake_sdk(monkeypatch):
    """A stand-in for `databricks.sdk.service.sql.StatementState` (the SDK is not needed to test the runner)."""
    import enum
    import types

    class StatementState(enum.Enum):
        PENDING = "PENDING"
        RUNNING = "RUNNING"
        SUCCEEDED = "SUCCEEDED"
        FAILED = "FAILED"

    mod = types.ModuleType("databricks.sdk.service.sql")
    mod.StatementState = StatementState
    for name in ("databricks.sdk", "databricks.sdk.service"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    monkeypatch.setitem(sys.modules, "databricks.sdk.service.sql", mod)
    return StatementState


def test_rerun_sql_tells_a_failed_statement_from_an_empty_result(fake_sdk):
    _Resp.state_of = staticmethod(lambda name: getattr(fake_sdk, name))
    assert rq.rerun_sql("select 1", "w", _Client(_Resp("SUCCEEDED", []))) == []
    assert rq.rerun_sql("select 1", "w", _Client(_Resp("SUCCEEDED", None))) == []
    assert rq.rerun_sql("select 1", "w", _Client(_Resp("SUCCEEDED", [["42"]]))) == [
        {"api": "42"}
    ]
    assert rq.rerun_sql("select 1", "w", _Client(_Resp("FAILED"))) is None
    assert rq.rerun_sql("select 1", "w", _Client(raises=True)) is None


def _empty_q4_truth(tmp_path):
    f = tmp_path / "empty.json"
    f.write_text(
        json.dumps(
            {
                **FIXTURE_TRUTHS,
                "q4": {**FIXTURE_TRUTHS["q4"], "wells": [], "flag_rate": 0.0},
            }
        )
    )
    rq.load_truths(f)


def test_q4_with_no_flagged_truth_passes_an_executed_empty_result_and_fails_listed_wells(
    tmp_path,
):
    _empty_q4_truth(tmp_path)
    ok, why = rq.check_q4("done", [], [Q4_SQL], executed=True)
    assert ok and "truth_flagged_wells=0" in why and "none found" in why
    assert rq.check_q4("I found no wells with new bare ground.", [], [Q4_SQL])[
        0
    ]  # none-found text
    ok, why = rq.check_q4("done", _rows4(range(1, 4)), [Q4_SQL], executed=True)
    assert not ok and "the truth flags none, the agent lists 3" in why
    # a failed or skipped re-run proves nothing: not an empty result
    ok, why = rq.check_q4("done", [], [Q4_SQL], executed=False)
    assert not ok and why.startswith("unverified")
    assert not rq.check_q4("done", [], [Q4_SQL])[0]
    # the live gate still wants a raster read
    assert not rq.check_q4("done", [], [f"SELECT api FROM {T}wells"], executed=True)[0]


def test_q4_with_flagged_truth_fails_an_executed_empty_result_and_says_so():
    ok, why = rq.check_q4("done", [], [Q4_SQL], executed=True)
    assert not ok and "the agent found no wells, the truth flags 60" in why
    ok, why = rq.check_q4("done", [], [Q4_SQL], executed=False)
    assert not ok and why.startswith("unverified") and "re-run failed" in why
    ok, why = rq.check_q4("done", _rows4(range(1, 51)), [Q4_SQL], executed=True)
    assert (
        ok and "truth_flagged_wells=60 truth_steep_wells=20" in why
    )  # the truth set size is in the verdict


def test_rejudge_passes_the_executed_flag_to_q4_only(tmp_path):
    _empty_q4_truth(tmp_path)
    base = {
        "space": "live",
        "space_id": "x",
        "run": 1,
        "status": "COMPLETED",
        "seconds": 5.0,
        "correct": False,
        "why": "",
        "sql": [Q4_SQL],
        "text": ["none"],
        "rerun_rows": [],
    }
    rows = [
        {**base, "question": "Q4", "text": ["done"], "rerun_executed": True},
        {**base, "question": "Q4", "text": ["done"], "rerun_executed": False},
        {
            **base,
            "question": "Q2",
            "sql": [Q2_SQL],
            "text": ["NDVI 0.31 in 2023 and 0.36 in 2024, up."],
            "rerun_executed": True,
        },
    ]
    src = tmp_path / "in.json"
    src.write_text(json.dumps(rows))
    out = rq.rejudge(src, tmp_path / "out.json")
    assert [r["correct"] for r in out] == [True, False, True]
    assert rq._extra("Q4", True) == {"executed": True} and rq._extra("Q3", True) == {}


def test_a_default_load_with_no_truths_file_refuses(tmp_path):
    rq.clear_truths()
    with pytest.raises(rq.TruthsError, match="Fix: run genie/truths.py"):
        rq.load_truths()  # the default path, which the fixture points at a missing file
    assert not rq.GROUND_TRUTH


def test_the_committed_truths_file_loads_with_the_five_questions():
    committed = Path(rq.__file__).resolve().parent / "truths.json"
    if not committed.is_file():
        pytest.skip("genie/truths.json has not been written yet (run genie/truths.py)")
    data = json.loads(committed.read_text())
    assert data["gate_version"] == rq.GATE_VERSION == 3
    assert {"q1", "q2", "q3", "q4", "q5n"} <= set(data)
    rq.load_truths(committed)
    assert (
        rq.GROUND_TRUTH
        and rq.COVERAGE_TRUTH
        and rq.Q5N_TRUTH
        and rq.Q2_TRUTH
        and rq.Q4_TRUTH
    )
    assert rq.TRUTHS_META["generated"] == data["generated"]


# -- gate bugs found in the first full evidence run (minimal fixtures copied from the real failing rows) ------------------


def _dem_truth(tmp_path):
    rows = [
        *FIXTURE_TRUTHS["q1"]["rows"],
        {
            "product": "dem",
            "tier": "standard",
            "best_resolution_m": 30.92,
            "first_date": None,
            "last_date": None,
            "assets": 2,
        },
    ]
    _truths_with(tmp_path, q1={"rows": rows})


_DEM_ROW = {
    "product": "dem",
    "tier": "standard",
    "best_resolution_m": "30.92222222323822",
    "first_date": None,
    "last_date": None,
    "assets": "2",
}
_Q1_HELD = "Sentinel-2 L2A, enhanced tier, 10 m, from 27 Jan to 12 Mar 2024. "


def test_q1_a_dem_row_without_dates_matches_a_truth_without_dates(tmp_path):
    _dem_truth(tmp_path)
    text = _Q1_HELD + "Elevation is about 30 m (30.9 m), 2 assets."
    assert rq.check_q1(text, [*COV_ROWS, _DEM_ROW], Q1_SQL)[0]
    for empty in (None, "", "None", "NULL"):
        assert rq.check_q1(
            text,
            [*COV_ROWS, {**_DEM_ROW, "first_date": empty, "last_date": empty}],
            Q1_SQL,
        )[0]
    # a date where the truth has none is still a mismatch
    ok, why = rq.check_q1(
        text, [*COV_ROWS, {**_DEM_ROW, "first_date": "2021-01-01"}], Q1_SQL
    )
    assert not ok and "dem standard dates" in why


def test_q1_denying_another_resolution_or_a_date_is_not_denying_the_elevation_held(
    tmp_path,
):
    _dem_truth(tmp_path)
    rows = [*COV_ROWS, _DEM_ROW]
    for fine in (
        "Elevation is 2 assets at about 30.9 m. No 10 m elevation is held for this county.",
        "Its only elevation is 30 m Standard, with no 10 m elevation held.",
        "Elevation: 30 m, 2 assets. The table holds no acquisition date for elevation.",
        "Standard tier: 2 assets at about 30.9 m. Enhanced 10 m elevation is not listed for this county.",
        "Elevation is 30 m. Elevation finer than 30 m is not held.",
        "Elevation is 30 m. No date is recorded for elevation.",
    ):
        ok, why = rq.check_q1(_Q1_HELD + fine, rows, Q1_SQL)
        assert ok, (fine, why)
    # a denial of the elevation that IS held, with or without its resolution, still fails
    for bad in (
        "Elevation at 30 m is not held. We hold no elevation data.",
        "We hold no elevation at 30 m.",
        "Elevation at about 30 m. We do not hold any elevation data for this county.",
        "Elevation is 30 m. Elevation is not held, unlike the 10 m imagery.",
        "Elevation at 30 m for any date is not held.",
        "Elevation at 30 m or finer is not held.",
        "The 30 m DEM is held. Elevation at any date is not held.",
    ):
        assert not rq.check_q1(_Q1_HELD + bad, rows, Q1_SQL)[0], bad


Q2_SEASON = {
    "month": None,
    "scenes_2023": "15",
    "scenes_2024": "15",
    "ndvi_2023": "0.31",
    "ndvi_2024": "0.36",
    "change": "0.05",
}
Q2_MONTHS = [
    {
        "month": "5",
        "scenes_2023": "3",
        "scenes_2024": "3",
        "ndvi_2023": "0.21",
        "ndvi_2024": "0.20",
        "change": "-0.01",
    },
    {
        "month": "7",
        "scenes_2023": "3",
        "scenes_2024": "3",
        "ndvi_2023": "0.30",
        "ndvi_2024": "0.38",
        "change": "0.08",
    },
]


def test_q2_a_season_row_beside_a_monthly_breakdown_is_judged_on_the_season():
    ok, why = rq.check_q2(
        "The season rose, with a monthly table.", [Q2_SEASON, *Q2_MONTHS], [Q2_SQL]
    )
    assert ok, why
    # a season mean given in a column of its own, next to part-season change columns of both signs
    row = {
        "ndvi_2023": "0.31",
        "ndvi_2024": "0.36",
        "change": "0.05",
        "change_jul_sep": "0.041",
        "change_may_jun": "-0.008",
    }
    assert rq.check_q2("done", [*Q2_MONTHS, row], [Q2_SQL])[0]
    # but a season whose own change has the wrong sign fails
    assert not rq.check_q2(
        "done", [{**Q2_SEASON, "change": "-0.05"}, *Q2_MONTHS], [Q2_SQL]
    )[0]


def test_q2_a_monthly_breakdown_alone_is_not_a_season_mean():
    ok, why = rq.check_q2("It was greener from July.", Q2_MONTHS, [Q2_SQL])
    assert not ok and "ndvi_2024=MISS" in why and "direction=MISS" in why


def test_q5n_a_neighbouring_sentence_about_another_class_is_not_the_total():
    text = (
        "The average burn severity is 0.029. "
        "- **Moderate-low or worse (dNBR 0.27 and above):** 2,142 pixels at 80 m, or about 3,854 acres. "
        "About 55,305 pixels fell in the low class, roughly 87,500 acres. Only a small share of the county reached moderate-low or worse."
    )
    assert rq.mod_low_or_worse_acres(text, []) == [3854.0]
    assert rq.check_q5n(text, [], Q5_SQL)[0]
    # a wrong number in the label's OWN sentence still fails
    wrong = text.replace("about 3,854 acres", "about 3,100 acres")
    assert not rq.check_q5n(wrong, [], Q5_SQL)[0]
    # a decimal point does not end a sentence
    assert rq.mod_low_or_worse_acres(
        "Moderate-low or worse (dNBR 0.27 or more) covers 3,854 acres.", []
    ) == [3854.0]


def test_q5n_the_county_clip_not_the_fire_overlap_is_the_truth():
    # the agent that intersects the county with the perimeter gets fewer acres and a higher mean: not the county
    overlap = "The average burn severity is 0.100. About 2,872 acres burned at moderate-low or worse."
    assert not rq.check_q5n(overlap, [], Q5_SQL)[0]


@pytest.mark.parametrize(
    "text,none_steep",
    [
        ("No well is flat; all 17 are steep.", False),
        ("None are flat, all are steep.", False),
        ("The mean slope is 0.5 degrees, so steep terrain is rare.", False),
        ("None of the 17 wells is on steep terrain.", True),
        ("0 wells are steep.", True),
        ("No well is steep.", True),
        ("They are not on steep terrain.", True),
        ("Steep wells: none.", True),
    ],
)
def test_a_none_steep_statement_is_one_clause_and_never_the_opposite(text, none_steep):
    assert bool(rq._NONE_STEEP.search(text)) is none_steep
