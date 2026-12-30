"""Resolution helpers: the audit sample, thresholds, mutual best, anchor star, silver labels, bootstrap."""

import numpy as np
import pandas as pd
import pytest

from chicago import resolve


def _scores(n=3000, seed=1):
    rng = np.random.default_rng(seed)
    return pd.DataFrame({"pair_key": [f"{i}|{i + 1}" for i in range(n)], "score": rng.random(n)})


# ---- stratified_audit ---------------------------------------------------------------------------------------------


def test_stratified_audit_has_forty_per_quintile_and_a_disjoint_140_60_split():
    audit = resolve.stratified_audit(_scores())
    assert len(audit) == 200 and audit["pair_key"].is_unique
    assert audit.groupby("stratum").size().tolist() == [40] * 5
    assert audit["split"].value_counts().to_dict() == {"calibration": 140, "held_out": 60}
    assert audit.groupby(["stratum", "split"]).size().unstack().loc[:, "calibration"].tolist() == [28] * 5


def test_stratified_audit_strata_follow_the_score_quintiles():
    s = _scores()
    audit = resolve.stratified_audit(s).merge(s.rename(columns={"score": "s"}), on="pair_key")
    means = audit.groupby("stratum")["s"].mean().tolist()
    assert means == sorted(means) and means[0] < 0.2 < 0.8 < means[-1]


def test_stratified_audit_is_stable_for_a_seed_and_changes_with_another():
    s = _scores()
    a = resolve.stratified_audit(s)
    assert a.equals(resolve.stratified_audit(s))
    assert a.equals(resolve.stratified_audit(s.sample(frac=1, random_state=3)))  # the order of the rows does not matter
    assert set(a["pair_key"]) != set(resolve.stratified_audit(s, seed=7)["pair_key"])


def test_stratified_audit_marks_twenty_calibration_pairs_to_show_again():
    a = resolve.stratified_audit(_scores())
    again = a[a["relabel"]]
    assert (
        len(again) == 20
        and set(again["split"]) == {"calibration"}
        and again.groupby("stratum").size().tolist() == [4] * 5
    )


def test_stratified_audit_refuses_too_few_pairs_and_odd_sizes():
    with pytest.raises(ValueError, match="pairs"):
        resolve.stratified_audit(_scores(150))
    with pytest.raises(ValueError, match="multiple"):
        resolve.stratified_audit(_scores(), n=201)


# ---- thresholds ---------------------------------------------------------------------------------------------------


def _labelled():
    # scores 0.1 .. 1.0 in steps of 0.1; the matches are the top four and one low outlier
    rows = [
        (0.1, "non_match"),
        (0.2, "non_match"),
        (0.3, "non_match"),
        (0.4, "match"),
        (0.5, "non_match"),
        (0.6, "non_match"),
        (0.7, "match"),
        (0.8, "match"),
        (0.9, "match"),
        (1.0, "match"),
    ]
    return pd.DataFrame(rows, columns=["score", "label"])


def test_thresholds_t_hi_is_the_lowest_score_with_precision_at_the_bar():
    df = _labelled()
    t_hi, t_lo = resolve.thresholds(df, "score", p_hi=0.95, r_lo=0.05)
    assert t_hi == pytest.approx(0.7)  # >= 0.7: 4 of 4 match; >= 0.6 would be 4 of 5
    assert t_lo == pytest.approx(0.3)  # <= 0.3: 0 of 3 match; <= 0.4 would be 1 of 4


def test_thresholds_with_a_looser_bar_ignore_unsure_labels_and_keep_the_grey_zone_ordered():
    df = pd.concat([_labelled(), pd.DataFrame({"score": [0.55, 0.95], "label": ["unsure", "unsure"]})])
    t_hi, t_lo = resolve.thresholds(df, "score", p_hi=0.8, r_lo=0.3)
    assert t_hi == pytest.approx(0.6)  # >= 0.6: 4 of 5 match
    assert t_lo == pytest.approx(0.6)  # <= 0.7 would be 2 of 7, but a low threshold never passes the high one


def test_thresholds_when_nothing_reaches_the_bar():
    df = pd.DataFrame({"score": [0.1, 0.2, 0.3], "label": ["non_match", "match", "non_match"]})
    t_hi, t_lo = resolve.thresholds(df, "score")
    assert t_hi == float("inf")
    assert t_lo == pytest.approx(0.1)  # no score leaves the matches below 5%: only the lowest, 0 of 1


def test_thresholds_t_lo_never_exceeds_t_hi():
    df = pd.DataFrame({"score": [0.1, 0.9], "label": ["non_match", "match"]})
    t_hi, t_lo = resolve.thresholds(df, "score")
    assert t_lo <= t_hi


# ---- mutual best ---------------------------------------------------------------------------------------------------


def test_mutual_best_sql_keeps_only_pairs_that_are_each_others_best_per_provider_pair(spark):
    rows = [
        # a1's best b is b1 (0.9) and b1's best a is a1: kept. a1-b2 is a1's second best: dropped.
        (1, 10, "atp", "overture", 0.9, 5.0),
        (1, 11, "atp", "overture", 0.6, 9.0),
        # a2 prefers b1 (0.95), but b1 prefers a2 too: a2-b1 is mutual, so a1-b1 cannot also be.
        (2, 10, "atp", "overture", 0.95, 4.0),
        # a3-b3 are alone for each other
        (3, 12, "atp", "overture", 0.4, 30.0),
        # another provider pair does not compete with atp-overture: a1's best osm is its own
        (1, 20, "atp", "osm", 0.3, 50.0),
    ]
    spark.createDataFrame(
        rows, "a_id long, b_id long, a_provider string, b_provider string, score double, d_m double"
    ).createOrReplaceTempView("pairs_t")
    got = {(r["a_id"], r["b_id"]) for r in spark.sql(resolve.mutual_best_sql("pairs_t", "score")).collect()}
    assert got == {(2, 10), (3, 12), (1, 20)}


def test_mutual_best_sql_breaks_a_tie_by_distance_then_id(spark):
    rows = [(1, 10, "atp", "overture", 0.8, 9.0), (1, 11, "atp", "overture", 0.8, 3.0)]
    spark.createDataFrame(
        rows, "a_id long, b_id long, a_provider string, b_provider string, score double, d_m double"
    ).createOrReplaceTempView("ties_t")
    assert [(r["a_id"], r["b_id"]) for r in spark.sql(resolve.mutual_best_sql("ties_t", "score")).collect()] == [
        (1, 11)
    ]


# ---- anchor star and entities ---------------------------------------------------------------------------------------


def _links(rows):
    return pd.DataFrame(rows, columns=["a_id", "b_id", "score"])


def test_anchor_star_never_links_a_record_to_two_anchors():
    links = _links([(1, 100, 0.9), (2, 100, 0.95), (1, 101, 0.8), (3, 100, 0.99)])
    star = resolve.anchor_star(links, anchors={1, 2})
    assert star["record_id"].is_unique
    got = dict(zip(star["record_id"], star["anchor_id"]))
    assert got == {100: 2, 101: 1}  # 100 is linked to anchors 1 and 2: the better score wins; 3-100 has no anchor


def test_anchor_star_ignores_links_between_two_anchors_and_breaks_ties_by_anchor_id():
    links = _links([(1, 2, 0.99), (5, 7, 0.9), (4, 7, 0.9)])
    star = resolve.anchor_star(links, anchors={1, 2, 4, 5})
    assert dict(zip(star["record_id"], star["anchor_id"])) == {7: 4}


def test_anchor_star_of_no_links_is_empty_with_its_columns():
    star = resolve.anchor_star(_links([]), anchors={1})
    assert list(star.columns) == ["anchor_id", "record_id", "score"] and star.empty


def test_entity_ids_join_a_chain_and_keep_two_anchors_apart():
    links = _links([(10, 11, 0.9), (11, 12, 0.9), (1, 11, 0.8), (2, 20, 0.9), (20, 21, 0.9), (2, 1, 0.9)])
    ent = resolve.entity_ids([10, 11, 12, 20, 21, 30, 1, 2], links, anchors={1, 2})
    e = dict(zip(ent["poi_id"], ent["entity_id"]))
    assert e[10] == e[11] == e[12] == e[1]  # the chain hangs on anchor 1
    assert e[20] == e[21] == e[2] and e[2] != e[1]
    assert e[30] == 30
    sizes = dict(zip(ent["poi_id"], ent["entity_size"]))
    assert sizes[10] == 4 and sizes[30] == 1


def test_entity_ids_without_an_anchor_use_the_smallest_id():
    ent = resolve.entity_ids([5, 6, 7], _links([(7, 6, 0.9), (6, 5, 0.9)]), anchors=set())
    assert set(ent["entity_id"]) == {5} and not ent["has_anchor"].any()


# ---- the bootstrap --------------------------------------------------------------------------------------------------


def test_bootstrap_prf_point_estimates_and_reproducibility():
    y_true = np.array([1, 1, 1, 0, 0, 0, 1, 0, 1, 0] * 6)
    y_pred = np.array([1, 1, 0, 0, 1, 0, 1, 0, 1, 0] * 6)
    groups = np.repeat(np.arange(30), 2)
    a = resolve.bootstrap_prf(y_true, y_pred, groups, n=200, seed=3)
    b = resolve.bootstrap_prf(y_true, y_pred, groups, n=200, seed=3)
    assert a == b
    assert a != resolve.bootstrap_prf(y_true, y_pred, groups, n=200, seed=4)
    tp, fp, fn = 24, 6, 6
    assert a["precision"] == pytest.approx(tp / (tp + fp)) and a["recall"] == pytest.approx(tp / (tp + fn))
    assert a["f1"] == pytest.approx(2 * 0.8 * 0.8 / 1.6)
    for k in ("precision", "recall", "f1"):
        assert a[f"{k}_lo"] <= a[k] <= a[f"{k}_hi"]
    assert a["n"] == 60 and a["n_groups"] == 30 and a["n_boot"] == 200


def test_bootstrap_prf_with_no_predicted_positive_is_zero_not_an_error():
    r = resolve.bootstrap_prf([1, 0, 1], [0, 0, 0], [1, 2, 3], n=50, seed=0)
    assert r["precision"] == 0.0 and r["recall"] == 0.0 and r["f1"] == 0.0


# ---- silver labels --------------------------------------------------------------------------------------------------


def _silver_tables(spark):
    std = [
        # poi_id, provider, provider_id, brand_norm, name_norm
        (1, "overture", "ov-a", "loves", "loves 352"),  # sources name the ATP record
        (2, "atp", "loves_us:352", "loves", "loves 352"),
        (3, "overture", "ov-b", "pilot flying j", "pilot flying j alsip"),  # same store page
        (4, "atp", "pilot_flying_j:21", "pilot flying j", "pilot flying j alsip"),
        (5, "overture", "ov-c", None, "ta effingham 35"),  # same store number
        (6, "atp", "travelcenters_of_america_us:35", "ta", "ta effingham 35"),
        (7, "overture", "ov-d", "shell", "shell"),  # a different brand next to a Pilot
        (8, "atp", "pilot_flying_j:99", "pilot flying j", "pilot flying j joliet"),
        (9, "overture", "ov-e", None, "joe diesel"),  # far away
        (10, "atp", "loves_us:400", "loves", "loves 400"),
        (11, "overture", "ov-f", None, "unnamed"),  # close, no key, no brand: no silver label
        (12, "atp", "loves_us:500", "loves", "loves 500"),
    ]
    spark.createDataFrame(
        std, "poi_id long, provider string, provider_id string, brand_norm string, name_norm string"
    ).write.mode("overwrite").saveAsTable("poi_std")
    ov = [
        ("ov-a", [("AllThePlaces", "FEATURE-352")], ["https://www.loves.com/"], "Love's #352"),
        ("ov-b", [("meta", "x")], ["https://pilotcompany.com/locations/21"], "Pilot Travel Center"),
        ("ov-c", [("meta", "x")], ["https://www.ta-petro.com/"], "TA Effingham #0035"),
        ("ov-d", [("meta", "x")], None, "Shell"),
        ("ov-e", [("meta", "x")], None, "Joe Diesel"),
        ("ov-f", [("meta", "x")], None, "Unnamed"),
    ]
    spark.createDataFrame(
        ov, "id string, sources array<struct<dataset:string, record_id:string>>, websites array<string>, name string"
    ).selectExpr("id", "sources", "websites", "struct(name AS primary) AS names").write.mode("overwrite").saveAsTable(
        "poi_bronze_overture"
    )
    atp = [
        ("loves_us", "FEATURE-352", "352", "https://www.loves.com/locations/ca/x-352"),
        ("pilot_flying_j", "F21", "21", "https://pilotcompany.com/locations/21"),
        ("travelcenters_of_america_us", "F35", "35", "https://www.ta-petro.com/location/il/ta-effingham/"),
        ("pilot_flying_j", "F99", "99", "https://pilotcompany.com/locations/99"),
        ("loves_us", "F400", "400", None),
        ("loves_us", "F500", "500", None),
    ]
    spark.createDataFrame(atp, "spider string, feature_id string, ref string, website string").selectExpr(
        "spider", "feature_id", "ref", "map('website', website) AS tags"
    ).write.mode("overwrite").saveAsTable("poi_bronze_atp")
    pairs = [
        # pair_key, a_id, b_id, d_m
        ("1|2", 1, 2, 30.0),
        ("3|4", 3, 4, 60.0),
        ("5|6", 5, 6, 80.0),
        ("7|8", 7, 8, 40.0),  # brands differ, near
        ("9|10", 9, 10, 4000.0),  # far: outside the gate
        ("11|12", 11, 12, 70.0),  # near, no key, the second has a brand but the first none
        ("1|10", 1, 10, 900.0),  # same brand, a different store number, inside the gate: no label
    ]
    spark.createDataFrame(pairs, "pair_key string, a_id long, b_id long, d_m double").write.mode(
        "overwrite"
    ).saveAsTable("pair_scores_bf")


def test_silver_labels_sql_positives_from_the_keys_and_negatives_from_the_gate_and_brands(spark):
    _silver_tables(spark)
    sql = resolve.silver_labels_sql("spark_catalog", "default")
    got = {r["pair_key"]: (r["label"], r["silver_key"]) for r in spark.sql(sql).collect()}
    assert got["1|2"] == ("match", "overture_sources")
    assert got["3|4"] == ("match", "store_page")
    assert got["5|6"] == ("match", "store_number")
    assert got["7|8"][0] == "non_match" and got["9|10"][0] == "non_match"
    assert "11|12" not in got and "1|10" not in got
