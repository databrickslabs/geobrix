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


def test_a_short_pool_gives_everything_it_has_and_never_fails():
    audit = resolve.stratified_audit(_scores(150))
    assert 0 < len(audit) < 150 and audit["pair_key"].is_unique
    assert len(resolve.stratified_audit(_scores(), n=201, n_cal=141)) == 201


def _mostly_far(n=100000, seed=2):
    """98 percent of the pairs are far apart with low scores; the rest are near and score by distance."""
    rng = np.random.default_rng(seed)
    near = rng.random(n) < 0.02
    d = np.where(near, rng.random(n) * 900, 20000 + rng.random(n) * 300000)
    score = np.where(near, np.clip(1 - d / 1000 + rng.normal(0, 0.15, n), 0, 1), rng.random(n) * 0.3)
    keys = [f"{i % 3000}|{3000 + i}" for i in range(n)]
    return pd.DataFrame({"pair_key": keys, "score": score, "d_m": d}).drop_duplicates("pair_key")


def test_a_gated_audit_draws_from_the_near_pairs_only():
    pool = _mostly_far()
    audit = resolve.stratified_audit(pool, gate_m=1000).merge(pool, on="pair_key", suffixes=("", "_p"))
    assert len(audit) == 200 and (audit["d_m"] <= 1000).all()
    # without the gate the queue is almost all far pairs; with it every pair is near and the top fifth scores high
    ungated = resolve.stratified_audit(pool).merge(pool, on="pair_key", suffixes=("", "_p"))
    assert (ungated["d_m"] <= 1000).mean() < 0.2
    top = audit[audit["stratum"] == 5]
    assert (top["score"] > 0.5).mean() > 0.9
    assert audit.groupby("stratum")["score"].mean().is_monotonic_increasing


def test_an_audit_never_puts_a_record_in_both_splits():
    pool = _mostly_far()
    audit = resolve.stratified_audit(pool, gate_m=1000)
    recs = {sp: set() for sp in ("calibration", "held_out")}
    for k, sp in zip(audit["pair_key"], audit["split"]):
        recs[sp].update(k.split("|"))
    assert recs["calibration"].isdisjoint(recs["held_out"])
    assert audit["split"].value_counts().to_dict() == {"calibration": 140, "held_out": 60}


def test_pair_split_is_stable_and_needs_both_records_on_one_side():
    a = resolve.pair_split("1|2")
    assert a == resolve.pair_split("1|2")
    splits = [resolve.pair_split(f"{i}|{i + 1}") for i in range(500)]
    assert set(splits) == {"calibration", "held_out", None}
    with pytest.raises(ValueError, match="Fix"):
        resolve.pair_split("12")


def test_a_gate_that_leaves_few_pairs_returns_them_all():
    pool = _mostly_far(2000)
    audit = resolve.stratified_audit(pool, gate_m=1000)
    assert 0 < len(audit) < 200 and (audit.merge(pool, on="pair_key")["d_m"] <= 1000).all()


def test_a_gate_without_a_distance_column_says_what_to_do():
    with pytest.raises(ValueError, match="d_m.*Fix"):
        resolve.stratified_audit(_scores(), gate_m=1000)


def _with_families(n=300000, truck_share=0.1):
    pool = _mostly_far(n)
    rng = np.random.default_rng(5)
    u = rng.random(len(pool))
    fam = np.select(
        [
            u < truck_share * 0.80,
            u < truck_share * 0.97,
            u < truck_share,
            u < truck_share + 0.40,
            u < truck_share + 0.80,
        ],
        ["truck_stop", "truck_parking", "rest_area", "ev_charging", "fuel"],
        "car_parking",
    )
    return pool.assign(family=fam)


def _by_group(audit):
    return audit["family_group"].value_counts().to_dict()


def test_the_allocation_sums_to_n_and_each_group_gets_its_share_when_the_pool_allows():
    avail = {(g, sp): 900 for g in resolve.GROUP_SHARES for sp in resolve.SPLITS}
    take, short = resolve.allocate_audit(avail, resolve.GROUP_SHARES, 200, 140)
    assert sum(take.values()) == 200 and short == {}
    assert {g: take[(g, "calibration")] + take[(g, "held_out")] for g in resolve.GROUP_SHARES} == resolve.GROUP_SHARES
    assert {g: take[(g, "calibration")] for g in resolve.GROUP_SHARES} == {"truck": 56, "ev": 42, "other": 42}


def test_a_short_group_hands_its_remainder_to_the_others_and_nothing_fails():
    avail = {(g, sp): 900 for g in resolve.GROUP_SHARES for sp in resolve.SPLITS}
    avail[("truck", "calibration")], avail[("truck", "held_out")] = 10, 5
    take, short = resolve.allocate_audit(avail, resolve.GROUP_SHARES, 200, 140)
    assert (take[("truck", "calibration")], take[("truck", "held_out")]) == (10, 5)
    assert sum(take.values()) == 200 and short == {"truck": 65}
    assert all(take[k] <= avail[k] for k in take)
    others = take[("ev", "calibration")] + take[("other", "calibration")]
    assert others == 140 - 10  # the calibration remainder went to the others, in proportion (65 and 65 here)
    # a whole pool smaller than n: everything is taken
    tiny = {(g, sp): 3 for g in resolve.GROUP_SHARES for sp in resolve.SPLITS}
    take, _ = resolve.allocate_audit(tiny, resolve.GROUP_SHARES, 200, 140)
    assert take == tiny


def test_an_audit_by_family_group_has_the_shares_the_splits_and_disjoint_records():
    pool = _with_families()
    audit = resolve.stratified_audit(pool, gate_m=1000, family_col="family")
    assert len(audit) == 200 and audit["pair_key"].is_unique
    assert _by_group(audit) == {"truck": 80, "ev": 60, "other": 60}
    assert audit["split"].value_counts().to_dict() == {"calibration": 140, "held_out": 60}
    assert audit["relabel"].sum() == 20 and set(audit.loc[audit["relabel"], "split"]) == {"calibration"}
    assert audit.attrs["short"] == {}
    fam = audit.merge(pool[["pair_key", "family"]], on="pair_key")
    assert set(fam["family"].map(resolve.family_group)) == {"truck", "ev", "other"}
    assert (fam["family"].map(resolve.family_group) == fam["family_group"]).all()
    assert {"truck_stop", "truck_parking", "rest_area"} <= set(fam["family"])  # no truck family is left out
    for g, part in audit.groupby("family_group"):
        assert part.groupby("stratum").size().max() - part.groupby("stratum").size().min() <= 2  # fifths of the group
    recs = {sp: set() for sp in resolve.SPLITS}
    for k, sp in zip(audit["pair_key"], audit["split"]):
        recs[sp].update(k.split("|"))
    assert recs["calibration"].isdisjoint(recs["held_out"])


def test_the_audit_is_stable_for_a_seed_whatever_the_order_of_the_rows():
    pool = _with_families()
    a = resolve.stratified_audit(pool, gate_m=1000, family_col="family")
    assert a.equals(resolve.stratified_audit(pool.sample(frac=1, random_state=4), gate_m=1000, family_col="family"))
    assert set(a["pair_key"]) != set(
        resolve.stratified_audit(pool, gate_m=1000, family_col="family", seed=9)["pair_key"]
    )


def test_a_pool_short_of_truck_pairs_gives_them_all_and_the_rest_goes_to_the_others():
    pool = _with_families(truck_share=0.004)
    audit = resolve.stratified_audit(pool, gate_m=1000, family_col="family")
    groups = _by_group(audit)
    truck_in_pool = pool[(pool["d_m"] <= 1000) & pool["family"].isin(resolve.TRUCK_FAMILIES)]
    assert groups["truck"] < 80 and groups["truck"] <= len(truck_in_pool)
    assert len(audit) == 200 and audit.attrs["short"]["truck"] == 80 - groups["truck"]
    assert audit["split"].value_counts().to_dict() == {"calibration": 140, "held_out": 60}


def test_the_audit_holds_the_pairs_the_allocator_planned_when_one_split_is_short():
    # calibration pairs are scarce and held-out pairs plenty: held-out spares cannot make up calibration, so the queue
    # is smaller than min(n, pairs in the pool), and the plan the allocator returns says by how much
    pool = _with_families()
    cal = pool["pair_key"].map(lambda k: resolve.pair_split(k, 0.7) == "calibration")
    near_cal = cal & (pool["d_m"] <= 1000)
    keep = ~near_cal | (near_cal.cumsum() <= 100)
    pool = pool[keep]
    audit = resolve.stratified_audit(pool, gate_m=1000, family_col="family")
    plan = audit.attrs["take"]
    n_sides = int(pool.loc[pool["d_m"] <= 1000, "pair_key"].map(lambda k: resolve.pair_split(k, 0.7) is not None).sum())
    assert n_sides >= 200 and sum(plan.values()) < 200
    assert len(audit) == sum(plan.values())
    assert audit["split"].value_counts().to_dict() == {
        sp: sum(v for (g, s), v in plan.items() if s == sp) for sp in resolve.SPLITS
    }


def test_a_family_of_a_group_that_the_sample_leaves_out_is_topped_up():
    pool = _with_families(truck_share=0.02)
    plain = resolve.stratified_audit(pool, gate_m=1000, family_col="family", min_per_family=0)
    audit = resolve.stratified_audit(pool, gate_m=1000, family_col="family")
    fams = lambda a: set(a.merge(pool[["pair_key", "family"]], on="pair_key")["family"])  # noqa: E731
    assert fams(audit) >= fams(plain) and "rest_area" in fams(audit)
    assert len(audit) == 200 and _by_group(audit) == _by_group(plain)


# ---- the frozen queue -----------------------------------------------------------------------------------------------


def _queue(keys, group="truck"):
    return pd.DataFrame(
        {
            "pair_key": keys,
            "split": "calibration",
            "stratum": 1,
            "shown_round": 1,
            "relabel": False,
            "family_group": group,
        }
    )


def test_a_queue_with_no_label_is_the_new_queue():
    new, old = _queue(["1|2", "3|4"]), _queue(["5|6"])
    assert resolve.frozen_queue(new, old, []).equals(new)
    assert resolve.frozen_queue(new, None, set()).equals(new)


def test_a_queue_with_a_label_is_kept_as_it_is_even_when_a_rebuild_differs():
    new, old = _queue(["1|2", "3|4"], group="ev"), _queue(["5|6", "7|8"], group="other")
    kept = resolve.frozen_queue(new, old, {"5|6"})
    assert kept["pair_key"].tolist() == ["5|6", "7|8"] and list(kept.columns) == list(new.columns)
    assert kept["family_group"].tolist() == ["other", "other"]  # the existing rows, not the rebuilt ones


def test_a_labelled_pair_missing_from_the_queue_is_an_error_not_a_dropped_label():
    old = _queue(["5|6"])
    with pytest.raises(ValueError, match="not in audit_queue.*Fix"):
        resolve.frozen_queue(_queue(["1|2"]), old, {"5|6", "9|9"})
    with pytest.raises(ValueError, match="Fix"):
        resolve.frozen_queue(_queue(["1|2"]), None, {"5|6"})
    with pytest.raises(ValueError, match="1 labelled pairs.*Fix"):
        resolve.check_labels_in_queue(["5|6", "9|9"], ["5|6"])
    resolve.check_labels_in_queue(["5|6"], ["5|6", "7|8"])


def test_a_labelled_queue_without_the_family_group_says_to_add_it_or_start_a_new_round():
    old = _queue(["5|6"]).drop(columns="family_group")
    with pytest.raises(ValueError, match="family_group.*Fix: add.*or start a new round"):
        resolve.frozen_queue(_queue(["1|2"]), old, {"5|6"})
    assert resolve.frozen_queue(_queue(["1|2"]), old, set())["pair_key"].tolist() == ["1|2"]  # no label: rebuilt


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


def test_calibrated_says_what_to_do_when_there_is_no_match_or_no_precision():
    none = pd.DataFrame({"score": [0.1, 0.2, 0.3], "label": ["non_match"] * 3})
    with pytest.raises(ValueError, match="Fix: label more pairs"):
        resolve.calibrated(none, "score")
    low = pd.DataFrame({"score": [0.1, 0.9, 0.95, 0.99], "label": ["match", "non_match", "non_match", "non_match"]})
    with pytest.raises(ValueError, match="precision of 0.95.*Fix"):
        resolve.calibrated(low, "score")
    assert resolve.calibrated(_labelled(), "score") == resolve.thresholds(_labelled(), "score")


# ---- the shared pair score ----------------------------------------------------------------------------------------


def _with_product_functions(spark):
    """Stand-ins for the three product functions the score query calls, so its arithmetic runs on a local Spark."""
    import math

    from pyspark.sql import types as T

    def point(lon, lat, srid):
        return (lon, lat)

    def dist(a, b):  # haversine, metres
        r = 6371008.8
        p1, p2 = math.radians(a[1]), math.radians(b[1])
        h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(b[0] - a[0]) / 2) ** 2
        return 2 * r * math.asin(math.sqrt(h))

    def cosine(u, v):
        dot = sum(x * y for x, y in zip(u, v))
        return dot / (math.sqrt(sum(x * x for x in u)) * math.sqrt(sum(y * y for y in v)))

    pt = T.StructType([T.StructField("lon", T.DoubleType()), T.StructField("lat", T.DoubleType())])
    spark.udf.register("st_point", point, pt)
    spark.udf.register("st_distancesphere", dist, T.DoubleType())
    spark.udf.register("vector_cosine_similarity", cosine, T.DoubleType())


def _std(spark, rows):
    cols = (
        "poi_id long, provider string, category_family string, name_norm string, brand_norm string, "
        "house_number string, lon double, lat double, emb array<float>"
    )
    spark.createDataFrame(rows, cols).createOrReplaceTempView("poi_std_t")


def test_the_weights_of_both_rules_sum_to_one_and_the_second_leaves_the_embedding_out():
    assert all(abs(sum(w.values()) - 1) < 1e-9 for w in resolve.RULES.values())
    assert resolve.W_NO_EMB["cos"] == 0.0 and resolve.W_FULL["cos"] > 0


def test_a_pair_with_everything_the_same_scores_one_and_a_far_pair_scores_only_what_text_gives(spark):
    _with_product_functions(spark)
    e = [1.0, 0.0]
    _std(
        spark,
        [
            (1, "overture", "fuel", "pilot travel center", "pilot", "100", -87.60, 41.90, e),
            (2, "atp", "fuel", "pilot travel center", "pilot", "100", -87.60, 41.90, e),
            (3, "osm", "fuel", "shell", "shell", None, -86.60, 41.90, [0.0, 1.0]),
        ],
    )
    spark.createDataFrame([(1, 2), (1, 3)], "a_id long, b_id long").createOrReplaceTempView("pairs_t")
    rows = {r["pair_key"]: r for r in spark.sql(resolve.score_pairs_sql("pairs_t", "poi_std_t")).collect()}
    same, far = rows["1|2"], rows["1|3"]
    assert same["score"] == pytest.approx(1.0) and same["score_no_emb"] == pytest.approx(1.0)
    assert same["family"] == "fuel" and same["family_group"] == "other" and same["d_m"] == pytest.approx(0, abs=1e-6)
    # 80 km apart: no distance credit; the embeddings are orthogonal (cos 0); brand and house differ
    assert far["d_m"] > 70000 and far["cos_sim"] == pytest.approx(0.0)
    assert far["score"] == pytest.approx(resolve.W_FULL["name"] * far["name_sim"])
    assert far["score_no_emb"] == pytest.approx(resolve.W_NO_EMB["name"] * far["name_sim"])


def test_a_pair_halfway_across_the_distance_scale_gets_half_the_distance_weight(spark):
    _with_product_functions(spark)
    _std(
        spark,
        [
            (1, "overture", "ev_charging", None, None, None, -87.6000, 41.9000, [1.0, 0.0]),
            (2, "afdc", "ev_charging", None, None, None, -87.6000, 41.9 + 250 / 111195.0, [1.0, 0.0]),
        ],
    )
    spark.createDataFrame([(1, 2)], "a_id long, b_id long").createOrReplaceTempView("pairs_t")
    r = spark.sql(resolve.score_pairs_sql("pairs_t", "poi_std_t")).first()
    assert r["d_m"] == pytest.approx(250, abs=1) and r["name_sim"] == 0.0 and r["family_group"] == "ev"
    assert r["score"] == pytest.approx(resolve.W_FULL["cos"] * 1.0 + resolve.W_FULL["prox"] * 0.5, abs=2e-3)


def test_the_exhaustive_pair_query_joins_neighbouring_cells_within_the_distance():
    sql = resolve.exhaustive_pairs_sql(3000)
    assert "h3_kring(h3_toparent(h3_r9, 6), 1)" in sql and "<= 3000" in sql and "a.provider < b.provider" in sql
    assert "a.category_family = b.category_family" in sql


def test_silver_to_labelled_keeps_matches_cuts_non_matches_and_drops_split_pairs():
    ids = list(range(1, 60))
    same = [(a, b) for a in ids for b in ids if a < b and resolve.pair_split(f"{a}|{b}") is not None][:40]
    keys = [f"{a}|{b}" for a, b in same]
    labels = ["match"] * 4 + ["non_match"] * 36
    silver = pd.DataFrame({"pair_key": keys, "label": labels, "silver_key": ["k"] * 40})
    split_key = next(f"{a}|{b}" for a in ids for b in ids if a < b and resolve.pair_split(f"{a}|{b}") is None)
    silver = pd.concat([silver, pd.DataFrame({"pair_key": [split_key], "label": ["match"], "silver_key": ["k"]})])
    scores = pd.DataFrame(
        {"pair_key": list(silver["pair_key"]), "a_id": 1, "score": 0.5, "score_no_emb": 0.5, "family_group": "other"}
    )
    out = resolve.silver_to_labelled(silver, scores, neg_per_pos=2)
    assert split_key not in set(out["pair_key"])
    assert (out["label"] == "match").sum() == 4 and (out["label"] == "non_match").sum() == 8
    assert set(out["split"]) <= {"calibration", "held_out"} and "score" in out.columns
    again = resolve.silver_to_labelled(silver, scores, neg_per_pos=2)
    assert sorted(out["pair_key"]) == sorted(again["pair_key"])


def test_silver_to_labelled_is_the_logic_part_two_used_before_it_called_the_module():
    """Part 2 once held this code inline; the module must give the same pairs, splits and order for the same inputs."""
    ids = list(range(1, 80))
    keys = [f"{a}|{b}" for a in ids for b in ids if a < b and (a * 7 + b) % 13 == 0][:300]
    silver = pd.DataFrame(
        {
            "pair_key": keys,
            "label": ["match" if i % 9 == 0 else "non_match" for i in range(len(keys))],
            "silver_key": "k",
        }
    )
    scores = pd.DataFrame(
        {
            "pair_key": keys,
            "a_id": [int(k.split("|")[0]) for k in keys],
            "score": 0.5,
            "score_no_emb": 0.4,
            "family_group": "other",
        }
    )
    n_cal, n_audit, neg_per_pos = 140, 200, 3
    # the inline version, verbatim
    s = silver.copy()
    s["split"] = s["pair_key"].map(lambda k: resolve.pair_split(k, n_cal / n_audit))
    s = s[s["split"].notna()].assign(h=lambda d: d["pair_key"].map(lambda k: resolve._hash(resolve.SEED, k)))
    pos = s[s["label"] == "match"]
    neg = s[s["label"] == "non_match"].sort_values("h").head(neg_per_pos * max(len(pos), 1))
    inline = pd.concat([pos, neg]).merge(scores, on="pair_key")
    got = resolve.silver_to_labelled(silver, scores, cal_share=n_cal / n_audit, neg_per_pos=neg_per_pos)
    assert len(got) > 20 and (got["label"] == "match").sum() > 3
    pd.testing.assert_frame_equal(got.reset_index(drop=True), inline.reset_index(drop=True))


def test_the_exact_search_of_one_record_breaks_ties_the_way_the_batch_search_does():
    sql = " ".join(resolve.exact_query_sql(42, 3000, k=10).split())
    # the batch search orders by score, distance and the other record's id; one at a time must give the same ten
    assert "ORDER BY score DESC, d_m, CASE WHEN a_id = 42 THEN b_id ELSE a_id END LIMIT 10" in sql
    assert "<= 3000" in sql and "FROM poi_serve WHERE poi_id = 42" in sql


# ---- the road veto -----------------------------------------------------------------------------------------------


def test_road_segments_keep_public_roads_on_the_ground():
    sql = resolve.road_segments_sql("raw")
    for c in ("motorway", "trunk", "primary", "secondary", "tertiary", "unclassified", "residential"):
        assert f"'{c}'" in sql
    for c in ("service", "driveway", "parking_aisle", "track", "footway", "path", "cycleway"):
        assert f"'{c}'" not in sql
    assert "subtype = 'road'" in sql
    # a segment with no level rules has a NULL array: it is on the ground, so the test must not turn NULL into "left out"
    assert "NOT coalesce(exists(level_rules" in sql


def test_pair_lines_use_the_lot_outlines_only_when_both_records_have_apart_lots():
    sql = resolve.pair_lines_sql("p", "l", "s")
    assert "'points'" in sql and "'lots'" in sql and "'same_lot'" in sql
    assert "st_closestpoint" in sql and "st_makeline" in sql
    assert "a_lot IS NULL OR b_lot IS NULL" in sql


def test_road_cross_covers_lines_and_roads_with_h3_then_intersects():
    sql = resolve.road_cross_sql("lines", "roads", res=10)
    assert sql.count("h3_try_coverash3") == 2 and "st_intersects" in sql
    assert "cross_margin_m" in sql and "n_roads" in sql and "cross_class" in sql
    # every pair of the lines comes back, crossed or not
    assert "FROM lines l LEFT JOIN agg" in sql


def test_roads_near_keeps_the_roads_that_share_a_cell_with_a_line():
    sql = resolve.roads_near_sql("roads_all", "pair_lines", res=10)
    assert "JOIN pc ON pc.cell = rc.cell" in sql and "FROM roads_all r JOIN hit" in sql


def _cross(rows):
    return pd.DataFrame(rows, columns=["label", "cross_margin_m", "basis"])


def test_a_road_counts_only_beyond_the_margin_of_both_end_points():
    x = _cross([("match", None, "points"), ("match", 10.0, "points"), ("match", 25.0, "points"), ("non_match", 150.0, "points")])
    got = resolve.crossed(x, margin_m=20.0, lot_margin_m=2.0).tolist()
    assert got == [False, False, True, True]   # no road never crosses; a road at 10 m is the street of a point placed on it


def test_lot_pairs_use_their_own_smaller_margin():
    x = _cross([("match", 5.0, "lots"), ("match", 5.0, "points"), ("match", 1.0, "lots")])
    assert resolve.crossed(x, margin_m=20.0, lot_margin_m=2.0).tolist() == [True, False, False]


def test_the_sql_and_the_frame_agree_on_what_crossed_means():
    sql = resolve.crossed_sql(15.0, 3.0, alias="x")
    assert "x.cross_margin_m > CASE WHEN x.basis = 'lots' THEN 3.0 ELSE 15.0 END" in sql and sql.startswith("coalesce(")


def test_the_sweep_counts_false_vetoes_and_caught_non_matches_for_each_margin():
    x = _cross([("match", 12.0, "points"), ("match", 40.0, "points"), ("match", None, "points"), ("non_match", 30.0, "points"),
                ("non_match", 200.0, "points"), ("non_match", None, "points"), ("unsure", 500.0, "points")])
    s = resolve.veto_sweep(x, [10, 20, 50]).set_index("margin_m")
    assert s.loc[10.0, "false_vetoes"] == 2 and s.loc[20.0, "false_vetoes"] == 1 and s.loc[50.0, "false_vetoes"] == 0
    assert s.loc[10.0, "caught"] == 2 and s.loc[50.0, "caught"] == 1
    assert (s["matches"] == 3).all() and (s["non_matches"] == 3).all()   # the unsure label is in neither count


def test_the_labeller_queue_never_carries_the_road_flag():
    from chicago import label_queue

    assert "cross" not in label_queue.QUEUE_SQL.lower() and "road" not in label_queue.QUEUE_SQL.lower()


def test_the_queue_fingerprint_ignores_row_order_and_sees_any_change():
    q = pd.DataFrame({"pair_key": ["b|c", "a|b"], "split": ["held_out", "calibration"], "stratum": [1, 2], "shown_round": [1, 1],
                      "relabel": [False, True], "family_group": ["truck", "ev"]})
    fp = resolve.queue_fingerprint(q)
    assert fp == resolve.queue_fingerprint(q.iloc[::-1].reset_index(drop=True))
    assert fp != resolve.queue_fingerprint(q.assign(split=["calibration", "calibration"]))
    assert len(fp) == 64


# ---- links, entities and their guards ------------------------------------------------------------------------------

LAT_M = 1 / 111195.0   # degrees of latitude in one metre


def _guard_input(rows, coords):
    """`rows`: (a, b, a_provider, b_provider, score, strong). `coords`: id -> metres north of the origin."""
    links = pd.DataFrame(rows, columns=["a_id", "b_id", "a_provider", "b_provider", "score", "strong"])
    links["pair_key"] = links["a_id"].astype(str) + "|" + links["b_id"].astype(str)
    links["d_m"] = [abs(coords[b] - coords[a]) for a, b in zip(links["a_id"], links["b_id"])]
    xy = pd.DataFrame({"lon": 0.0, "lat": [coords[i] * LAT_M for i in sorted(coords)]}, index=sorted(coords))
    return links, xy


def test_a_chain_of_links_longer_than_the_span_is_cut_at_its_weakest_link_on_the_path():
    # 1 - 2 - 3 are 600 m apart each: 1 and 3 are 1,200 m apart. The link 2-3 is the weaker one.
    links, xy = _guard_input([(1, 2, "osm", "overture", 0.9, True), (2, 3, "overture", "atp", 0.6, True)], {1: 0, 2: 600, 3: 1200})
    kept, rep = resolve.guard_links(links, xy, span_m=1000.0)
    assert kept["pair_key"].tolist() == ["1|2"]
    assert rep["components"] == 1 and rep["split"] == 1 and rep["span_cuts"] == 1 and rep["components_after"] == 1


def test_a_leaf_that_is_not_on_the_path_of_the_span_is_kept():
    # 1 and 3 are too far apart; 4 hangs off 2 with the weakest link of all, but is not on the path from 1 to 3
    links, xy = _guard_input([(1, 2, "osm", "overture", 0.9, True), (2, 3, "overture", "atp", 0.8, True), (2, 4, "overture", "afdc", 0.3, True)],
                             {1: 0, 2: 600, 3: 1200, 4: 610})
    kept, _ = resolve.guard_links(links, xy, span_m=1000.0)
    assert set(kept["pair_key"]) == {"1|2", "2|4"}   # the path 1-2-3 is cut at 2-3 (0.8), the leaf stays


def test_a_link_between_two_records_farther_than_the_span_is_cut():
    links, xy = _guard_input([(1, 2, "osm", "overture", 0.95, True)], {1: 0, 2: 1500})
    kept, rep = resolve.guard_links(links, xy, span_m=1000.0)
    assert kept.empty and rep["span_cuts"] == 1 and rep["components_after"] == 0


def test_two_records_of_one_provider_stay_when_every_link_between_them_is_strong():
    links, xy = _guard_input([(1, 3, "osm", "overture", 0.9, True), (2, 3, "osm", "overture", 0.7, True)], {1: 0, 2: 20, 3: 10})
    kept, rep = resolve.guard_links(links, xy)
    assert len(kept) == 2 and rep["provider_cuts"] == 0


def test_a_weak_link_that_would_put_a_provider_twice_in_an_entity_is_cut_and_the_stronger_one_stays():
    links, xy = _guard_input([(1, 3, "osm", "overture", 0.9, True), (2, 3, "osm", "overture", 0.4, False)], {1: 0, 2: 20, 3: 10})
    kept, rep = resolve.guard_links(links, xy)
    assert kept["pair_key"].tolist() == ["1|3"] and rep["provider_cuts"] == 1


def test_the_guard_changes_nothing_for_links_that_are_already_one_place_each():
    links, xy = _guard_input([(1, 2, "osm", "overture", 0.9, True), (3, 4, "osm", "atp", 0.8, True)], {1: 0, 2: 40, 3: 5000, 4: 5030})
    kept, rep = resolve.guard_links(links, xy)
    assert len(kept) == 2 and rep == {"components": 2, "split": 0, "span_cuts": 0, "provider_cuts": 0, "components_after": 2}


def test_the_guard_of_no_links_is_empty():
    links, xy = _guard_input([], {})
    kept, rep = resolve.guard_links(links, xy)
    assert kept.empty and rep["components"] == 0


def test_entity_stats_count_entities_multi_provider_entities_and_the_largest_for_each_family():
    ent = pd.DataFrame({"poi_id": [1, 2, 3, 4, 5], "entity_id": [1, 1, 3, 4, 4]})
    std = pd.DataFrame({"poi_id": [1, 2, 3, 4, 5], "provider": ["osm", "overture", "osm", "osm", "osm"], "category_family": ["fuel"] * 3 + ["car_parking"] * 2})
    got = resolve.entity_stats(ent, std).set_index("category_family")
    assert got.loc["fuel", "entities"] == 2 and got.loc["fuel", "multi_provider"] == 1 and got.loc["fuel", "largest"] == 2
    assert got.loc["car_parking", "entities"] == 1 and got.loc["car_parking", "multi_provider"] == 0 and got.loc["car_parking", "records"] == 2


# ---- the label freeze, intervals and the road cells ----------------------------------------------------------------


def test_the_queue_freezes_on_the_files_and_the_table_together():
    assert resolve.freeze_keys({"a|b"}, {"c|d"}) == {"a|b", "c|d"}
    assert resolve.freeze_keys(set(), set()) == set()
    assert resolve.freeze_keys({"a|b"}, set()) == {"a|b"}


def test_a_table_with_labels_and_an_empty_folder_stops_the_run_before_the_queue_is_drawn():
    with pytest.raises(ValueError, match="labels folder holds none"):
        resolve.freeze_keys(set(), {"a|b", "c|d"})


def test_wilson_interval_of_all_links_right_is_not_one_to_one():
    lo, hi = resolve.wilson_interval(19, 19)
    assert 0.80 < lo < 0.86 and hi == pytest.approx(1.0)
    lo, hi = resolve.wilson_interval(10, 20)
    assert lo < 0.5 < hi
    assert all(np.isnan(x) for x in resolve.wilson_interval(0, 0))


def test_rule_difference_counts_the_pairs_two_rules_disagree_on_by_label():
    held = pd.DataFrame({"label": ["match", "non_match", "match", "non_match"], "a": [True, True, False, False], "b": [True, False, False, True]})
    assert resolve.rule_difference(held, "a", "b") == (2, 0, 2)
    assert resolve.rule_difference(held, "a", "a") == (0, 0, 0)


def test_the_roads_kept_for_the_test_include_the_neighbour_ring_of_the_line_cells():
    sql = resolve.roads_near_sql("roads_all", "pair_lines")
    assert "h3_kring(cell, 1)" in sql and "JOIN pc ON pc.cell = rc.cell" in sql
    assert "h3_kring(cell, 1)" in resolve.road_cross_sql("l", "r")


def test_a_short_road_in_a_cell_next_to_a_line_cell_is_recovered_with_the_ring():
    h3 = pytest.importorskip("h3")
    res = resolve.ROAD_CELL_RES
    line = [h3.latlng_to_cell(41.9, -87.6, res), h3.latlng_to_cell(41.9 + 0.0009, -87.6, res)]       # about 100 m long
    near = h3.grid_ring(line[0], 1)[0]                                                                  # a road that lies one cell beside the line's first cell
    line_cells = set(line)
    ring = {c for cell in line_cells for c in h3.grid_disk(cell, 1)}
    assert near not in line_cells            # without the ring the road shares no cell with the line
    assert near in ring                      # with it the road is kept
