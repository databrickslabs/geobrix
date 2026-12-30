"""Brute-force resolution helpers: the audit sample, thresholds from labels, mutual best, anchor star, silver labels.

The baseline of the series scores every candidate pair of records from two providers, decides with two thresholds
calibrated on labelled pairs, and measures itself on labelled pairs it never tuned on.

* `stratified_audit` picks the pairs the user labels: the same number from each fifth of the score range, a calibration
  part and a held-out part, chosen by a seeded hash so a re-run gives the same pairs.
* `thresholds` gives the score above which a pair is a match (`t_hi`) and the score below which it is not (`t_lo`).
* `mutual_best_sql`, `anchor_star` and `entity_ids` turn scored pairs into links and entities.
* `silver_labels_sql` labels pairs from deterministic keys when the user has not labelled enough yet.
* `bootstrap_prf` gives precision, recall and F1 with a cluster bootstrap interval.
"""

import hashlib
import math

import numpy as np
import pandas as pd

SEED = 20261229
POSITIVE = "match"
NEGATIVE = "non_match"
# A pair of records farther apart than this is outside the spatial gate of the silver labels, and its label is a
# non-match; the keys that make a match must hold inside twice this distance.
SILVER_GATE_M = 1000.0


def _hash(seed, key):
    """A 60-bit number from the seed and the key: the same for every run, independent of row order."""
    return int(hashlib.sha256(f"{seed}:{key}".encode()).hexdigest()[:15], 16)


def record_split(record_id, frac=0.7, seed=SEED):
    """`calibration` for about `frac` of the records and `held_out` for the rest, by a seeded hash of the id.

    Splitting by record, not by pair, keeps a record out of both sets: a pair is only drawn when both of its records
    fall on the same side, so no held-out pair shares a record with a calibration pair.
    """
    return "calibration" if _hash(seed, f"record:{record_id}") % 1000 < int(frac * 1000) else "held_out"


def pair_split(pair_key, frac=0.7, seed=SEED):
    """The split of a pair `a_id|b_id`: the split both records share, or None when they fall on different sides."""
    if "|" not in str(pair_key):
        raise ValueError(
            f"pair key {pair_key!r} is not 'a_id|b_id'. Fix: build pair keys with concat(a_id, '|', b_id)."
        )
    a, b = str(pair_key).split("|", 1)
    sa, sb = record_split(a, frac, seed), record_split(b, frac, seed)
    return sa if sa == sb else None


def stratified_audit(
    scores_pdf,
    n=200,
    n_cal=140,
    seed=SEED,
    n_relabel=20,
    score_col="score",
    key_col="pair_key",
    d_col="d_m",
    gate_m=None,
    family_col=None,
    min_per_family=0,
):
    """The pairs to label: `n` pairs, the same number from each fifth of the scores, in two splits.

    `scores_pdf` has one row per candidate pair: `key_col` (`a_id|b_id`) and `score_col`, and `d_col`, the distance of
    the pair in metres, when `gate_m` is given. With `gate_m` only the pairs at most that far apart are in the pool:
    the candidates of a blocking rule that pairs every record with its nearest neighbours are mostly pairs tens or
    hundreds of kilometres apart, which nobody needs to label.

    Each pair belongs to a split by its records (`pair_split`): both records on the calibration side, both on the
    held-out side, or neither (the pair is not in the pool). The pool is ordered by score (ties by a hash of the key
    and the seed) and cut into five strata of equal size. In each stratum the `n_cal / 5` calibration pairs and the
    `(n - n_cal) / 5` held-out pairs with the smallest hash are the sample. `n_relabel` pairs of the calibration part
    (the same number from each stratum) are marked to be shown again later, to measure how often the labeller agrees
    with themselves.

    With `family_col` and `min_per_family`, a family of the pool that the sample holds fewer than `min_per_family`
    times is topped up: pairs of that family (smallest hash first, spread over the strata and the two splits) take
    the place of pairs of the family with the most pairs in the same stratum and split, so the sizes of the strata,
    of the splits and of the re-label part do not change. Thin families stay in the queue; the sample is otherwise
    uniform over the pool.

    Returns `pair_key`, `score`, `stratum` (1 is the lowest scores), `split` (`calibration` or `held_out`), `relabel`.
    """
    if n % 5 or n_cal % 5 or n_relabel % 5:
        raise ValueError(f"n={n}, n_cal={n_cal} and n_relabel={n_relabel} must each be a multiple of 5 (five strata).")
    per, per_cal, per_re = n // 5, n_cal // 5, n_relabel // 5
    if per_re > per_cal or per_cal > per:
        raise ValueError("need n_relabel <= n_cal <= n.")
    df = pd.DataFrame({"pair_key": scores_pdf[key_col].to_numpy(), "score": scores_pdf[score_col].to_numpy()})
    if family_col is not None:
        df["family"] = scores_pdf[family_col].to_numpy()
    if gate_m is not None:
        if d_col not in scores_pdf.columns:
            raise ValueError(
                f"`gate_m` needs the distance column {d_col!r} in the scores. Fix: pass d_col or add the column."
            )
        df = df[(scores_pdf[d_col].to_numpy() <= gate_m)].reset_index(drop=True)
    if len(df) < n * 5 or df["pair_key"].duplicated().any():
        raise ValueError(
            f"{len(df)} candidate pairs{'' if gate_m is None else f' within {gate_m:g} m'}: the audit needs at least "
            f"{n * 5} distinct pairs so each of the five strata has more than {per} to choose from. "
            f"Fix: block more widely, widen the gate or lower n."
        )
    df["h"] = [_hash(seed, k) for k in df["pair_key"]]
    df["split"] = [pair_split(k, n_cal / n, seed) for k in df["pair_key"]]
    df = df[df["split"].notna()]
    df = df.sort_values(["score", "h"], kind="mergesort").reset_index(drop=True)
    df["stratum"] = (np.arange(len(df)) * 5 // len(df)) + 1
    picked = []
    for st, g in df.groupby("stratum"):
        cal = g[g["split"] == "calibration"].sort_values("h").head(per_cal).reset_index(drop=True)
        held = g[g["split"] == "held_out"].sort_values("h").head(per - per_cal).reset_index(drop=True)
        if len(cal) < per_cal or len(held) < per - per_cal:
            raise ValueError(
                f"stratum {st} has {len(cal)} calibration and {len(held)} held-out pairs, and needs {per_cal} and "
                f"{per - per_cal}. Fix: block more widely, widen the gate or lower n."
            )
        cal["relabel"] = np.arange(len(cal)) < per_re
        held["relabel"] = False
        picked += [cal, held]
    out = pd.concat(picked, ignore_index=True)
    if family_col is not None and min_per_family:
        out = _top_up_families(out, df, min_per_family)
    return out[["pair_key", "score", "stratum", "split", "relabel"]].sort_values("pair_key").reset_index(drop=True)


def _top_up_families(out, pool, min_per_family):
    """Swap pairs of the biggest family for pairs of each family that `out` holds fewer than `min_per_family` times."""
    out = out.copy()
    slots = [(st, sp) for st in (5, 4, 3, 2, 1) for sp in ("calibration", "held_out")]
    for fam in sorted(pool["family"].unique()):
        have = int((out["family"] == fam).sum())
        free = pool[(pool["family"] == fam) & ~pool["pair_key"].isin(out["pair_key"])]
        for i in range(max(0, min(min_per_family, int((pool["family"] == fam).sum())) - have)):
            r = (i * 2) % len(slots)
            for st, sp in slots[r:] + slots[:r]:
                cand = free[(free["stratum"] == st) & (free["split"] == sp)].sort_values("h")
                cell = out[(out["stratum"] == st) & (out["split"] == sp)]
                counts = cell["family"].value_counts()
                if cand.empty or counts.empty or counts.index[0] == fam or counts.iloc[0] <= min_per_family:
                    continue
                victim = cell[cell["family"] == counts.index[0]].sort_values("h").index[-1]
                new = cand.iloc[0]
                for col in ("pair_key", "score", "family", "h"):
                    out.loc[victim, col] = new[col]
                free = free[free["pair_key"] != new["pair_key"]]
                break
    return out


def check_labels_in_queue(label_keys, queue_keys):
    """Stop with a `Fix:` message when a labelled pair is not in the audit queue; never drop a label silently."""
    missing = sorted(set(label_keys) - set(queue_keys))
    if missing:
        raise ValueError(
            f"{len(missing)} labelled pairs are not in audit_queue (first: {missing[0]}), "
            f"and their labels would be dropped. "
            f"Fix: restore the audit_queue rows the labels were made for (the queue is frozen once labels exist), "
            f"or move the labels files out of the labels folder to start over."
        )


def frozen_queue(new_queue, existing_queue, label_keys):
    """The queue to use: `new_queue`, unless a label exists, then `existing_queue` as it is.

    A queue is frozen as soon as any pair has a label: a re-run keeps its rows (a rebuilt queue could differ and the
    labels would no longer match). `existing_queue` is the audit_queue table as a DataFrame, or None. A labelled pair
    that the existing queue does not hold is an error with a `Fix:` message.
    """
    label_keys = set(label_keys)
    if not label_keys:
        return new_queue
    if existing_queue is None:
        check_labels_in_queue(label_keys, [])
    check_labels_in_queue(label_keys, existing_queue["pair_key"])
    return existing_queue[list(new_queue.columns)].reset_index(drop=True)


def thresholds(labelled_pdf, score_col, p_hi=0.95, r_lo=0.05, label_col="label"):
    """`(t_hi, t_lo)` from labelled pairs (rows with a label of `match` or `non_match`; `unsure` is ignored).

    `t_hi` is the lowest score at which the pairs scoring at least that much are matches in at least `p_hi` of the
    cases (precision); `inf` when no score reaches it. `t_lo` is the highest score at which the pairs scoring at most
    that much are matches in at most `r_lo` of the cases; `-inf` when no score does. A pair with a score from `t_lo`
    up to `t_hi` is in the grey zone. `t_lo` never exceeds `t_hi`.
    """
    d = labelled_pdf[labelled_pdf[label_col].isin([POSITIVE, NEGATIVE])]
    s = d[score_col].to_numpy(dtype=float)
    m = (d[label_col] == POSITIVE).to_numpy()
    values = np.unique(s)
    t_hi, t_lo = math.inf, -math.inf
    for v in values:  # lowest first
        sel = s >= v
        if m[sel].mean() >= p_hi:
            t_hi = float(v)
            break
    for v in values[::-1]:  # highest first
        sel = s <= v
        if m[sel].mean() <= r_lo:
            t_lo = float(v)
            break
    return t_hi, min(t_lo, t_hi)


def calibrated(labelled_pdf, score_col, p_hi=0.95, r_lo=0.05, label_col="label"):
    """`thresholds` for the calibration pairs, or a ValueError that says what to do when they cannot calibrate.

    Without a match among the labelled pairs, or when no score reaches a precision of `p_hi`, there is no `t_hi` and
    nothing can be linked.
    """
    d = labelled_pdf[labelled_pdf[label_col].isin([POSITIVE, NEGATIVE])]
    n_match = int((d[label_col] == POSITIVE).sum())
    if n_match == 0:
        raise ValueError(
            f"none of the {len(d)} calibration pairs is a match, so there is no score to calibrate on. "
            f"Fix: label more pairs, and check that the audit queue holds pairs close enough to be matches."
        )
    t_hi, t_lo = thresholds(d, score_col, p_hi=p_hi, r_lo=r_lo, label_col=label_col)
    if not math.isfinite(t_hi):
        raise ValueError(
            f"no score reaches a precision of {p_hi} among the {len(d)} calibration pairs ({n_match} matches). "
            f"Fix: label more pairs, or lower p_hi."
        )
    return t_hi, t_lo


def mutual_best_sql(table, score_col):
    """SQL for the pairs of `table` that are each other's best match within their provider pair.

    `table` has one row per candidate pair with `a_id`, `b_id`, `a_provider`, `b_provider`, `d_m` and the score. A pair
    stays when `b` is the best-scoring record of its provider for `a`, and `a` is the best-scoring record of its
    provider for `b`. A tie goes to the nearer record, then to the smaller id, so the answer is the same on every run.
    """
    return (
        f"WITH r AS (SELECT *, "
        f"row_number() OVER (PARTITION BY a_id, b_provider ORDER BY {score_col} DESC, d_m ASC, b_id ASC) AS rk_a, "
        f"row_number() OVER (PARTITION BY b_id, a_provider ORDER BY {score_col} DESC, d_m ASC, a_id ASC) AS rk_b "
        f"FROM {table}) "
        f"SELECT * EXCEPT (rk_a, rk_b) FROM r WHERE rk_a = 1 AND rk_b = 1"
    )


def anchor_star(links_pdf, anchors):
    """Each linked record attached to one anchor: `anchor_id`, `record_id`, `score`.

    `links_pdf` has `a_id`, `b_id` and `score`; `anchors` is a collection of record ids (AFDC records for charging,
    NTAD records for public truck parking). A link between an anchor and another record attaches the record to the
    anchor. A record linked to two anchors goes to the one with the better score (the smaller anchor id on a tie), so
    no record has two anchors. A link between two anchors, or between two records that are not anchors, is not used.
    """
    anchors = set(anchors)
    rows = []
    for a, b, s in zip(links_pdf["a_id"], links_pdf["b_id"], links_pdf["score"]):
        if a in anchors and b not in anchors:
            rows.append((a, b, s))
        elif b in anchors and a not in anchors:
            rows.append((b, a, s))
    out = pd.DataFrame(rows, columns=["anchor_id", "record_id", "score"])
    if out.empty:
        return out
    out = out.sort_values(["record_id", "score", "anchor_id"], ascending=[True, False, True], kind="mergesort")
    return out.drop_duplicates("record_id").reset_index(drop=True)


def entity_ids(poi_ids, links_pdf, anchors):
    """An entity for every record: `poi_id`, `entity_id`, `entity_size`, `has_anchor`.

    Linked records form one entity. An entity with an anchor takes the anchor's id; one without takes its smallest id.
    Two anchors never share an entity: when links would join them, each record goes to the one anchor `anchor_star`
    gives it, and a record with none stays alone.
    """
    anchors = set(anchors)
    ids = list(dict.fromkeys(int(i) for i in poi_ids))
    parent = {i: i for i in ids}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for a, b in zip(links_pdf["a_id"], links_pdf["b_id"]):
        if a in anchors and b in anchors:
            continue
        ra, rb = find(int(a)), find(int(b))
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)
    comps = {}
    for i in ids:
        comps.setdefault(find(i), []).append(i)
    star = anchor_star(links_pdf, anchors)
    attached = dict(zip(star["record_id"], star["anchor_id"]))
    entity = {}
    for members in comps.values():
        found = [m for m in members if m in anchors]
        if len(found) <= 1:
            eid = found[0] if found else min(members)
            for m in members:
                entity[m] = eid
        else:  # two anchors in one component: split by the star
            for m in members:
                entity[m] = m if m in anchors else attached.get(m, m)
    out = pd.DataFrame({"poi_id": ids, "entity_id": [entity[i] for i in ids]})
    out["entity_size"] = out.groupby("entity_id")["poi_id"].transform("size")
    members_anchor = out["poi_id"].isin(anchors)
    has = out.assign(a=members_anchor).groupby("entity_id")["a"].transform("any")
    out["has_anchor"] = has.astype(bool)
    return out


def bootstrap_prf(y_true, y_pred, groups, n=1000, seed=0):
    """Precision, recall and F1 of `y_pred` against `y_true`, with 95% intervals from a cluster bootstrap.

    Each of the `n` resamples draws whole groups (pairs of one site share records, so they are not independent) with
    replacement. A measure with no denominator is 0.0. Returns a dict: `precision`, `recall`, `f1`, each with `_lo`
    and `_hi`, plus `n` (pairs), `n_groups` and `n_boot`. The same seed gives the same numbers.
    """
    y_true = np.asarray(y_true).astype(bool)
    y_pred = np.asarray(y_pred).astype(bool)
    codes, uniq = pd.factorize(np.asarray(groups))
    k = len(uniq)
    tp = np.bincount(codes, weights=(y_true & y_pred), minlength=k)
    fp = np.bincount(codes, weights=(~y_true & y_pred), minlength=k)
    fn = np.bincount(codes, weights=(y_true & ~y_pred), minlength=k)

    def prf(tp_, fp_, fn_):
        p = tp_ / (tp_ + fp_) if tp_ + fp_ else 0.0
        r = tp_ / (tp_ + fn_) if tp_ + fn_ else 0.0
        return p, r, (2 * p * r / (p + r) if p + r else 0.0)

    point = prf(tp.sum(), fp.sum(), fn.sum())
    rng = np.random.default_rng(seed)
    draws = np.array([prf(tp[i].sum(), fp[i].sum(), fn[i].sum()) for i in rng.integers(0, k, size=(n, k))])
    out = {"n": int(len(y_true)), "n_groups": int(k), "n_boot": int(n)}
    for j, name in enumerate(("precision", "recall", "f1")):
        lo, hi = np.percentile(draws[:, j], [2.5, 97.5])
        out[name], out[f"{name}_lo"], out[f"{name}_hi"] = float(point[j]), float(lo), float(hi)
    return out


def silver_labels_sql(cat, sch):
    """SQL for labels from deterministic keys on the pairs of `pair_scores_bf`: `pair_key`, `label`, `silver_key`.

    Matches (an Overture place and an All the Places store, within twice the gate):
    * `overture_sources`: the Overture place lists the store among its `sources` (dataset AllThePlaces, the store's
      feature id);
    * `store_page`: the two give the same store page, a website with a path (not a chain's home page);
    * `store_number`: the two names start with the same word and carry the same store number (`#352` in the Overture
      name or `/locations/352` in its website, against the store's `ref`).

    Non-matches: a pair outside the spatial gate (`SILVER_GATE_M` metres), or two records near each other whose brands
    are both known and differ. A pair with no key and neither reason has no silver label.
    """
    gate = int(SILVER_GATE_M)
    t = f"{cat}.{sch}"
    return f"""
WITH p AS (
    SELECT s.pair_key, s.d_m, a.provider AS a_prov, b.provider AS b_prov,
           a.provider_id AS a_pid, b.provider_id AS b_pid,
           a.brand_norm AS a_brand, b.brand_norm AS b_brand,
           split(a.name_norm, ' ')[0] AS a_word, split(b.name_norm, ' ')[0] AS b_word
    FROM {t}.pair_scores_bf s JOIN {t}.poi_std a ON a.poi_id = s.a_id JOIN {t}.poi_std b ON b.poi_id = s.b_id
),
j AS (
    SELECT p.*,
           CASE WHEN p.a_prov = 'overture' THEN p.a_pid ELSE p.b_pid END AS ov_id,
           CASE WHEN p.a_prov = 'atp' THEN p.a_pid ELSE p.b_pid END AS atp_id,
           CASE WHEN p.a_prov = 'overture' THEN p.a_word ELSE p.b_word END AS ov_word,
           CASE WHEN p.a_prov = 'atp' THEN p.a_word ELSE p.b_word END AS atp_word
    FROM p
),
k AS (
    SELECT j.pair_key, j.d_m, j.a_brand, j.b_brand,
           exists(o.sources, x -> x.dataset = 'AllThePlaces' AND x.record_id = t.feature_id) AS by_sources,
           lower(regexp_replace(regexp_replace(o.websites[0], '^https?://(www[.])?', ''), '[?#].*$|/$', '')) AS ov_site,
           lower(regexp_replace(regexp_replace(t.tags['website'], '^https?://(www[.])?', ''), '[?#].*$|/$', ''))
               AS atp_site,
           coalesce(nullif(regexp_extract(o.names.primary, '#[ ]*0*([0-9]+)', 1), ''),
                    nullif(regexp_extract(o.websites[0], '/locations?/0*([0-9]+)([^0-9]|$)', 1), '')) AS ov_num,
           regexp_replace(t.ref, '^0+', '') AS atp_num, j.ov_word, j.atp_word
    FROM j
    LEFT JOIN {t}.poi_bronze_overture o ON o.id = j.ov_id AND j.a_prov <> j.b_prov
        AND ((j.a_prov = 'overture' AND j.b_prov = 'atp') OR (j.a_prov = 'atp' AND j.b_prov = 'overture'))
    LEFT JOIN {t}.poi_bronze_atp t ON concat(t.spider, ':', t.ref) = j.atp_id
)
SELECT pair_key,
       CASE WHEN key IS NOT NULL THEN 'match' ELSE 'non_match' END AS label,
       coalesce(key, CASE WHEN d_m > {gate} THEN 'outside_gate' ELSE 'brand_differs' END) AS silver_key
FROM (
    SELECT pair_key, d_m, a_brand, b_brand,
           CASE WHEN d_m <= {2 * gate} AND by_sources THEN 'overture_sources'
                WHEN d_m <= {2 * gate} AND ov_site IS NOT NULL AND ov_site = atp_site AND ov_site RLIKE '/'
                     THEN 'store_page'
                WHEN d_m <= {2 * gate} AND ov_num IS NOT NULL AND ov_num = atp_num AND ov_word = atp_word
                     THEN 'store_number'
           END AS key
    FROM k
)
WHERE key IS NOT NULL
   OR d_m > {gate}
   OR (a_brand IS NOT NULL AND b_brand IS NOT NULL AND a_brand <> '' AND b_brand <> ''
       AND levenshtein(a_brand, b_brand) > 0.5 * greatest(length(a_brand), length(b_brand)))
"""
