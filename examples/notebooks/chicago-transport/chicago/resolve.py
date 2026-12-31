"""Brute-force resolution helpers: the audit sample, thresholds from labels, mutual best, anchor star, silver labels.

The baseline of the series scores every candidate pair of records from two providers, decides with two thresholds
calibrated on labelled pairs, and measures itself on labelled pairs it never tuned on.

* `stratified_audit` picks the pairs the user labels: by family group and score fifth, within a spatial gate, a
  calibration part and a held-out part split by record, chosen by a seeded hash so a re-run gives the same pairs.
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


def freeze_keys(csv_keys, table_keys):
    """The pair keys that freeze the audit queue: those of the label files and of the `audit_labels` table together.

    A table that holds labels while the folder of files holds none means the folder is missing or was emptied. The
    queue must not be drawn again then, so this raises and the notebook stops before it touches `audit_queue`.
    """
    csv_keys, table_keys = set(csv_keys), set(table_keys)
    if table_keys and not csv_keys:
        raise ValueError(
            f"audit_labels holds {len(table_keys)} labelled pairs and the labels folder holds none. Fix: put the label files back "
            "in the folder (your copy is in ~/.chicago-labels); the audit queue is not drawn again while labels exist."
        )
    return csv_keys | table_keys


def wilson_interval(successes, n, z=1.96):
    """The Wilson score interval of a share: `(low, high)` for `successes` of `n`. A bootstrap of 19 of 19 gives 1 to 1; this does not."""
    if n == 0:
        return float("nan"), float("nan")
    p = successes / n
    d = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / d
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return max(0.0, centre - half), min(1.0, centre + half)


def rule_difference(held, col_a, col_b):
    """How two rules differ on the held-out pairs: `(pairs they disagree on, matches among them, non-matches among them)`.

    `held` has a boolean column for each rule (is the pair a link) and a `label`.
    """
    d = held[held[col_a] != held[col_b]]
    return len(d), int((d["label"] == POSITIVE).sum()), int((d["label"] == NEGATIVE).sum())


def queue_fingerprint(queue):
    """A short hash of the audit queue (a frame of `pair_key`, `split`, `stratum`, `shown_round`, `relabel`, `family_group`).

    The rows are sorted by pair key, so the hash is the same for the same pairs in any order. It says whether a run
    left the queue exactly as the labels were made on it.
    """
    cols = ["pair_key", "split", "stratum", "shown_round", "relabel", "family_group"]
    text = queue[cols].sort_values("pair_key").astype(str).to_csv(index=False)
    return hashlib.sha256(text.encode()).hexdigest()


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


TRUCK_FAMILIES = ("truck_stop", "truck_parking", "rest_area")
# The 200 audit pairs by family group: the series is about truck stops and charging stations, so the queue leans
# toward them.
GROUP_SHARES = {"truck": 80, "ev": 60, "other": 60}
SPLITS = ("calibration", "held_out")


def family_group(family):
    """`truck` for the truck families, `ev` for charging stations, `other` for every other family."""
    if family in TRUCK_FAMILIES:
        return "truck"
    return "ev" if family == "ev_charging" else "other"


def group_sql(col="family"):
    """The SQL expression of `family_group` for the column `col`."""
    trucks = ", ".join(f"'{f}'" for f in TRUCK_FAMILIES)
    return f"CASE WHEN {col} IN ({trucks}) THEN 'truck' WHEN {col} = 'ev_charging' THEN 'ev' ELSE 'other' END"


def _apportion(total, weights, caps=None):
    """Split the integer `total` over the keys of `weights` in proportion (largest remainder), at most `caps` each."""
    keys = list(weights)
    caps = caps or {}
    out = {k: 0 for k in keys}
    live = [k for k in keys if weights[k] > 0 and caps.get(k, total) > 0]
    left = total
    while left > 0 and live:
        w = sum(weights[k] for k in live)
        raw = {k: left * weights[k] / w for k in live}
        give = {k: min(int(raw[k]), caps.get(k, left) - out[k]) for k in live}
        rest = left - sum(give.values())
        for k in sorted(live, key=lambda k: (-(raw[k] - int(raw[k])), k)):
            if rest > 0 and give[k] < caps.get(k, left) - out[k]:
                give[k] += 1
                rest -= 1
        for k in live:
            out[k] += give[k]
        left = total - sum(out.values())
        live = [k for k in live if out[k] < caps.get(k, total)]
        if sum(give.values()) == 0:
            break
    return out


def _spread(total, k=5):
    """`total` over `k` strata as evenly as it goes, the remainder to the highest strata."""
    base, extra = divmod(int(total), k)
    return [base + (1 if i >= k - extra else 0) for i in range(k)]


def allocate_audit(avail, shares, n, n_cal):
    """How many pairs to take from each (group, split): the share of the group, or all it has when it is short.

    `avail` maps (group, split) to the number of pairs the pool holds. The shares fix `n` pairs over the groups and
    `n_cal` of them to calibration; a group that cannot fill its part gives the rest to the others, in proportion to
    their shares and up to what they hold. Never fails: when the whole pool is smaller than `n`, everything is taken.
    Returns `(take, short)`: pairs per (group, split), and per group the pairs it was short of.
    """
    groups = list(shares)
    n_g = _apportion(n, shares)
    cal_g = _apportion(n_cal, n_g)
    target = {}
    for g in groups:
        target[(g, "calibration")] = cal_g[g]
        target[(g, "held_out")] = n_g[g] - cal_g[g]
    take = {k: min(target[k], avail.get(k, 0)) for k in target}
    short = {g: sum(target[(g, sp)] - take[(g, sp)] for sp in SPLITS) for g in groups}
    for sp in SPLITS:
        deficit = sum(target[(g, sp)] - take[(g, sp)] for g in groups)
        spare = {g: avail.get((g, sp), 0) - take[(g, sp)] for g in groups}
        extra = _apportion(deficit, {g: shares[g] for g in groups}, caps={g: spare[g] for g in groups})
        for g in groups:
            take[(g, sp)] += extra[g]
    return take, {g: v for g, v in short.items() if v > 0}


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
    shares=None,
    min_per_family=1,
):
    """The pairs to label: `n` pairs by family group and score fifth, in two splits.

    `scores_pdf` has one row per candidate pair: `key_col` (`a_id|b_id`) and `score_col`, `d_col`, the distance of the
    pair in metres, when `gate_m` is given, and `family_col`. With `gate_m` only the pairs at most that far apart are
    in the pool: the candidates of a blocking rule that pairs every record with its nearest neighbours are mostly
    pairs tens to hundreds of kilometres apart, which nobody needs to label.

    Each pair belongs to a split by its records (`pair_split`): both records on the calibration side, both on the
    held-out side, or neither (the pair is not in the pool). With `family_col` the pairs are in the groups of
    `family_group` and `shares` (default `GROUP_SHARES`) says how many of the `n` pairs each group gets; without it
    all pairs are one group. In each group the pool is ordered by score (ties by a hash of the key and the seed) and
    cut into five strata of equal size, and each stratum gives the same number of pairs, give or take one (smallest
    hash first), to each split. A group whose pool is short gives what it has and `allocate_audit` hands the rest to
    the others, so the function never fails on a short pool; the shortfall is in `result.attrs["short"]` and the plan
    of `allocate_audit`, pairs per (group, split), in `result.attrs["take"]` (the result holds exactly that many).
    `n_relabel` calibration pairs (in proportion to the groups, the same number from each stratum) are marked to be
    shown again later, to measure how often the labeller agrees with themselves. A family of a group that the sample
    leaves out is topped up to `min_per_family` pairs, swapped in for pairs of the family with the most in the same
    group, stratum and split.

    Returns `pair_key`, `score`, `stratum` (1 is the lowest scores of its group), `split` (`calibration` or
    `held_out`), `relabel`, `family_group` (`all` without `family_col`).
    """
    df = pd.DataFrame({"pair_key": scores_pdf[key_col].to_numpy(), "score": scores_pdf[score_col].to_numpy()})
    if family_col is not None:
        df["family"] = scores_pdf[family_col].to_numpy()
        df["family_group"] = [family_group(f) for f in df["family"]]
        shares = shares or GROUP_SHARES
    else:
        df["family_group"] = "all"
        shares = {"all": n}
    if gate_m is not None:
        if d_col not in scores_pdf.columns:
            raise ValueError(
                f"`gate_m` needs the distance column {d_col!r} in the scores. Fix: pass d_col or add the column."
            )
        df = df[(scores_pdf[d_col].to_numpy() <= gate_m)].reset_index(drop=True)
    if df["pair_key"].duplicated().any():
        raise ValueError("a pair key is twice in the scores. Fix: score each candidate pair once.")
    df["h"] = [_hash(seed, k) for k in df["pair_key"]]
    df["split"] = [pair_split(k, n_cal / n, seed) for k in df["pair_key"]]
    df = df[df["split"].notna()]
    avail = {(g, sp): int(((df["family_group"] == g) & (df["split"] == sp)).sum()) for g in shares for sp in SPLITS}
    take, short = allocate_audit(avail, shares, n, n_cal)
    df = df.sort_values(["family_group", "score", "h"], kind="mergesort").reset_index(drop=True)
    df["stratum"] = 0
    for g, idx in df.groupby("family_group").groups.items():
        df.loc[idx, "stratum"] = (np.arange(len(idx)) * 5 // len(idx)) + 1
    picked = []
    for (g, sp), t in take.items():
        pool = df[(df["family_group"] == g) & (df["split"] == sp)]
        chosen = []
        for st, want in zip(range(1, 6), _spread(t)):
            chosen.append(pool[pool["stratum"] == st].sort_values("h").head(want))
        got = pd.concat(chosen) if chosen else pool.head(0)
        if len(got) < t:  # a stratum was short: fill from the others of the group and split
            rest = pool[~pool["pair_key"].isin(got["pair_key"])].sort_values("h").head(t - len(got))
            got = pd.concat([got, rest])
        picked.append(got.assign(relabel=False))
    out = pd.concat(picked, ignore_index=True) if picked else df.head(0).assign(relabel=False)
    out = _mark_relabel(out, n_relabel)
    if family_col is not None and min_per_family:
        out = _top_up_families(out, df, min_per_family)
    out = out[["pair_key", "score", "stratum", "split", "relabel", "family_group"]]
    out = out.sort_values("pair_key").reset_index(drop=True)
    out.attrs["short"] = short
    out.attrs["take"] = dict(take)
    return out


def _mark_relabel(out, n_relabel):
    """Mark `n_relabel` calibration pairs, in proportion to the groups and the same number from each stratum."""
    out = out.copy()
    cal = out[out["split"] == "calibration"]
    sizes = {g: int((cal["family_group"] == g).sum()) for g in out["family_group"].unique()}
    per_group = _apportion(min(n_relabel, len(cal)), sizes, caps=sizes)
    for g, k in per_group.items():
        mine = cal[cal["family_group"] == g]
        marked = []
        for st, want in zip(range(1, 6), _spread(k)):
            marked += mine[mine["stratum"] == st].sort_values("h").head(want).index.tolist()
        if len(marked) < k:
            marked += mine.drop(index=marked).sort_values("h").head(k - len(marked)).index.tolist()
        out.loc[marked, "relabel"] = True
    return out


def _top_up_families(out, pool, min_per_family):
    """Swap pairs of the biggest family of a group for pairs of each family that `out` holds too few times."""
    out = out.copy()
    slots = [(st, sp) for st in (5, 4, 3, 2, 1) for sp in ("calibration", "held_out")]
    for fam in sorted(pool["family"].unique()):
        grp = family_group(fam)
        have = int((out["family"] == fam).sum())
        free = pool[(pool["family"] == fam) & ~pool["pair_key"].isin(out["pair_key"])]
        for i in range(max(0, min(min_per_family, have + len(free)) - have)):
            r = (i * 2) % len(slots)
            for st, sp in slots[r:] + slots[:r]:
                cand = free[(free["stratum"] == st) & (free["split"] == sp)].sort_values("h")
                cell = out[(out["family_group"] == grp) & (out["stratum"] == st) & (out["split"] == sp)]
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
    lacking = [c for c in new_queue.columns if c not in existing_queue.columns]
    if lacking:
        raise ValueError(
            f"audit_queue has labels but lacks the column(s) {', '.join(lacking)}, which this notebook needs. "
            f"Fix: add {', '.join(lacking)} to audit_queue (family_group is resolve.group_sql over the pair's "
            f"family), or start a new round: move the labels files out of the labels folder and run again."
        )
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


# ---- the score ---------------------------------------------------------------------------------------------------

# The weights of the two scoring rules (each sums to 1). The second leaves the embedding out, to show what it adds.
PROX_M = 500  # a pair this far apart or more scores 0 on distance
W_FULL = dict(name=0.30, cos=0.30, prox=0.25, brand=0.10, house=0.05)
W_NO_EMB = dict(name=0.45, cos=0.0, prox=0.35, brand=0.12, house=0.08)
RULES = {"score": W_FULL, "score_no_emb": W_NO_EMB}


def weighted_sql(w, prox_m=PROX_M):
    """The weighted sum of the five pair measures `w` names, over the columns `name_sim`, `cos_sim`, `d_m` ..."""
    return (
        f"{w['name']} * name_sim + {w['cos']} * greatest(cos_sim, 0) + {w['prox']} * greatest(0, 1 - d_m / {prox_m}) "
        f"+ {w['brand']} * brand_eq + {w['house']} * house_eq"
    )


def score_pairs_sql(view="pairs_in", std="poi_std"):
    """SQL that scores the pairs of the view `view` (columns `a_id`, `b_id`) from their records in `std`.

    One row per pair: `pair_key` (`a_id|b_id`), the ids, the two providers, `family`, `d_m` (metres), `name_sim`,
    `cos_sim`, `brand_eq`, `house_eq`, `family_group`, `score` and `score_no_emb`. The brute-force baseline of the
    series scores its candidate pairs with this query, and the engines' candidates are scored with the same one.
    """
    return f"""
        WITH j AS (
            SELECT p.a_id, p.b_id, a.provider AS a_provider, b.provider AS b_provider, a.category_family AS family,
                   st_distancesphere(st_point(a.lon, a.lat, 4326), st_point(b.lon, b.lat, 4326)) AS d_m,
                   CASE WHEN a.name_norm IS NULL OR b.name_norm IS NULL THEN 0.0
                        ELSE 1.0 - levenshtein(a.name_norm, b.name_norm)
                                   / greatest(length(a.name_norm), length(b.name_norm), 1)
                   END AS name_sim,
                   CAST(vector_cosine_similarity(a.emb, b.emb) AS DOUBLE) AS cos_sim,
                   CASE WHEN a.brand_norm IS NOT NULL AND a.brand_norm = b.brand_norm THEN 1.0 ELSE 0.0 END AS brand_eq,
                   CASE WHEN a.house_number IS NOT NULL AND a.house_number = b.house_number THEN 1.0 ELSE 0.0 END
                        AS house_eq
            FROM {view} p JOIN {std} a ON a.poi_id = p.a_id JOIN {std} b ON b.poi_id = p.b_id),
        s AS (SELECT *, {group_sql('family')} AS family_group, {weighted_sql(W_FULL)} AS score,
                      {weighted_sql(W_NO_EMB)} AS score_no_emb FROM j)
        SELECT concat(a_id, '|', b_id) AS pair_key, * FROM s"""


def exact_query_sql(qid, radius_m, k=10, serve="poi_serve", std="poi_std"):
    """The exact search for one record: its block scored with the Part 2 score, the best `k`.

    The order is the one of the batch search (score, then distance, then the other record's id), so a tie of scores
    gives the same ten records one at a time as it does for all records at once.
    """
    return f"""
        WITH q AS (SELECT * FROM {serve} WHERE poi_id = {int(qid)}),
        pq AS (SELECT CASE WHEN q.provider < c.provider THEN q.poi_id ELSE c.poi_id END AS a_id,
                      CASE WHEN q.provider < c.provider THEN c.poi_id ELSE q.poi_id END AS b_id
               FROM q JOIN {serve} c ON c.category_family = q.category_family AND c.provider <> q.provider
               WHERE st_distancesphere(st_point(q.lon, q.lat, 4326), st_point(c.lon, c.lat, 4326)) <= {radius_m})
        SELECT * FROM ({score_pairs_sql("pq", std)})
        ORDER BY score DESC, d_m, CASE WHEN a_id = {int(qid)} THEN b_id ELSE a_id END LIMIT {k}"""


def exhaustive_pairs_sql(max_m, std="poi_std"):
    """SQL for every pair of records of two providers in one family at most `max_m` metres apart: `a_id`, `b_id`.

    The records are joined on the H3 resolution 6 cells around each one (cells about 36 km across, so `max_m` of a
    few km never leaves the ring of cells), then cut by distance: nothing near is missed. `a` is the provider that
    sorts first, as in the candidate pairs.
    """
    return f"""
        SELECT DISTINCT a.poi_id AS a_id, b.poi_id AS b_id
        FROM (SELECT poi_id, provider, category_family, lon, lat,
                     explode(h3_kring(h3_toparent(h3_r9, 6), 1)) AS cell6 FROM {std}) a
        JOIN (SELECT poi_id, provider, category_family, lon, lat, h3_toparent(h3_r9, 6) AS cell6 FROM {std}) b
          ON a.cell6 = b.cell6 AND a.category_family = b.category_family
        WHERE a.provider < b.provider
          AND st_distancesphere(st_point(a.lon, a.lat, 4326), st_point(b.lon, b.lat, 4326)) <= {max_m}"""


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


ENTITY_SPAN_M = 1000.0  # no two records of one entity are farther apart than this: a chain of links cannot walk an entity along a road


def _haversine_matrix(lon, lat):
    """The distances in metres between every two of the points `lon`, `lat` (arrays of the same length)."""
    lon, lat = np.radians(np.asarray(lon, dtype=float)), np.radians(np.asarray(lat, dtype=float))
    dlat, dlon = lat[:, None] - lat[None, :], lon[:, None] - lon[None, :]
    a = np.sin(dlat / 2) ** 2 + np.cos(lat)[:, None] * np.cos(lat)[None, :] * np.sin(dlon / 2) ** 2
    return 2 * 6371008.8 * np.arcsin(np.sqrt(np.minimum(a, 1.0)))


def guard_links(links, coords, span_m=ENTITY_SPAN_M):
    """Cut links until every connected component of them is one place, and report what was cut.

    `links` has one row for each pair at or above its threshold: `pair_key`, `a_id`, `b_id`, `a_provider`, `b_provider`,
    `score`, `d_m` and `strong` (the pair's own score reaches its threshold; a pair a judge lifted is not strong).
    `coords` has `lon` and `lat` for each record id (its index).

    Two rules hold in each component, and a violated one is cut along the path that causes it, at the weakest link of
    the path (the lowest score, then the farthest apart, then the pair key):

    * **The span.** No two records are more than `span_m` apart. The path is the one between the two farthest records.
    * **One record per provider.** A provider holds one record, unless every link of the path between its two records is
      strong. Only weak links are cut here: two strong links are two matches.

    Returns the links that remain and a report: `components` (of the links given), `split` (components cut for the span),
    `span_cuts`, `provider_cuts` and `components_after`.
    """
    links = links.reset_index(drop=True)
    if links.empty:
        return links.copy(), {"components": 0, "split": 0, "span_cuts": 0, "provider_cuts": 0, "components_after": 0}
    lon, lat = coords["lon"].to_dict(), coords["lat"].to_dict()
    provider = {}
    for a, b, pa, pb in zip(links["a_id"], links["b_id"], links["a_provider"], links["b_provider"]):
        provider[int(a)], provider[int(b)] = pa, pb
    ends = [(int(a), int(b)) for a, b in zip(links["a_id"], links["b_id"])]
    order = links.assign(_k=range(len(links))).sort_values(["score", "d_m", "pair_key"], ascending=[True, False, True])["_k"].tolist()
    rank = {k: i for i, k in enumerate(order)}   # the weakest link has the lowest rank
    strong = links["strong"].to_numpy(dtype=bool)
    alive = np.ones(len(links), dtype=bool)

    def components(link_ids):
        parent = {}

        def find(x):
            while parent.setdefault(x, x) != x:
                parent[x] = parent[parent[x]]
                x = parent[x]
            return x

        for k in link_ids:
            ra, rb = find(ends[k][0]), find(ends[k][1])
            if ra != rb:
                parent[max(ra, rb)] = min(ra, rb)
        groups = {}
        for k in link_ids:
            groups.setdefault(find(ends[k][0]), []).append(k)
        return list(groups.values())

    def path(link_ids, src, dst):
        """The links of the shortest path (fewest links) from `src` to `dst` through `link_ids`."""
        adj = {}
        for k in link_ids:
            a, b = ends[k]
            adj.setdefault(a, []).append((b, k))
            adj.setdefault(b, []).append((a, k))
        prev, queue = {src: None}, [src]
        for u in queue:
            for v, k in sorted(adj[u], key=lambda t: t[0]):
                if v not in prev:
                    prev[v] = (u, k)
                    queue.append(v)
        out, node = [], dst
        while prev[node] is not None:
            node, k = prev[node][0], prev[node][1]
            out.append(k)
        return out

    def violation(link_ids):
        """`("span", links)`, `("provider", links)` or None: the links of the path that breaks a rule of the component."""
        nodes = sorted({n for k in link_ids for n in ends[k]})
        d = _haversine_matrix([lon[n] for n in nodes], [lat[n] for n in nodes])
        i, j = np.unravel_index(int(np.argmax(d)), d.shape)
        if d[i, j] > span_m:
            return "span", path(link_ids, nodes[i], nodes[j])
        by_provider = {}
        for n in nodes:
            by_provider.setdefault(provider[n], []).append(n)
        for prov in sorted(by_provider):
            members = by_provider[prov]
            for x in range(len(members)):
                for y in range(x + 1, len(members)):
                    p = path(link_ids, members[x], members[y])
                    if not all(strong[k] for k in p):
                        return "provider", p
        return None

    first = components(range(len(links)))
    n_split, span_cuts, provider_cuts = 0, 0, 0
    for comp in first:
        work, was_split = [comp], False
        while work:
            ids = work.pop()
            found = violation(ids)
            if found is None:
                continue
            kind, on_path = found
            eligible = on_path if kind == "span" else [k for k in on_path if not strong[k]]
            cut = min(eligible, key=lambda k: rank[k])
            alive[cut] = False
            if kind == "span":
                span_cuts, was_split = span_cuts + 1, True
            else:
                provider_cuts += 1
            rest = [k for k in ids if k != cut]
            work.extend(components(rest))
        n_split += was_split
    kept = links[alive].reset_index(drop=True)
    report = {"components": len(first), "split": n_split, "span_cuts": span_cuts, "provider_cuts": provider_cuts,
              "components_after": len(components([k for k in range(len(links)) if alive[k]]))}
    return kept, report


def entity_stats(entities, std):
    """For each family: `records`, `entities`, `multi_provider` (entities of two or more providers), `largest` (records in the biggest).

    `entities` has `poi_id` and `entity_id`; `std` has `poi_id`, `provider` and `category_family`.
    """
    m = entities[["poi_id", "entity_id"]].merge(std[["poi_id", "provider", "category_family"]], on="poi_id")
    g = m.groupby(["category_family", "entity_id"]).agg(size=("poi_id", "size"), providers=("provider", "nunique")).reset_index()
    out = g.groupby("category_family").agg(records=("size", "sum"), entities=("entity_id", "size"), multi_provider=("providers", lambda s: int((s >= 2).sum())),
                                           largest=("size", "max")).reset_index()
    return out.sort_values("records", ascending=False).reset_index(drop=True)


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

    No key pairs Overture with OpenStreetMap: the `sources` of Overture places name no OpenStreetMap record, so only
    the families that All the Places carries get a silver match: the truck stops, fuel, and the charging networks that
    Overture takes from All the Places (an AFDC or OpenStreetMap charging station gets none).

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


def silver_to_labelled(silver, scores, cal_share=0.7, neg_per_pos=3, seed=SEED):
    """The silver-labelled pairs with their split and scores: `silver` (`pair_key`, `label`, `silver_key`) joined to
    `scores` (`pair_key`, `a_id`, `score`, `score_no_emb`, `family_group`).

    A pair belongs to the calibration or the held-out side by `pair_split` (None when its two records are on
    different sides, and then it is dropped). Every match is kept; non-matches are cut to `neg_per_pos` for each match,
    the same ones on every run (by a hash of the pair key).
    """
    s = silver.copy()
    s["split"] = s["pair_key"].map(lambda k: pair_split(k, cal_share, seed))
    s = s[s["split"].notna()].assign(h=lambda d: d["pair_key"].map(lambda k: _hash(seed, k)))
    pos = s[s["label"] == POSITIVE]
    neg = s[s["label"] == NEGATIVE].sort_values("h").head(neg_per_pos * max(len(pos), 1))
    return pd.concat([pos, neg]).merge(scores, on="pair_key")


# ---- the road veto -----------------------------------------------------------------------------------------------
#
# A public road between two records rules them out as one place. The test draws the line between the two points (or,
# where both records have a lot polygon, between the nearest points of the two polygons) and asks which roads cross it.
# A crossing only rules a match out; no crossing never makes one. `ROAD_MARGIN_M` keeps a road that runs through the
# point of a record that was placed on its street.

ROAD_CLASSES = ("motorway", "trunk", "primary", "secondary", "tertiary", "unclassified", "residential")  # public roads; no service, driveway, parking aisle, track, path or footway
ROAD_PAIR_M = 1000.0  # the pairs this close are tested; farther pairs score 0 on distance and are never vetoed
ROAD_CELL_RES = 10    # the H3 resolution that covers the lines and the roads (cells about 70 m across)
ROAD_MARGIN_M = 15.0  # a road counts only when it is more than this far from both end points of the line (points)
LOT_MARGIN_M = 2.0    # the same for the line between two lots: its end points lie on the lot outlines, a few metres from the street


def osm_lots_sql(bronze="poi_bronze_osm"):
    """OpenStreetMap areas (polygons) with their kinds, as `poi_uri`, `kinds`, `lot_wkb`, `area_deg`."""
    return f"""
        SELECT concat('poi://osm/', osm_id) AS poi_uri, kinds, geom_wkb AS lot_wkb, st_area(st_geomfromwkb(geom_wkb)) AS area_deg
        FROM {bronze}
        WHERE st_geometrytype(st_geomfromwkb(geom_wkb)) IN ('ST_Polygon', 'ST_MultiPolygon') AND st_isvalid(st_geomfromwkb(geom_wkb))"""


def overture_lots_sql(bronze="poi_bronze_overture_lots"):
    """Overture parking areas, as `poi_uri`, `lot_wkb`, `area_deg`."""
    return f"""
        SELECT concat('poi://overture_lot/', id) AS poi_uri, geom_wkb AS lot_wkb, st_area(st_geomfromwkb(geom_wkb)) AS area_deg
        FROM {bronze}"""


LOT_FAMILY_KINDS = {"truck_stop": ["fuel_hgv", "hgv_parking", "rest_area"], "truck_parking": ["hgv_parking", "rest_area"],
                    "rest_area": ["rest_area", "hgv_parking"], "car_parking": ["car_parking"], "fuel": ["fuel_hgv"],
                    "ev_charging": ["charging"]}


def record_lots_sql(std="poi_std", osm_lots="osm_lots", ov_lots="ov_lots", lot_kinds="lot_kinds"):
    """The lot polygon of each record that has one: `poi_id`, `lot_id`, `lot_wkb`, `lot_source`.

    A record that is an OpenStreetMap area has its own polygon. Any other record has the smallest polygon that contains
    its point, from the OpenStreetMap areas of a kind that fits its family (`lot_kinds`: `category_family`, `kind`) and
    from the Overture parking areas (every family but warehouses), the rule that sites use in notebook 03.
    """
    return f"""
        WITH own AS (
            SELECT s.poi_id, l.poi_uri AS lot_id, l.lot_wkb, 'own' AS lot_source
            FROM {std} s JOIN {osm_lots} l ON l.poi_uri = s.poi_uri),
        lk AS (SELECT l.poi_uri, l.lot_wkb, l.area_deg, k.category_family
               FROM (SELECT *, explode(kinds) AS kind FROM {osm_lots}) l JOIN {lot_kinds} k ON k.kind = l.kind),
        cells AS (
            SELECT poi_uri, lot_wkb, area_deg, category_family, 'osm' AS lot_source, explode(h3_try_coverash3(lot_wkb, 9)) AS cell FROM lk
            UNION ALL
            SELECT poi_uri, lot_wkb, area_deg, CAST(NULL AS STRING), 'overture', explode(h3_try_coverash3(lot_wkb, 9)) FROM {ov_lots}),
        near AS (
            SELECT poi_id, lot_id, lot_wkb, lot_source FROM (
                SELECT s.poi_id, c.poi_uri AS lot_id, c.lot_wkb, c.lot_source,
                       row_number() OVER (PARTITION BY s.poi_id ORDER BY c.area_deg, c.lot_source, c.poi_uri) AS rn
                FROM {std} s JOIN cells c ON c.cell = s.h3_r9
                     AND (c.category_family = s.category_family OR (c.category_family IS NULL AND s.category_family <> 'warehouse'))
                WHERE s.poi_id NOT IN (SELECT poi_id FROM own)
                  AND st_contains(st_geomfromwkb(c.lot_wkb, 4326), st_point(s.lon, s.lat, 4326))) WHERE rn = 1)
        SELECT * FROM own UNION ALL SELECT * FROM near"""


def road_segments_sql(raw="road_raw", classes=ROAD_CLASSES):
    """The public road segments of the view `raw` (Overture `transportation/segment`): `road_id`, `class`, `geom_wkb`.

    Only roads on the ground count: a segment with a level rule above 0 for its whole length (a bridge) is left out,
    as in the road network of notebook 08, because a bridge does not stand between what lies under it.
    """
    in_list = ", ".join(repr(c) for c in classes)
    return f"""
        SELECT id AS road_id, class, geometry AS geom_wkb FROM {raw}
        WHERE subtype = 'road' AND class IN ({in_list})
          AND NOT coalesce(exists(level_rules, r -> r.between IS NULL AND r.value > 0), false)"""


def _cells_sql(wkb_col, res=ROAD_CELL_RES):
    """The H3 cells of a line in a WKB column: its cover plus the cells of its two end points.

    `h3_try_coverash3` returns no cell for a short line (under about a cell across) and NULL for a bad one, so the end
    points always count.
    """
    g = f"st_geomfromwkb({wkb_col}, 4326)"
    end = lambda f: f"h3_longlatash3(st_x({f}({g})), st_y({f}({g})), {res})"  # noqa: E731
    return f"array_union(coalesce(h3_try_coverash3({wkb_col}, {res}), array()), array({end('st_startpoint')}, {end('st_endpoint')}))"


def roads_near_sql(roads="roads_all", lines="pair_lines", res=ROAD_CELL_RES):
    """The roads of `roads` that share an H3 cell with the line of some pair of `lines`: `road_id`, `class`, `geom_wkb`.

    The cells of the lines are widened by one ring of neighbours, as in `road_cross_sql`, so a short road that lies in a
    cell next to a line's cell is kept and found there. Only these can cross a line, so only these are kept (a few
    hundred thousand of the millions of roads of the ring).
    """
    return f"""
        WITH lc AS (SELECT DISTINCT explode({_cells_sql('line_wkb', res)}) AS cell FROM {lines} WHERE line_wkb IS NOT NULL),
        pc AS (SELECT DISTINCT explode(h3_kring(cell, 1)) AS cell FROM lc),
        rc AS (SELECT road_id, explode({_cells_sql('geom_wkb', res)}) AS cell FROM {roads}),
        hit AS (SELECT DISTINCT rc.road_id FROM rc JOIN pc ON pc.cell = rc.cell)
        SELECT r.road_id, r.class, r.geom_wkb FROM {roads} r JOIN hit ON hit.road_id = r.road_id"""


def pair_lines_sql(pairs="pairs_near", lots="record_lots", std="poi_std"):
    """The line each pair is tested along: `pair_key`, `a_id`, `b_id`, `family`, `d_m`, `basis`, the two end points and the line.

    `pairs` has `a_id` and `b_id`. `basis` is `points` (the two records' points), `lots` (the nearest points of the two
    lot polygons, when both records have a lot and the lots are apart) or `same_lot` (both records have the same lot, or
    two lots that touch: no road stands between them, so there is no line).
    """
    return f"""
        WITH j AS (
            SELECT concat(p.a_id, '|', p.b_id) AS pair_key, p.a_id, p.b_id, a.category_family AS family,
                   a.lon AS a_lon, a.lat AS a_lat, b.lon AS b_lon, b.lat AS b_lat,
                   st_distancesphere(st_point(a.lon, a.lat, 4326), st_point(b.lon, b.lat, 4326)) AS d_m,
                   la.lot_wkb AS a_lot, la.lot_id AS a_lot_id, lb.lot_wkb AS b_lot, lb.lot_id AS b_lot_id
            FROM {pairs} p JOIN {std} a ON a.poi_id = p.a_id JOIN {std} b ON b.poi_id = p.b_id
            LEFT JOIN {lots} la ON la.poi_id = p.a_id LEFT JOIN {lots} lb ON lb.poi_id = p.b_id),
        k AS (
            SELECT *, CASE WHEN a_lot IS NULL OR b_lot IS NULL THEN 'points'
                           WHEN a_lot_id = b_lot_id OR st_intersects(st_geomfromwkb(a_lot, 4326), st_geomfromwkb(b_lot, 4326)) THEN 'same_lot'
                           ELSE 'lots' END AS basis FROM j),
        c AS (
            SELECT *, CASE WHEN basis = 'lots' THEN st_closestpoint(st_geomfromwkb(a_lot, 4326), st_geomfromwkb(b_lot, 4326)) END AS pa_lot FROM k),
        e AS (
            SELECT *, CASE WHEN basis = 'points' THEN st_point(a_lon, a_lat, 4326) WHEN basis = 'lots' THEN pa_lot END AS pa,
                   CASE WHEN basis = 'points' THEN st_point(b_lon, b_lat, 4326)
                        WHEN basis = 'lots' THEN st_closestpoint(st_geomfromwkb(b_lot, 4326), pa_lot) END AS pb FROM c)
        SELECT pair_key, a_id, b_id, family, d_m, basis, st_asbinary(pa) AS pa_wkb, st_asbinary(pb) AS pb_wkb,
               CASE WHEN pa IS NULL THEN CAST(NULL AS BINARY) ELSE st_asbinary(st_makeline(array(pa, pb))) END AS line_wkb
        FROM e"""


def road_cross_sql(lines="pair_lines", roads="roads_public", res=ROAD_CELL_RES):
    """One row for each pair of `lines`: how far from its end points the farthest road that crosses the line is.

    The line and the road are covered with H3 cells of resolution `res` (the line's cells and their neighbours, so a
    crossing at a cell edge is not missed), the pairs and roads that share a cell are joined, and `st_intersects` decides. `cross_margin_m` is, for the best crossing road, the smaller of its distances
    to the two end points of the line (NULL when no road crosses); the intersection point lies on the road, so it is
    at least that far from both. `n_roads` counts the crossing roads and `cross_class` names the road class of the best.
    A pair counts as crossed when `cross_margin_m` is more than the margin: `crossed_sql`.
    """
    return f"""
        WITH line_cells AS (SELECT pair_key, explode({_cells_sql('line_wkb', res)}) AS cell FROM {lines} WHERE line_wkb IS NOT NULL),
        cells AS (SELECT DISTINCT pair_key, explode(h3_kring(cell, 1)) AS cell FROM line_cells),
        rc AS (SELECT road_id, explode({_cells_sql('geom_wkb', res)}) AS cell FROM {roads}),
        cand AS (SELECT DISTINCT c.pair_key, r.road_id FROM cells c JOIN rc r ON r.cell = c.cell),
        hit AS (
            SELECT l.pair_key, r.class AS road_class,
                   least(st_distancesphere(st_geomfromwkb(l.pa_wkb, 4326), st_closestpoint(st_geomfromwkb(r.geom_wkb, 4326), st_geomfromwkb(l.pa_wkb, 4326))),
                         st_distancesphere(st_geomfromwkb(l.pb_wkb, 4326), st_closestpoint(st_geomfromwkb(r.geom_wkb, 4326), st_geomfromwkb(l.pb_wkb, 4326)))) AS margin_m
            FROM cand JOIN {lines} l ON l.pair_key = cand.pair_key JOIN {roads} r ON r.road_id = cand.road_id
            WHERE st_intersects(st_geomfromwkb(l.line_wkb, 4326), st_geomfromwkb(r.geom_wkb, 4326))),
        agg AS (SELECT pair_key, count(*) AS n_roads, max(margin_m) AS cross_margin_m, max_by(road_class, margin_m) AS cross_class FROM hit GROUP BY pair_key)
        SELECT l.pair_key, l.a_id, l.b_id, l.family, l.d_m, l.basis, coalesce(agg.n_roads, 0) AS n_roads, agg.cross_margin_m, agg.cross_class
        FROM {lines} l LEFT JOIN agg ON agg.pair_key = l.pair_key"""


def crossed_sql(margin_m=ROAD_MARGIN_M, lot_margin_m=LOT_MARGIN_M, alias="x"):
    """A SQL boolean: the pair of a `road_cross` row is crossed (a road separates it) at these margins."""
    p = f"{alias}." if alias else ""
    return (f"coalesce({p}cross_margin_m > CASE WHEN {p}basis = 'lots' THEN {lot_margin_m} ELSE {margin_m} END, false)")


def crossed(cross, margin_m=ROAD_MARGIN_M, lot_margin_m=LOT_MARGIN_M):
    """The same as `crossed_sql` for a frame with `cross_margin_m` and `basis`: a boolean Series."""
    limit = np.where(cross["basis"].to_numpy() == "lots", lot_margin_m, margin_m)
    return pd.Series(cross["cross_margin_m"].fillna(-1.0).to_numpy() > limit, index=cross.index)


def veto_sweep(labelled_cross, margins, lot_margin_m=LOT_MARGIN_M, label_col="label"):
    """For each margin, how many labelled matches the veto would rule out (false vetoes) and how many non-matches it catches.

    `labelled_cross` has `label`, `cross_margin_m` and `basis`; an `unsure` label counts for neither. Returns a frame with
    `margin_m`, `matches`, `false_vetoes`, `non_matches`, `caught`.
    """
    m = labelled_cross[labelled_cross[label_col] == POSITIVE]
    n = labelled_cross[labelled_cross[label_col] == NEGATIVE]
    rows = []
    for margin in margins:
        rows.append((float(margin), len(m), int(crossed(m, margin, lot_margin_m).sum()), len(n), int(crossed(n, margin, lot_margin_m).sum())))
    return pd.DataFrame(rows, columns=["margin_m", "matches", "false_vetoes", "non_matches", "caught"])
