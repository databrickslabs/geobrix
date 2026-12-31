"""The pairs a labeller shows: the query that reads them, the record each pair becomes, and which round is next.

The pair labelling app (`tools/label_app.py`) and notebook 02 share this module. The notebook writes the queue to the Volume
as `labeller/pair_queue.json` (`export_queue`); the app reads that file, or runs `QUEUE_SQL` itself when the file is missing.

A record holds what a person needs to decide: both sides' fields, the coordinates, the family and the distance. It never
holds a score, a score stratum or any matcher's label. The labels are the ground truth that judges the matchers, and a
suggestion on screen would bias them.

Rounds, as in notebook 02: `r1` is every pair of the queue, the calibration pairs first. `r2` is the pairs flagged `relabel`,
shown again without their first label, and only once `r1` is complete.
"""

import json
import os
import re
from datetime import datetime, timezone

QUEUE_FILE = "pair_queue.json"
ROUND_1, ROUND_2 = "r1", "r2"
PAYLOAD_VERSION = 1

# Unqualified table names: the notebook has its catalog and schema set, and the app passes them to the SQL API.
# `s.score`, `s.name_sim`, `s.cos_sim` and `q.stratum` are left out on purpose: they would hint at the answer.
QUEUE_SQL = """
SELECT q.pair_key, q.split, q.shown_round, q.relabel, s.family, round(s.d_m, 1) AS d_m,
       a.name AS a_name, a.provider AS a_provider, a.brand_norm AS a_brand, a.address_norm AS a_address,
       a.search_text AS a_text, a.lat AS a_lat, a.lon AS a_lon,
       b.name AS b_name, b.provider AS b_provider, b.brand_norm AS b_brand, b.address_norm AS b_address,
       b.search_text AS b_text, b.lat AS b_lat, b.lon AS b_lon
FROM audit_queue q
JOIN pair_scores_bf s ON q.pair_key = s.pair_key
JOIN poi_std a ON a.poi_id = s.a_id
JOIN poi_std b ON b.poi_id = s.b_id
ORDER BY q.split, q.pair_key
""".strip()

# What a browser may receive for a pair. `split` is used to order the pairs and stays on the server.
SIDE_FIELDS = ("name", "provider", "brand", "address", "city", "state", "lat", "lon")
PUBLIC_FIELDS = ("pair_key", "family", "d_m", *[f"{s}_{f}" for s in "ab" for f in SIDE_FIELDS])
SERVER_FIELDS = ("split", "shown_round", "relabel")
RECORD_FIELDS = (*PUBLIC_FIELDS, *SERVER_FIELDS)

_STATE = re.compile(r"[A-Z]{2}")


def _text(value):
    return None if value is None or str(value).strip() == "" else str(value).strip()


def _num(value, digits=None):
    if value is None or value == "":
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return round(v, digits) if digits is not None else v


def _flag(value):
    return value is True or str(value).strip().lower() in ("true", "1", "yes")


def city_state(search_text, family, name=None, brand=None):
    """The city and state from the tail of a record's `search_text` (`name, brand, address, city, ST, family text`).

    Best effort: the text holds no city when the provider has none, and then both come back None.
    """
    parts = [p.strip() for p in (search_text or "").split(",") if p.strip()]
    if parts and family and parts[-1].lower() == family.replace("_", " ").lower():
        parts = parts[:-1]
    if not parts or not _STATE.fullmatch(parts[-1]):
        return None, None
    state = parts[-1]
    city = parts[-2] if len(parts) >= 2 else None
    if city and (any(ch.isdigit() for ch in city) or city.lower() in {(name or "").lower(), (brand or "").lower()}):
        city = None
    return city, state


def pair_record(row):
    """One pair as the queue holds it, from a row of `QUEUE_SQL` (a dict of text or typed values)."""
    family = _text(row.get("family"))
    rec = {
        "pair_key": _text(row.get("pair_key")),
        "family": family,
        "d_m": _num(row.get("d_m"), 1),
        "split": _text(row.get("split")) or "",
        "shown_round": int(_num(row.get("shown_round")) or 1),
        "relabel": _flag(row.get("relabel")),
    }
    for s in "ab":
        name, brand = _text(row.get(f"{s}_name")), _text(row.get(f"{s}_brand"))
        city, state = city_state(row.get(f"{s}_text"), family, name, brand)
        rec.update(
            {
                f"{s}_name": name,
                f"{s}_provider": _text(row.get(f"{s}_provider")),
                f"{s}_brand": brand,
                f"{s}_address": _text(row.get(f"{s}_address")),
                f"{s}_city": city,
                f"{s}_state": state,
                f"{s}_lat": _num(row.get(f"{s}_lat")),
                f"{s}_lon": _num(row.get(f"{s}_lon")),
            }
        )
    if not rec["pair_key"]:
        raise ValueError(
            "a queue row has no pair_key. Fix: the queue query must return the key the labels are saved under."
        )
    return rec


def build_payload(rows, generated_at=None):
    """The queue file: `{"version", "generated_at", "pairs"}`, the pairs in the order round `r1` shows them."""
    pairs = sorted((pair_record(r) for r in rows), key=lambda p: (p["split"], p["pair_key"]))
    stamp = generated_at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"version": PAYLOAD_VERSION, "generated_at": stamp, "pairs": pairs}


def check_payload(payload):
    """The payload, or a ValueError that says what is wrong with it."""
    if not isinstance(payload, dict) or payload.get("version") != PAYLOAD_VERSION or not payload.get("pairs"):
        raise ValueError(
            f"the queue is not a version {PAYLOAD_VERSION} file with pairs. Fix: run the Label the pairs cells of "
            "notebook 02 again, or pull the queue with the SQL path."
        )
    keys = [p.get("pair_key") for p in payload["pairs"]]
    if not all(keys) or len(set(keys)) != len(keys):
        raise ValueError("the queue has an empty or repeated pair_key. Fix: rebuild audit_queue in notebook 02.")
    return payload


def export_queue(spark, path):
    """Write the queue of the current tables to `path` as JSON (notebook 02 calls this). Returns the pair count."""
    payload = build_payload([r.asDict() for r in spark.sql(QUEUE_SQL).collect()])
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(check_payload(payload), f)
    return len(payload["pairs"])


def round_pairs(pairs, round_id):
    """The pairs of one round in the order they are shown: calibration first, then by key."""
    if round_id == ROUND_1:
        chosen = [p for p in pairs if p.get("shown_round", 1) == 1]
    elif round_id == ROUND_2:
        chosen = [p for p in pairs if p.get("relabel")]
    else:
        raise ValueError(f"unknown round {round_id!r}. Fix: use {ROUND_1!r} or {ROUND_2!r}.")
    return sorted(chosen, key=lambda p: (p.get("split", ""), p["pair_key"]))


def plan(pairs, labelled):
    """Which round is open and how far each one is.

    `labelled` maps a round id to the set of pair keys labelled in it. Round `r2` opens when every pair of `r1` is
    labelled. Returns `{"current", "complete", "items", "rounds"}`; `current` stays `r2` once it is finished and
    `complete` says there is nothing left. A queue with no `relabel` pair has no `r2`.
    """
    r1, r2 = round_pairs(pairs, ROUND_1), round_pairs(pairs, ROUND_2)
    done1 = {p["pair_key"] for p in r1} & set(labelled.get(ROUND_1, ()))
    done2 = {p["pair_key"] for p in r2} & set(labelled.get(ROUND_2, ()))
    rounds = {
        ROUND_1: {"total": len(r1), "done": len(done1)},
        ROUND_2: {"total": len(r2), "done": len(done2)},
    }
    r1_complete = len(done1) == len(r1)
    if not r1_complete or not r2:
        current, items = ROUND_1, r1
        complete = r1_complete and not r2
    else:
        current, items = ROUND_2, r2
        complete = len(done2) == len(r2)
    return {"current": current, "complete": complete, "items": items, "rounds": rounds}


def public(pair):
    """The part of a pair a browser may see."""
    return {k: pair.get(k) for k in PUBLIC_FIELDS}
