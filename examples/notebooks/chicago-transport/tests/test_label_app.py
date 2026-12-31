"""The local labelling app: the rounds, the autosave and resume, the CSV it writes, and the CLI calls it makes.

Nothing here reaches the network or runs the Databricks CLI: a fake runner stands in for it, and a folder stands in for the
Volume. The server tests talk to a real socket on 127.0.0.1 only.
"""

import importlib.util
import json
import shutil
import sys
import threading
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from chicago import label_queue, labeller

_SPEC = importlib.util.spec_from_file_location(
    "label_app", Path(__file__).resolve().parent.parent / "tools" / "label_app.py"
)
label_app = importlib.util.module_from_spec(_SPEC)
sys.modules["label_app"] = label_app
_SPEC.loader.exec_module(label_app)

VOLUME = "/Volumes/c/s/data/chicago-transport"


def make_rows(n_cal=4, n_held=2, n_relabel=2):
    """Rows as `QUEUE_SQL` returns them (all text, as the SQL API does); the first `n_relabel` calibration pairs are re-labels."""
    rows = []
    for i in range(n_cal + n_held):
        cal = i < n_cal
        rows.append(
            {
                "pair_key": f"{100 + i}|{200 + i}",
                "split": "calibration" if cal else "held_out",
                "shown_round": "1",
                "relabel": "true" if cal and i < n_relabel else "false",
                "family": "truck_stop",
                "d_m": f"{10.0 * (i + 1)}",
                "a_name": "Love's Travel Stop",
                "a_provider": "atp",
                "a_brand": "loves",
                "a_address": "100 main st",
                "a_text": "Love's Travel Stop, loves, 100 main st, Joliet, IL, truck stop",
                "a_lat": "41.5",
                "a_lon": "-88.0",
                "b_name": "Loves 352",
                "b_provider": "overture",
                "b_brand": "loves",
                "b_address": "100 main street",
                "b_text": "Loves 352, loves, 100 main street, Joliet, IL, truck stop",
                "b_lat": "41.5001",
                "b_lon": "-88.0001",
            }
        )
    return rows


@pytest.fixture
def payload():
    return label_queue.build_payload(make_rows(), generated_at="2026-12-30T00:00:00Z")


def keys(payload, round_id):
    return [p["pair_key"] for p in label_queue.round_pairs(payload["pairs"], round_id)]


# ---- round selection ----------------------------------------------------------------------------------------------------


def test_round_one_lists_every_pair_with_the_calibration_pairs_first(payload):
    r1 = label_queue.round_pairs(payload["pairs"], "r1")
    assert len(r1) == 6
    assert [p["split"] for p in r1] == ["calibration"] * 4 + ["held_out"] * 2
    assert [p["pair_key"] for p in r1[:4]] == sorted(p["pair_key"] for p in r1[:4])


def test_round_two_is_the_relabel_pairs_and_waits_for_round_one(payload):
    r1, r2 = keys(payload, "r1"), keys(payload, "r2")
    assert len(r2) == 2 and set(r2) <= set(r1[:4])
    plan = label_queue.plan(payload["pairs"], {"r1": set(r1[:-1])})
    assert plan["current"] == "r1" and not plan["complete"] and plan["rounds"]["r1"] == {"total": 6, "done": 5}
    plan = label_queue.plan(payload["pairs"], {"r1": set(r1)})
    assert plan["current"] == "r2" and not plan["complete"]
    assert [p["pair_key"] for p in plan["items"]] == r2
    plan = label_queue.plan(payload["pairs"], {"r1": set(r1), "r2": set(r2)})
    assert plan["current"] == "r2" and plan["complete"]


def test_a_queue_without_relabel_pairs_is_done_after_round_one():
    pl = label_queue.build_payload(make_rows(n_relabel=0))
    r1 = keys(pl, "r1")
    assert label_queue.plan(pl["pairs"], {"r1": set(r1)})["complete"]
    assert not label_queue.plan(pl["pairs"], {"r1": set(r1[:2])})["complete"]


def test_labels_of_another_round_do_not_count():
    pl = label_queue.build_payload(make_rows())
    plan = label_queue.plan(pl["pairs"], {"r2": set(keys(pl, "r1"))})
    assert plan["current"] == "r1" and plan["rounds"]["r1"]["done"] == 0


def test_an_unknown_round_is_refused(payload):
    with pytest.raises(ValueError, match="unknown round"):
        label_queue.round_pairs(payload["pairs"], "r9")


# ---- no suggestions -----------------------------------------------------------------------------------------------------


def test_the_queue_query_and_the_page_data_carry_no_score_or_matcher_output():
    sql = label_queue.QUEUE_SQL.lower().replace("pair_scores_bf", "")  # the table is read for its distance only
    for banned in ("score", "name_sim", "cos_sim", "stratum", "judge", "brand_eq", "house_eq", "link"):
        assert banned not in sql
    row = {**make_rows()[0], "score": "0.99", "stratum": "5", "judge_label": "match", "name_sim": "0.9"}
    pub = label_queue.public(label_queue.pair_record(row))
    assert set(pub) == set(label_queue.PUBLIC_FIELDS)
    assert not {"score", "stratum", "judge_label", "name_sim", "split", "relabel"} & set(pub)


def test_the_state_the_page_gets_holds_no_server_only_field(tmp_path, payload):
    app = label_app.App(payload, label_app.LabelStore(tmp_path), lambda: None, "tok")
    text = json.dumps(app.state())
    for banned in ("score", "stratum", "judge", "calibration", "held_out"):
        assert banned not in text


def test_round_two_never_shows_the_first_label(tmp_path, payload):
    store = label_app.LabelStore(tmp_path)
    app = label_app.App(payload, store, lambda: None, "tok")
    for k in keys(payload, "r1"):
        app.label("r1", k, "match")
    st = app.state()
    assert st["round"] == "r2" and all(i["label"] is None for i in st["items"])


# ---- parsing a record ---------------------------------------------------------------------------------------------------


def test_city_and_state_come_from_the_tail_of_the_search_text():
    assert label_queue.city_state("Shell, shell, 1 a st, Gary, IN, gas station", "gas_station") == ("Gary", "IN")
    assert label_queue.city_state("Red E, ev charging", "ev_charging") == (None, None)
    # a state without a city must not take the address for the city
    assert label_queue.city_state("Shell, 12 main st, IN, gas station", "gas_station") == (None, "IN")
    assert label_queue.city_state(None, "x") == (None, None)


def test_a_row_without_a_key_is_refused():
    with pytest.raises(ValueError, match="pair_key"):
        label_queue.pair_record({"family": "x"})


def test_the_payload_check_rejects_repeats_and_empty_queues(payload):
    assert label_queue.check_payload(payload) is payload
    with pytest.raises(ValueError, match="repeated"):
        label_queue.check_payload({**payload, "pairs": payload["pairs"] + payload["pairs"][:1]})
    with pytest.raises(ValueError, match="version"):
        label_queue.check_payload({"version": 9, "pairs": payload["pairs"]})


# ---- autosave, resume, undo, the CSV ------------------------------------------------------------------------------------


def test_every_label_is_on_disk_at_once_in_the_labeller_schema(tmp_path, payload):
    store = label_app.LabelStore(tmp_path)
    order = keys(payload, "r1")
    store.set("r1", order[0], "match", order, at="2026-12-30T10:00:00.000Z")
    f = tmp_path / "labels_pair_r1.csv"
    assert f.read_text().splitlines()[0] == "pair_key,label,round_id,labelled_at"
    rows = labeller.read_pair_csv(f)
    assert rows == [
        {"pair_key": order[0], "label": "match", "round_id": "r1", "labelled_at": "2026-12-30T10:00:00.000Z"}
    ]
    store.set("r1", order[1], "non_match", order)
    store.set("r1", order[0], "unsure", order, at="2026-12-30T10:05:00.000Z")  # a changed mind replaces the row
    rows = labeller.read_pair_csv(f)
    assert [(r["pair_key"], r["label"]) for r in rows] == [(order[0], "unsure"), (order[1], "non_match")]
    assert not list(tmp_path.glob("*.tmp"))


def test_the_browser_time_format_is_kept():
    assert label_app.now_iso().endswith("Z") and len(label_app.now_iso()) == len("2026-12-30T10:00:00.000Z")
    assert labeller._when(label_app.now_iso()) is not None


def test_resume_after_a_restart_keeps_the_labels_and_the_open_pair(tmp_path, payload):
    app = label_app.App(payload, label_app.LabelStore(tmp_path), lambda: None, "tok")
    order = keys(payload, "r1")
    for k in order[:3]:
        app.label("r1", k, "match")
    again = label_app.App(payload, label_app.LabelStore(tmp_path), lambda: None, "tok")
    st = again.state()
    assert st["round"] == "r1" and st["rounds"]["r1"]["done"] == 3 and st["remaining"] == 3
    assert [i["label"] for i in st["items"]] == ["match"] * 3 + [None] * 3


def test_undo_restores_the_previous_label_or_none_and_survives_a_restart(tmp_path, payload):
    order = keys(payload, "r1")
    store = label_app.LabelStore(tmp_path)
    store.set("r1", order[0], "match", order)
    store.set("r1", order[0], "unsure", order)
    store = label_app.LabelStore(tmp_path)  # a restart
    orders = {"r1": order, "r2": keys(payload, "r2")}
    assert store.undo(orders) == ("r1", order[0])
    assert store.get("r1", order[0])[0] == "match"
    assert store.undo(orders) == ("r1", order[0])
    assert store.get("r1", order[0]) is None
    assert labeller.read_pair_csv(tmp_path / "labels_pair_r1.csv") == []
    assert store.undo(orders) is None


def test_a_bad_label_is_refused_and_writes_nothing(tmp_path, payload):
    store = label_app.LabelStore(tmp_path)
    with pytest.raises(ValueError):
        store.set("r1", "1|2", "maybe", ["1|2"])
    assert not (tmp_path / "labels_pair_r1.csv").exists()


def test_the_app_refuses_a_label_for_a_closed_round_or_an_unknown_pair(tmp_path, payload):
    app = label_app.App(payload, label_app.LabelStore(tmp_path), lambda: None, "tok")
    with pytest.raises(ValueError, match="not the open round"):
        app.label("r2", keys(payload, "r2")[0], "match")
    with pytest.raises(ValueError, match="not in round"):
        app.label("r1", "9|9", "match")


def test_undo_across_the_round_boundary_reopens_round_one(tmp_path, payload):
    app = label_app.App(payload, label_app.LabelStore(tmp_path), lambda: None, "tok")
    for k in keys(payload, "r1"):
        app.label("r1", k, "match")
    assert app.state()["round"] == "r2"
    assert app.undo()["round"] == "r1"


def test_pace_uses_your_own_gaps_and_ignores_breaks(tmp_path, payload):
    store = label_app.LabelStore(tmp_path)
    order = keys(payload, "r1")
    assert store.pace() == label_app.PRIOR_SECONDS_PER_LABEL
    base = ["10:00:00", "10:00:04", "10:00:08", "10:00:12", "10:00:16", "10:00:20", "10:30:00"]
    for k, t in zip(order + ["x"], base):
        store.set("r1", k, "match", order, at=f"2026-12-30T{t}.000Z")
    assert store.pace() == 4.0  # the 30 minute break is not a gap


def test_the_state_reports_time_left_from_the_pace(tmp_path, payload):
    app = label_app.App(payload, label_app.LabelStore(tmp_path), lambda: None, "tok")
    st = app.state()
    assert st["remaining"] == 6 and st["later"] == 2 and st["eta_s"] == round(8 * label_app.PRIOR_SECONDS_PER_LABEL)


# ---- the CLI calls ------------------------------------------------------------------------------------------------------


class FakeCli:
    """A runner for `Cli`: `dbfs:/Volumes/...` paths map to a folder, `api` calls are recorded and answered."""

    def __init__(self, root, queue=None, sql_rows=None):
        self.root, self.calls, self.sql, self.queue = Path(root), [], [], queue
        self.sql_rows = sql_rows or {}
        self.warehouses = [
            {"id": "wh1", "name": "chicago-transport", "state": "RUNNING", "enable_serverless_compute": True}
        ]

    def local(self, p):
        assert p.startswith("dbfs:/Volumes/"), p
        return self.root / p[len("dbfs:/") :]

    def __call__(self, argv):
        self.calls.append(argv)
        assert argv[0] == "databricks" and argv[-2:] == ["--profile", "p"], argv
        a = argv[1:-2]
        if a[:2] == ["fs", "cp"]:
            src, dst = a[2], a[3]
            assert "--overwrite" in a
            if src.startswith("dbfs:"):
                s = self.local(src)
                if not s.exists():
                    return 1, "", f"Error: file does not exist: {src}"
                if s.is_dir():
                    assert "--recursive" in a
                    shutil.copytree(s, dst, dirs_exist_ok=True)
                else:
                    shutil.copy(s, dst)
            else:
                d = self.local(dst)
                d.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(src, d)
            return 0, "", ""
        if a[:2] == ["api", "get"] and a[2] == "/api/2.0/sql/warehouses":
            return 0, json.dumps({"warehouses": self.warehouses}), ""
        if a[:2] == ["api", "post"] and a[2] == "/api/2.0/sql/warehouses":
            body = json.load(open(a[4][1:]))
            self.created = body
            return 0, json.dumps({"id": "new1"}), ""
        if a[:2] == ["api", "post"] and a[2] == "/api/2.0/sql/statements":
            body = json.load(open(a[4][1:]))
            self.sql.append(body)
            st = body["statement"]
            if st.startswith("SELECT count(*) AS n"):
                n, same = self.sql_rows.get("agree", (0, 0))
                data = {
                    "manifest": {"schema": {"columns": [{"name": "n"}, {"name": "same"}]}},
                    "result": {"data_array": [[str(n), str(same)]]},
                }
            elif st.startswith("SELECT q.pair_key"):
                rows = self.queue or []
                cols = list(rows[0]) if rows else []
                data = {
                    "manifest": {"schema": {"columns": [{"name": c} for c in cols]}},
                    "result": {"data_array": [[r[c] for c in cols] for r in rows]},
                }
            else:
                data = {}
            return 0, json.dumps({"status": {"state": "SUCCEEDED"}, **data}), ""
        return 1, "", f"unexpected {a}"


def seeded_store(tmp_path, payload, n=3):
    store = label_app.LabelStore(tmp_path / "state")
    order = keys(payload, "r1")
    for i, k in enumerate(order[:n]):
        store.set("r1", k, "match" if i % 2 == 0 else "non_match", order, at=f"2026-12-30T10:00:0{i}.000Z")
    return store


def test_pull_prefers_the_export_on_the_volume(tmp_path, payload):
    fake = FakeCli(tmp_path / "vol")
    exp = fake.local(label_app.volume_path(VOLUME, "labeller", "pair_queue.json"))
    exp.parent.mkdir(parents=True)
    exp.write_text(json.dumps(payload))
    got = label_app.pull_queue(label_app.Cli("p", runner=fake), VOLUME, "c", "s", say=lambda m: None)
    assert got["source"] == "export" and len(got["pairs"]) == 6
    assert fake.sql == []  # no warehouse was touched
    assert (
        fake.calls[0][:3] == ["databricks", "fs", "cp"]
        and fake.calls[0][3] == f"dbfs:{VOLUME}/labeller/pair_queue.json"
    )


def test_pull_reads_the_tables_when_there_is_no_export(tmp_path):
    fake = FakeCli(tmp_path / "vol", queue=make_rows())
    got = label_app.pull_queue(label_app.Cli("p", runner=fake), VOLUME, "c", "s", say=lambda m: None)
    assert got["source"] == "sql" and got["warehouse"] == "wh1" and len(got["pairs"]) == 6
    body = fake.sql[0]
    assert body["catalog"] == "c" and body["schema"] == "s" and body["warehouse_id"] == "wh1"
    assert "audit_queue" in body["statement"] and "score" not in body["statement"].lower().replace("pair_scores_bf", "")


def test_a_serverless_warehouse_is_created_only_when_none_exists(tmp_path):
    fake = FakeCli(tmp_path)
    cli = label_app.Cli("p", runner=fake)
    assert label_app.pick_warehouse(cli, say=lambda m: None) == "wh1"
    fake.warehouses = [{"id": "x", "name": "classic", "state": "RUNNING", "enable_serverless_compute": False}]
    assert label_app.pick_warehouse(cli, say=lambda m: None) == "new1"
    assert fake.created["enable_serverless_compute"] is True and fake.created["auto_stop_mins"] <= 10
    assert fake.created["cluster_size"] == "2X-Small"


def test_a_failed_cli_call_names_the_login_fix_and_never_logs_in(tmp_path):
    def runner(argv):
        assert argv[1:3] != ["auth", "login"]
        return 1, "", "Error: default auth: cannot configure; token expired"

    with pytest.raises(label_app.CliError, match="databricks auth login --profile p"):
        label_app.Cli("p", runner=runner).warehouses()


def test_sync_uploads_the_csv_by_its_name_and_loads_the_table_like_ingest(tmp_path, payload):
    store = seeded_store(tmp_path, payload)
    fake = FakeCli(tmp_path / "vol", sql_rows={"agree": (2, 1)})
    old = fake.local(f"dbfs:{VOLUME}/labels/labels_pair_old.csv")  # an older file of the folder
    old.parent.mkdir(parents=True)
    k0 = keys(payload, "r1")[0]
    old.write_text(f"pair_key,label,round_id,labelled_at\n{k0},unsure,r1,2020-01-01T00:00:00.000Z\n")
    res = label_app.sync(store, label_app.Cli("p", runner=fake), VOLUME, "c", "s", "wh1", say=lambda m: None)
    up = fake.local(f"dbfs:{VOLUME}/labels/labels_pair_r1.csv")
    assert up.read_bytes() == (tmp_path / "state" / "labels_pair_r1.csv").read_bytes()
    first = fake.calls[0]
    assert first == [
        "databricks",
        "fs",
        "cp",
        str(tmp_path / "state" / "labels_pair_r1.csv"),
        f"dbfs:{VOLUME}/labels/labels_pair_r1.csv",
        "--overwrite",
        "--profile",
        "p",
    ]
    assert fake.calls[1][:4] == ["databricks", "fs", "cp", f"dbfs:{VOLUME}/labels"] and "--recursive" in fake.calls[1]
    ddl = fake.sql[0]["statement"]
    assert ddl.startswith("CREATE OR REPLACE TABLE audit_labels") and fake.sql[0]["catalog"] == "c"
    assert (
        ddl.count("labels_pair_r1.csv") == 3
    )  # the three fresh labels won over the older file's label of the same pair
    assert "labels_pair_old.csv" not in ddl
    assert res["rows"] == 3 and res["uploaded"] == ["labels_pair_r1.csv"] and res["self_agreement"]["same"] == 1
    assert not store.unsynced()


def test_a_second_sync_replaces_the_file_and_runs_the_same_calls(tmp_path, payload):
    store = seeded_store(tmp_path, payload)
    fake = FakeCli(tmp_path / "vol")
    cli = label_app.Cli("p", runner=fake)
    label_app.sync(store, cli, VOLUME, "c", "s", "wh1", say=lambda m: None)
    n = len(fake.calls)
    label_app.sync(store, cli, VOLUME, "c", "s", "wh1", say=lambda m: None)
    assert [c[:4] for c in fake.calls[:n]] == [c[:4] for c in fake.calls[n:]]
    assert all("--overwrite" in c for c in fake.calls if c[1:3] == ["fs", "cp"])
    assert len(list(fake.local(f"dbfs:{VOLUME}/labels").glob("*.csv"))) == 1


def test_a_label_made_after_a_sync_marks_the_store_unsynced(tmp_path, payload):
    store = seeded_store(tmp_path, payload)
    assert store.unsynced()
    label_app.sync(
        store, label_app.Cli("p", runner=FakeCli(tmp_path / "vol")), VOLUME, "c", "s", "wh1", say=lambda m: None
    )
    assert not store.unsynced()
    store.set("r1", keys(payload, "r1")[4], "match", keys(payload, "r1"))
    assert store.unsynced()


def test_a_test_tag_keeps_the_volume_file_apart_from_the_real_one(tmp_path, payload):
    store = seeded_store(tmp_path, payload)
    fake = FakeCli(tmp_path / "vol")
    res = label_app.sync(
        store, label_app.Cli("p", runner=fake), VOLUME, "c", "s", "wh1", tag="selftest", say=lambda m: None
    )
    assert res["uploaded"] == ["labels_pair_selftest.csv"]
    assert fake.local(f"dbfs:{VOLUME}/labels/labels_pair_selftest.csv").exists()
    assert not fake.local(f"dbfs:{VOLUME}/labels/labels_pair_r1.csv").exists()
    assert label_app.PairMode().remote_name("r2", "t") == "labels_pair_t_r2.csv"


def test_sync_with_no_labels_says_so(tmp_path):
    with pytest.raises(label_app.CliError, match="no labels"):
        label_app.sync(
            label_app.LabelStore(tmp_path), label_app.Cli("p", runner=FakeCli(tmp_path)), VOLUME, "c", "s", "w"
        )


def test_a_bad_file_in_the_labels_folder_stops_the_sync_before_the_table_is_touched(tmp_path, payload):
    store = seeded_store(tmp_path, payload)
    fake = FakeCli(tmp_path / "vol")
    bad = fake.local(f"dbfs:{VOLUME}/labels/labels_pair_bad.csv")
    bad.parent.mkdir(parents=True)
    bad.write_text("a,b\n1,2\n")
    with pytest.raises(ValueError, match="columns"):
        label_app.sync(store, label_app.Cli("p", runner=fake), VOLUME, "c", "s", "wh1", say=lambda m: None)
    assert fake.sql == []


def test_the_table_statement_matches_ingest_rows_and_escapes_text(tmp_path):
    d = tmp_path / "labels"
    d.mkdir()
    (d / "labels_pair_r1.csv").write_text(
        "pair_key,label,round_id,labelled_at\n1|2,match,r1,2026-12-30T10:00:00.123Z\n3|4,unsure,r1,2026-12-30T10:00:01.000Z\n"
    )
    rows = labeller.pair_rows(d)
    sql = label_app.audit_labels_sql(rows)
    assert "'1|2', 'match', 'r1', '2026-12-30 10:00:00.123', 'labels_pair_r1.csv'" in sql
    assert "CAST(labelled_at AS TIMESTAMP)" in sql
    assert label_app._sql_literal("o'brien") == "'o\\'brien'"
    empty = label_app.audit_labels_sql([])
    assert "WHERE 1 = 0" in empty and "CREATE OR REPLACE TABLE audit_labels" in empty


# ---- the server ---------------------------------------------------------------------------------------------------------


@pytest.fixture
def server(tmp_path, payload):
    calls = []
    store = label_app.LabelStore(tmp_path / "state")
    app = label_app.App(payload, store, lambda: calls.append("sync") or {"rows": 1}, "tok")
    httpd = label_app.http.server.ThreadingHTTPServer(("127.0.0.1", 0), label_app.make_handler(app))
    app.shutdown = httpd.shutdown
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    yield app, f"http://127.0.0.1:{httpd.server_address[1]}", calls
    httpd.shutdown()
    httpd.server_close()


def call(url, path, body=None, token="tok", host=None):
    req = urllib.request.Request(
        url + path,
        data=None if body is None else json.dumps(body).encode(),
        method="POST" if body is not None else "GET",
    )
    if token:
        req.add_header("X-Token", token)
    if host:
        req.add_header("Host", host)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def test_the_server_binds_loopback_only_and_refuses_another_host():
    app = label_app.App(label_queue.build_payload(make_rows()), None, None, "t")
    with pytest.raises(ValueError, match="127.0.0.1"):
        label_app.serve(app, host="0.0.0.0", open_browser=False)


def test_the_page_carries_the_token_and_the_api_needs_it(server):
    app, url, _ = server
    code, text = call(url, "/", token=None)
    assert code == 200 and 'var TOKEN="tok"' in text and "Pair labeller" in text
    assert call(url, "/api/state", token=None)[0] == 403
    assert call(url, "/api/state", token="wrong")[0] == 403
    assert call(url, "/api/label", {"round": "r1"}, token=None)[0] == 403
    assert call(url, "/api/state", host="evil.example.com")[0] == 403
    assert call(url, "/", host="evil.example.com")[0] == 403


def test_labelling_over_http_saves_to_the_csv(server, tmp_path):
    app, url, _ = server
    st = json.loads(call(url, "/api/state")[1])
    first = st["items"][0]["pair_key"]
    code, text = call(url, "/api/label", {"round": "r1", "pair_key": first, "label": "match"})
    assert code == 200 and json.loads(text)["rounds"]["r1"]["done"] == 1
    assert labeller.read_pair_csv(tmp_path / "state" / "labels_pair_r1.csv")[0]["pair_key"] == first
    assert call(url, "/api/label", {"round": "r1", "pair_key": first, "label": "bogus"})[0] == 400
    assert json.loads(call(url, "/api/undo", {})[1])["rounds"]["r1"]["done"] == 0


def test_quit_syncs_what_is_unsynced_and_stops_the_server(server):
    app, url, calls = server
    st = json.loads(call(url, "/api/state")[1])
    call(url, "/api/label", {"round": "r1", "pair_key": st["items"][0]["pair_key"], "label": "unsure"})
    code, text = call(url, "/api/quit", {"sync": True})
    assert code == 200 and calls == ["sync"] and json.loads(text)["synced"] == {"rows": 1}


def test_points_mode_is_a_clear_seam_not_a_crash(capsys):
    assert label_app.main(["--profile", "p", "--mode", "points"]) == 2
    assert "Points mode is not built" in capsys.readouterr().out


def test_the_profile_is_never_chosen_for_you(monkeypatch):
    monkeypatch.delenv("DATABRICKS_CONFIG_PROFILE", raising=False)
    with pytest.raises(SystemExit):
        label_app.parse_args([])
    args = label_app.parse_args(["--profile", "p", "--tag", "selftest"])
    assert args.volume_dir == "/Volumes/geospatial_catalog/chicago_transport/data/chicago-transport"
    assert args.state_dir.name == "test-selftest"  # a test run keeps its own state


def test_the_export_writes_a_file_the_app_can_read(tmp_path):
    class Row:
        def __init__(self, d):
            self.d = d

        def asDict(self):
            return self.d

    class Spark:
        def sql(self, q):
            assert q == label_queue.QUEUE_SQL
            return type("R", (), {"collect": lambda s: [Row(r) for r in make_rows()]})()

    path = tmp_path / "labeller" / "pair_queue.json"
    assert label_queue.export_queue(Spark(), str(path)) == 6
    assert label_queue.check_payload(json.loads(path.read_text()))["pairs"][0]["split"] == "calibration"
