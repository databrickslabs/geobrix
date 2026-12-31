#!/usr/bin/env python3
"""A local app to label the audit pairs of notebook 02 without downloading or uploading a file by hand.

    python3 examples/notebooks/chicago-transport/tools/label_app.py --profile <databricks-profile>

It pulls the pairs of the current round with the Databricks CLI, serves a labelling page on 127.0.0.1 and opens your
browser. Every label is saved to a CSV under `~/.chicago-labels/` the moment you press the key, so you can quit and carry
on later. **Sync** (or quitting from the page) uploads the CSV to the Volume, in the format and file name the notebook
expects, and loads every label file of the Volume into `audit_labels`. No model's label or score is ever shown.

The file holds four parts: the Databricks CLI wrapper (`Cli`), the local store (`LabelStore`), the sync (`sync`) and the
page server (`serve`). A second labelling mode, such as points on image chips, is a new `Mode` (see `PairMode`).
"""

import argparse
import csv
import hashlib
import http.server
import json
import os
import secrets
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import webbrowser
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))  # the series folder, so `chicago` imports as in a notebook

from chicago import label_queue, labeller  # noqa: E402

DEFAULT_CATALOG, DEFAULT_SCHEMA = "geospatial_catalog", "chicago_transport"
DEFAULT_WAREHOUSE_NAME = "chicago-transport"
DEFAULT_STATE_DIR = Path("~/.chicago-labels").expanduser()
PAGE = HERE / "label_page.html"
PRIOR_SECONDS_PER_LABEL = 8.0  # the pace assumed until there are enough of your own labels to measure
BREAK_SECONDS = 120.0  # a gap longer than this between two labels is a break, not labelling time


class CliError(RuntimeError):
    """A Databricks CLI call failed; the message says what to do."""


# ----------------------------------------------------------------------------------------------------------------------
# The Databricks CLI
# ----------------------------------------------------------------------------------------------------------------------


def _subprocess_runner(argv):
    p = subprocess.run(argv, capture_output=True, text=True)
    return p.returncode, p.stdout, p.stderr


class Cli:
    """The few Databricks CLI calls the app makes, with one profile. `runner(argv)` returns (code, stdout, stderr)."""

    def __init__(self, profile, runner=None, binary="databricks"):
        self.profile, self.binary, self._runner = profile, binary, runner or _subprocess_runner

    def argv(self, *args):
        return [self.binary, *args, "--profile", self.profile]

    def run(self, *args):
        argv = self.argv(*args)
        code, out, err = self._runner(argv)
        if code != 0:
            text = (err or out or "").strip()
            hint = ""
            if any(k in text.lower() for k in ("auth", "token", "credentials", "login", "401")):
                hint = f" Fix: sign in yourself with `databricks auth login --profile {self.profile}`, then try again."
            raise CliError(f"`{' '.join(argv[:3])} ...` failed: {text[:400]}{hint}")
        return out

    def fs_cp(self, src, dst, recursive=False):
        args = ["fs", "cp", src, dst, "--overwrite"]
        if recursive:
            args.append("--recursive")
        self.run(*args)

    def api(self, method, path, body=None):
        args = ["api", method, path]
        tmp = None
        try:
            if body is not None:
                tmp = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False)
                json.dump(body, tmp)
                tmp.close()
                args += ["--json", f"@{tmp.name}"]
            out = self.run(*args)
        finally:
            if tmp:
                os.unlink(tmp.name)
        return json.loads(out) if out.strip() else {}

    def warehouses(self):
        return self.api("get", "/api/2.0/sql/warehouses").get("warehouses", [])

    def create_warehouse(self, name):
        """A small serverless warehouse that stops after 10 idle minutes."""
        body = {
            "name": name,
            "cluster_size": "2X-Small",
            "min_num_clusters": 1,
            "max_num_clusters": 1,
            "auto_stop_mins": 10,
            "enable_serverless_compute": True,
            "warehouse_type": "PRO",
        }
        return self.api("post", "/api/2.0/sql/warehouses", body)["id"]

    def sql(self, warehouse_id, statement, catalog, schema, timeout_s=300):
        """Run one statement on a warehouse. Returns `(column names, rows as lists of text)`."""
        body = {
            "warehouse_id": warehouse_id,
            "statement": statement,
            "catalog": catalog,
            "schema": schema,
            "wait_timeout": "50s",
            "on_wait_timeout": "CONTINUE",
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        }
        res = self.api("post", "/api/2.0/sql/statements", body)
        deadline = time.time() + timeout_s
        while res.get("status", {}).get("state") in ("PENDING", "RUNNING"):
            if time.time() > deadline:
                raise CliError(
                    f"the SQL statement did not finish in {timeout_s}s. Fix: check the warehouse and try again."
                )
            time.sleep(2)
            res = self.api("get", f"/api/2.0/sql/statements/{res['statement_id']}")
        status = res.get("status", {})
        if status.get("state") != "SUCCEEDED":
            err = status.get("error", {}).get("message", status.get("state"))
            raise CliError(f"the SQL statement failed: {err}")
        cols = [c["name"] for c in res.get("manifest", {}).get("schema", {}).get("columns", [])]
        return cols, res.get("result", {}).get("data_array", [])


def pick_warehouse(cli, name=DEFAULT_WAREHOUSE_NAME, say=print):
    """A serverless warehouse id: the one called `name`, else a running serverless one, else a new small one."""
    ws = cli.warehouses()
    named = [w for w in ws if w.get("name") == name]
    serverless = [w for w in ws if w.get("enable_serverless_compute")]
    running = [w for w in serverless if w.get("state") == "RUNNING"]
    for group in (named, running, serverless):
        if group:
            say(f"... SQL warehouse: {group[0]['name']} ({group[0].get('state', '?').lower()})")
            return group[0]["id"]
    say(f"... no serverless SQL warehouse found: creating {name!r} (2X-Small, stops after 10 idle minutes)")
    return cli.create_warehouse(name)


# ----------------------------------------------------------------------------------------------------------------------
# Pull
# ----------------------------------------------------------------------------------------------------------------------


def volume_path(volume_dir, *parts):
    return "dbfs:" + "/".join([volume_dir.rstrip("/"), *parts])


def pull_queue(cli, volume_dir, catalog, schema, warehouse=None, say=print):
    """The queue payload: the JSON export of notebook 02 when the Volume has it, else the tables through the SQL API."""
    export = volume_path(volume_dir, "labeller", label_queue.QUEUE_FILE)
    with tempfile.TemporaryDirectory() as tmp:
        local = os.path.join(tmp, label_queue.QUEUE_FILE)
        try:
            cli.fs_cp(export, local)
            with open(local, encoding="utf-8") as f:
                payload = label_queue.check_payload(json.load(f))
            say(f"... queue: {len(payload['pairs'])} pairs from {export}")
            return payload | {"source": "export"}
        except CliError as e:
            say(f"... no queue export on the Volume ({str(e)[:120]}); reading the tables instead")
    wid = warehouse or pick_warehouse(cli, say=say)
    cols, rows = cli.sql(wid, label_queue.QUEUE_SQL, catalog, schema)
    payload = label_queue.check_payload(label_queue.build_payload([dict(zip(cols, r)) for r in rows]))
    say(f"... queue: {len(payload['pairs'])} pairs from the tables of {catalog}.{schema}")
    return payload | {"source": "sql", "warehouse": wid}


# ----------------------------------------------------------------------------------------------------------------------
# The local store: the CSV is the source of truth, the journal only drives undo
# ----------------------------------------------------------------------------------------------------------------------


def now_iso():
    """UTC in ISO 8601 with milliseconds, as the browser page wrote it (`2026-12-29T22:40:11.123Z`)."""
    t = datetime.now(timezone.utc)
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


class PairMode:
    """What differs between kinds of label: the CSV columns and file names. Another kind (points on chips) is another Mode."""

    kind = "pair"
    columns = labeller.PAIR_COLUMNS
    labels = labeller.LABELS

    def local_name(self, round_id):
        return labeller.file_name(self.kind, round_id)

    def remote_name(self, round_id, tag=None):
        """The file the Volume gets; `tag` is for a test run, so it cannot replace the real file."""
        if not tag:
            return self.local_name(round_id)
        return labeller.file_name(self.kind, tag if round_id == label_queue.ROUND_1 else f"{tag}_{round_id}")


class LabelStore:
    """Labels on disk. Each label rewrites its round's CSV at once (a temp file, then a rename), so a crash loses nothing."""

    def __init__(self, state_dir, mode=None):
        self.dir, self.mode = Path(state_dir), mode or PairMode()
        self.dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.labels = {}  # round -> {pair_key: (label, labelled_at)}
        self.undo_stack = []  # (round, pair_key, at, previous (label, at) or None)
        self._load()

    def path(self, round_id):
        return self.dir / self.mode.local_name(round_id)

    def _load(self):
        for round_id in (label_queue.ROUND_1, label_queue.ROUND_2):
            p = self.path(round_id)
            if p.exists():
                self.labels[round_id] = {
                    r["pair_key"]: (r["label"], r["labelled_at"])
                    for r in labeller.read_pair_csv(p)
                    if r["round_id"] == round_id
                }
        journal = self.dir / "journal.jsonl"
        if journal.exists():
            for line in journal.read_text(encoding="utf-8").splitlines():
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                if e.get("op") == "set":
                    self.undo_stack.append(
                        (e["round"], e["pair_key"], e["at"], tuple(e["prev"]) if e.get("prev") else None)
                    )
                elif e.get("op") == "undo" and self.undo_stack:
                    self.undo_stack.pop()

    def _journal(self, entry):
        with open(self.dir / "journal.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\n")

    def keys(self, round_id):
        return set(self.labels.get(round_id, {}))

    def get(self, round_id, pair_key):
        return self.labels.get(round_id, {}).get(pair_key)

    def set(self, round_id, pair_key, label, order, at=None):
        """Save one label and write the round's CSV. `order` lists the round's pair keys (the order the rows are written)."""
        if label not in self.mode.labels:
            raise ValueError(f"label {label!r} is not one of {list(self.mode.labels)}")
        with self._lock:
            at = at or now_iso()
            prev = self.get(round_id, pair_key)
            self.labels.setdefault(round_id, {})[pair_key] = (label, at)
            self.undo_stack.append((round_id, pair_key, at, prev))
            self._journal(
                {"op": "set", "round": round_id, "pair_key": pair_key, "at": at, "prev": list(prev) if prev else None}
            )
            self._write(round_id, order)

    def undo(self, orders):
        """Revert the last label (to the label it replaced, or to none). `orders` maps a round to its pair key order.

        Returns `(round, pair_key)`, or None when there is nothing to undo.
        """
        with self._lock:
            while self.undo_stack:
                round_id, key, at, prev = self.undo_stack.pop()
                cur = self.get(round_id, key)
                self._journal({"op": "undo"})
                if not cur or cur[1] != at:  # changed since: nothing to revert
                    continue
                if prev:
                    self.labels[round_id][key] = prev
                else:
                    del self.labels[round_id][key]
                self._write(round_id, orders[round_id])
                return round_id, key
            return None

    def _write(self, round_id, order):
        rows = self.labels.get(round_id, {})
        ordered = [k for k in order if k in rows] + sorted(k for k in rows if k not in set(order))
        target = self.path(round_id)
        tmp = target.with_suffix(".tmp")
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(self.mode.columns)
            for k in ordered:
                w.writerow([k, rows[k][0], round_id, rows[k][1]])
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, target)

    def files(self):
        """The CSV files with at least one label: `{round: path}`."""
        return {r: self.path(r) for r in self.labels if self.labels[r] and self.path(r).exists()}

    def fingerprint(self):
        """A hash of the label files, to tell whether anything changed since the last sync."""
        h = hashlib.sha256()
        for r, p in sorted(self.files().items()):
            h.update(r.encode() + p.read_bytes())
        return h.hexdigest()

    def pace(self):
        """Seconds per label from the gaps between your own labels (breaks left out); a prior until there are enough."""
        stamps = sorted(t for rows in self.labels.values() for _, t in rows.values() if t)
        times = []
        for s in stamps:
            t = labeller._when(s)
            if t:
                times.append(t.timestamp())
        gaps = [b - a for a, b in zip(times, times[1:]) if 0 < b - a <= BREAK_SECONDS]
        return statistics.median(gaps) if len(gaps) >= 5 else PRIOR_SECONDS_PER_LABEL

    def sync_info(self):
        p = self.dir / "sync.json"
        return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}

    def mark_synced(self, info):
        (self.dir / "sync.json").write_text(json.dumps({**info, "fingerprint": self.fingerprint()}), encoding="utf-8")

    def unsynced(self):
        has_labels = any(self.labels.get(r) for r in self.labels)
        return has_labels and self.sync_info().get("fingerprint") != self.fingerprint()


# ----------------------------------------------------------------------------------------------------------------------
# Sync: upload the CSVs, then load every label file of the Volume into audit_labels
# ----------------------------------------------------------------------------------------------------------------------


def _sql_literal(v):
    return "NULL" if v is None else "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


def audit_labels_sql(rows, table="audit_labels"):
    """One statement that replaces `table` with `rows` (the tuples of `labeller.pair_rows`): the `ingest` result."""
    cols = (
        "CAST(pair_key AS STRING) AS pair_key, CAST(label AS STRING) AS label, CAST(round_id AS STRING) AS round_id, "
        "CAST(labelled_at AS TIMESTAMP) AS labelled_at, CAST(source_file AS STRING) AS source_file"
    )
    alias = "AS t(pair_key, label, round_id, labelled_at, source_file)"
    head = f"CREATE OR REPLACE TABLE {table} AS SELECT {cols} FROM VALUES"
    if not rows:
        return f"{head} (NULL, NULL, NULL, NULL, NULL) {alias} WHERE 1 = 0"

    def lit(x):
        return _sql_literal(x.isoformat(sep=" ", timespec="milliseconds") if hasattr(x, "isoformat") else x)

    values = ", ".join("(" + ", ".join(lit(x) for x in r) + ")" for r in rows)
    return f"{head} {values} {alias}"


SELF_AGREEMENT_SQL = """
SELECT count(*) AS n, count_if(x.label = y.label) AS same
FROM audit_labels x JOIN audit_labels y ON x.pair_key = y.pair_key AND x.round_id = 'r1' AND y.round_id = 'r2'
""".strip()


def sync(store, cli, volume_dir, catalog, schema, warehouse, tag=None, say=print):
    """Upload the label files, ingest the Volume's label folder into `audit_labels`, and report the self-agreement.

    Safe to repeat: the upload replaces the file, and the table is rebuilt from the folder each time, as notebook 02 does.
    """
    files = store.files()
    if not files:
        raise CliError("there are no labels to sync yet. Fix: label a pair first.")
    uploaded = []
    for round_id, path in sorted(files.items()):
        name = store.mode.remote_name(round_id, tag)
        cli.fs_cp(str(path), volume_path(volume_dir, "labels", name))
        uploaded.append(name)
        say(f"... uploaded {name}")
    with tempfile.TemporaryDirectory() as tmp:
        cli.fs_cp(volume_path(volume_dir, "labels"), tmp, recursive=True)
        rows = labeller.pair_rows(tmp)  # the same reading and the same latest-wins rule as notebook 02's ingest
    cli.sql(warehouse, audit_labels_sql(rows), catalog, schema)
    _, agree = cli.sql(warehouse, SELF_AGREEMENT_SQL, catalog, schema)
    n, same = (int(agree[0][0]), int(agree[0][1])) if agree else (0, 0)
    result = {
        "uploaded": uploaded,
        "rows": len(rows),
        "table": f"{catalog}.{schema}.audit_labels",
        "self_agreement": {"n": n, "same": same, "share": (same / n) if n else None},
        "at": now_iso(),
    }
    say(f"... audit_labels: {len(rows)} labels" + (f"; self-agreement {same} of {n} ({same / n:.0%})" if n else ""))
    store.mark_synced(result)
    return result


# ----------------------------------------------------------------------------------------------------------------------
# The page server
# ----------------------------------------------------------------------------------------------------------------------


class App:
    """The state the page shows, and what its buttons do."""

    def __init__(self, payload, store, sync_fn, token):
        self.payload, self.store, self.sync_fn, self.token = payload, store, sync_fn, token
        self.pairs = payload["pairs"]
        self.lock = threading.RLock()
        self.shutdown = None  # set by `serve`

    def _plan(self):
        return label_queue.plan(self.pairs, {r: self.store.keys(r) for r in (label_queue.ROUND_1, label_queue.ROUND_2)})

    def _orders(self):
        return {
            r: [p["pair_key"] for p in label_queue.round_pairs(self.pairs, r)]
            for r in (label_queue.ROUND_1, label_queue.ROUND_2)
        }

    def state(self):
        with self.lock:
            plan = self._plan()
            cur = plan["current"]
            answers = {p["pair_key"]: self.store.get(cur, p["pair_key"]) for p in plan["items"]}
            items = [label_queue.public(p) for p in plan["items"]]
            for it in items:
                a = answers[it["pair_key"]]
                it["label"] = a[0] if a else None
            r = plan["rounds"]
            remaining = r[cur]["total"] - r[cur]["done"]
            later = r[label_queue.ROUND_2]["total"] if cur == label_queue.ROUND_1 else 0
            pace = self.store.pace()
            info = self.store.sync_info()
            return {
                "mode": self.store.mode.kind,
                "round": cur,
                "complete": plan["complete"],
                "rounds": r,
                "items": items,
                "remaining": remaining,
                "later": later,
                "eta_s": round((remaining + later) * pace),
                "pace_s": round(pace, 1),
                "unsynced": self.store.unsynced(),
                "last_sync": {k: info.get(k) for k in ("at", "rows", "uploaded", "self_agreement")} if info else None,
                "source": self.payload.get("source"),
                "queue_at": self.payload.get("generated_at"),
                "state_dir": str(self.store.dir),
            }

    def label(self, round_id, pair_key, label):
        with self.lock:
            plan = self._plan()
            if round_id != plan["current"]:
                raise ValueError(f"round {round_id} is not the open round ({plan['current']}). Fix: reload the page.")
            order = [p["pair_key"] for p in plan["items"]]
            if pair_key not in order:
                raise ValueError(f"pair {pair_key} is not in round {round_id}.")
            self.store.set(round_id, pair_key, label, order)
            return self.state()

    def undo(self):
        with self.lock:
            self.store.undo(self._orders())
            return self.state()

    def do_sync(self):
        with self.lock:
            return self.sync_fn()

    def quit(self, sync_first=True):
        out = None
        if sync_first and self.store.unsynced():
            out = self.do_sync()
        if self.shutdown:
            threading.Thread(target=self.shutdown, daemon=True).start()
        return {"synced": out}


def make_handler(app):
    class Handler(http.server.BaseHTTPRequestHandler):
        server_version = "label-app"

        def log_message(self, *a):  # quiet
            pass

        def _host_ok(self):
            host = (self.headers.get("Host") or "").split(":")[0]
            return host in ("127.0.0.1", "localhost")

        def _send(self, code, body, ctype="application/json"):
            data = (
                body
                if isinstance(body, bytes)
                else (body if isinstance(body, str) else json.dumps(body)).encode("utf-8")
            )
            self.send_response(code)
            self.send_header("Content-Type", ctype + "; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def _authed(self):
            return self._host_ok() and self.headers.get("X-Token") == app.token

        def do_GET(self):
            path = self.path.split("?")[0]
            if not self._host_ok():
                return self._send(403, {"error": "bad host"})
            if path == "/":
                page = PAGE.read_text(encoding="utf-8").replace("__TOKEN__", app.token)
                return self._send(200, page, "text/html")
            if path == "/api/state":
                return self._send(200, app.state()) if self._authed() else self._send(403, {"error": "forbidden"})
            self._send(404, {"error": "not found"})

        def do_POST(self):
            if not self._authed():
                return self._send(403, {"error": "forbidden"})
            n = int(self.headers.get("Content-Length") or 0)
            try:
                body = json.loads(self.rfile.read(n) or b"{}")
                path = self.path.split("?")[0]
                if path == "/api/label":
                    return self._send(200, app.label(body.get("round"), body.get("pair_key"), body.get("label")))
                if path == "/api/undo":
                    return self._send(200, app.undo())
                if path == "/api/sync":
                    return self._send(200, {"sync": app.do_sync(), "state": app.state()})
                if path == "/api/quit":
                    return self._send(200, app.quit(sync_first=bool(body.get("sync", True))))
                self._send(404, {"error": "not found"})
            except (ValueError, CliError, OSError) as e:
                self._send(400, {"error": str(e)})

    return Handler


def serve(app, host="127.0.0.1", port=8765, open_browser=True, say=print):
    """Serve the page on loopback until the page quits or Ctrl-C. Returns the server's address."""
    if host != "127.0.0.1":
        raise ValueError("the labeller serves 127.0.0.1 only")
    try:
        httpd = http.server.ThreadingHTTPServer((host, port), make_handler(app))
    except OSError:
        httpd = http.server.ThreadingHTTPServer((host, 0), make_handler(app))
    app.shutdown = httpd.shutdown
    url = f"http://127.0.0.1:{httpd.server_address[1]}/"
    say(f"... labelling page: {url}   (Ctrl-C quits)")
    if open_browser:
        threading.Timer(0.3, webbrowser.open, args=(url,)).start()
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()
    return url


# ----------------------------------------------------------------------------------------------------------------------
# The command line
# ----------------------------------------------------------------------------------------------------------------------


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Label the audit pairs of notebook 02 in a local page.")
    ap.add_argument(
        "--profile",
        default=os.environ.get("DATABRICKS_CONFIG_PROFILE"),
        help="Databricks CLI profile (never chosen for you)",
    )
    ap.add_argument("--catalog", default=DEFAULT_CATALOG)
    ap.add_argument("--schema", default=DEFAULT_SCHEMA)
    ap.add_argument(
        "--volume-dir", help="the example's Volume folder (default /Volumes/<catalog>/<schema>/data/chicago-transport)"
    )
    ap.add_argument("--warehouse", help="SQL warehouse id (default: find a serverless one, or create a small one)")
    ap.add_argument("--state-dir", help=f"where labels are saved (default {DEFAULT_STATE_DIR})")
    ap.add_argument("--mode", default="pairs", choices=["pairs", "points"])
    ap.add_argument("--refresh", action="store_true", help="pull the pairs again instead of using the saved copy")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--no-browser", action="store_true")
    ap.add_argument("--no-sync-on-exit", action="store_true", help="do not sync when you quit with Ctrl-C")
    ap.add_argument("--tag", help="test runs: the Volume file is labels_pair_<tag>.csv and the state is kept apart")
    args = ap.parse_args(argv)
    if not args.profile:
        ap.error("--profile is required (the app never picks one for you).")
    args.volume_dir = args.volume_dir or f"/Volumes/{args.catalog}/{args.schema}/data/chicago-transport"
    if args.tag:
        args.state_dir = args.state_dir or str(DEFAULT_STATE_DIR / f"test-{args.tag}")
    args.state_dir = Path(args.state_dir or DEFAULT_STATE_DIR).expanduser()
    return args


def load_queue(args, cli, say=print):
    """The queue, from the saved copy in the state dir, or pulled (and saved) when there is none or `--refresh`."""
    cache = args.state_dir / "queue.json"
    if cache.exists() and not args.refresh:
        payload = label_queue.check_payload(json.loads(cache.read_text(encoding="utf-8")))
        say(
            f"... queue: {len(payload['pairs'])} pairs saved on {payload.get('generated_at')} (--refresh pulls them again)"
        )
        return payload
    payload = pull_queue(cli, args.volume_dir, args.catalog, args.schema, args.warehouse, say=say)
    args.state_dir.mkdir(parents=True, exist_ok=True)
    cache.write_text(json.dumps(payload), encoding="utf-8")
    return payload


def main(argv=None, runner=None):
    args = parse_args(argv)
    if args.mode == "points":
        print(
            "Points mode is not built yet: it needs a PointMode with the chip images, click-to-place and the "
            "labels_point_<round>.csv columns (see PairMode in this file). Use --mode pairs."
        )
        return 2
    cli = Cli(args.profile, runner=runner)
    try:
        payload = load_queue(args, cli)
        store = LabelStore(args.state_dir)
        keys = {p["pair_key"] for p in payload["pairs"]}
        stray = [k for r in store.labels.values() for k in r if k not in keys]
        if stray:
            print(
                f"!!! {len(stray)} saved labels are for pairs that are not in this queue (kept in {args.state_dir}). "
                "Check that the queue was not rebuilt."
            )
        wid = {"id": args.warehouse}

        def sync_fn():
            if not wid["id"]:
                wid["id"] = payload.get("warehouse") or pick_warehouse(cli)
            return sync(store, cli, args.volume_dir, args.catalog, args.schema, wid["id"], tag=args.tag)

        app = App(payload, store, sync_fn, secrets.token_urlsafe(16))
        s = app.state()
        print(
            f"... round {s['round']}: {s['rounds'][s['round']]['done']} of {s['rounds'][s['round']]['total']} labelled; "
            f"labels are saved in {args.state_dir}"
        )
        start = time.time()
        try:
            serve_url = serve(app, port=args.port, open_browser=not args.no_browser)
        except KeyboardInterrupt:
            serve_url = None
        if store.unsynced() and not args.no_sync_on_exit:
            print("... syncing the labels before quitting")
            try:
                app.do_sync()
            except (CliError, ValueError, OSError) as e:
                print(
                    f"!!! sync failed: {e}\n    Your labels are safe in {args.state_dir}; run the app again and press Sync."
                )
                return 1
        print(f"... done after {int(time.time() - start)}s; {serve_url or 'quit'}")
        return 0
    except (CliError, ValueError) as e:
        print(f"!!! {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
