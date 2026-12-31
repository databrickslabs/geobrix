#!/usr/bin/env python3
"""Check an executed notebook's outputs, and optionally the tables it wrote.

    python3 check_outputs.py <notebook.ipynb> [--min-images N] [--expect TEXT]... [--forbid TEXT]... [--sql STATEMENT]...
                             [--profile P --warehouse WAREHOUSE_ID]

The notebook passes when

* no cell has an error output,
* it holds at least `--min-images` image outputs (PNG, JPEG, GIF or SVG, or HTML with an embedded `data:image`),
* every `--expect TEXT` appears in the text of some output (printed text, plain-text results, HTML), never in the
  source or markdown cells (a word of the code is not a result), and
* no `--forbid TEXT` appears in the text of any output (a path of a workspace user, a warning), and
* every `--sql STATEMENT` returns one row whose boolean column `ok` is true, run on the SQL warehouse through the
  Databricks CLI with the named profile (the CLI is never asked to log in; an expired login is a failed check).

Exit status 0 when every check passes, 1 otherwise; each check prints one PASS or FAIL line with its evidence.
"""

import argparse
import json
import subprocess
import sys
import time

IMAGE_MIMES = ("image/png", "image/jpeg", "image/gif", "image/svg+xml")


def _text(value):
    return "".join(value) if isinstance(value, list) else (value or "")


def collect(nb):
    """From a notebook dict: the error outputs, the image count and the text of all outputs."""
    errors, images, texts = [], 0, []
    for i, cell in enumerate(nb.get("cells", [])):
        if cell.get("cell_type") != "code":
            continue
        for out in cell.get("outputs", []):
            kind = out.get("output_type")
            if kind == "error":
                errors.append((i, out.get("ename", "Error"), out.get("evalue", "")))
            elif kind == "stream":
                texts.append(_text(out.get("text")))
            elif kind in ("display_data", "execute_result"):
                data = out.get("data", {})
                html = _text(data.get("text/html"))
                if any(m in data for m in IMAGE_MIMES) or "data:image/" in html:
                    images += 1
                texts.extend([_text(data.get("text/plain")), html])
    return errors, images, "\n".join(texts)


def check_notebook(path, min_images=0, expect=(), forbid=()):
    """The notebook checks as `[(ok, message)]`."""
    with open(path, encoding="utf-8") as f:
        nb = json.load(f)
    errors, images, text = collect(nb)
    results = []
    if errors:
        results.append((False, "error outputs: " + "; ".join(f"cell {i} {n}: {v[:120]}" for i, n, v in errors)))
    else:
        results.append((True, "no error outputs"))
    results.append((images >= min_images, f"{images} image output(s), need at least {min_images}"))
    for e in expect:
        results.append((e in text, f"output text contains {e!r}"))
    for f_ in forbid:
        results.append((f_ not in text, f"output text lacks {f_!r}"))
    return results


def databricks_api(method, path, payload, profile):
    """One Databricks REST call through the CLI; returns the parsed JSON. Never starts a login."""
    cmd = ["databricks", "api", method.lower(), path, "--profile", profile]
    if payload is not None:
        cmd += ["--json", json.dumps(payload)]
    r = subprocess.run(cmd, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=300)
    if r.returncode != 0:
        raise RuntimeError(f"databricks api {method} {path} failed: {(r.stderr or r.stdout).strip()[:300]}")
    return json.loads(r.stdout)


def sql_ok(statement, warehouse, profile, _api=None, _sleep=time.sleep, max_polls=60):
    """Run one SELECT on the warehouse; `(ok, message)`. It must return one row with a boolean column `ok`."""
    api = _api or (lambda m, p, body: databricks_api(m, p, body, profile))
    try:
        r = api(
            "POST",
            "/api/2.0/sql/statements",
            {"warehouse_id": warehouse, "statement": statement, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE"},
        )
        polls = 0
        while r.get("status", {}).get("state") in ("PENDING", "RUNNING") and polls < max_polls:
            _sleep(5)
            r = api("GET", f"/api/2.0/sql/statements/{r['statement_id']}", None)
            polls += 1
    except Exception as e:  # noqa: BLE001 - a failed call is a failed check, with the reason
        return False, f"{statement[:80]!r}: {e}"
    state = r.get("status", {}).get("state")
    if state != "SUCCEEDED":
        err = (r.get("status", {}).get("error") or {}).get("message", state)
        return False, f"{statement[:80]!r}: {state}: {err}"
    cols = [c["name"] for c in r.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = r.get("result", {}).get("data_array", [])
    if len(rows) != 1 or "ok" not in cols:
        return False, f"{statement[:80]!r}: need one row with a column named ok, got {len(rows)} row(s), columns {cols}"
    val = rows[0][cols.index("ok")]
    return str(val).lower() == "true", f"{statement[:80]!r}: ok = {val}"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("notebook")
    ap.add_argument("--min-images", type=int, default=0)
    ap.add_argument("--expect", action="append", default=[])
    ap.add_argument("--forbid", action="append", default=[])
    ap.add_argument("--sql", action="append", default=[])
    ap.add_argument("--profile")
    ap.add_argument("--warehouse")
    a = ap.parse_args(argv)
    if a.sql and not (a.profile and a.warehouse):
        ap.error("--sql needs --profile and --warehouse")
    results = check_notebook(a.notebook, a.min_images, a.expect, a.forbid)
    results += [sql_ok(s, a.warehouse, a.profile) for s in a.sql]
    for ok, msg in results:
        print(("PASS  " if ok else "FAIL  ") + msg)
    failed = sum(1 for ok, _ in results if not ok)
    print(f"{len(results) - failed} of {len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
