#!/usr/bin/env python3
"""Guard: no package version added to ``docs/package-lock.json`` may be younger
than the cooldown (default 7 days).

Why: CI installs through the company JFrog ``db-npm`` registry, whose curation
policy refuses versions newer than the Labs lockdown cooldown (the same reason
``.github/dependabot.yml`` sets ``cooldown: default-days: 7``). A younger version
makes ``npm ci`` fail with ``403 ... forbidden by your security policy`` on the
main-only Deploy documentation job, where nobody sees it before merge.

It checks only name@version entries that are new versus the base lockfile
(``origin/main`` by default), so it stays fast. Publish dates come from
``npm view <name> time --json`` (uses your registry and auth). Regenerate a
lockfile that satisfies it with ``npm install --before=<today minus 8 days>``.

Usage: check-lockfile-age.py [--days N] [--base REF]
Exit 0 = clean, or the registry could not be reached (warns); 1 = too-new version.
"""
import argparse
import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

DOCS = Path(__file__).resolve().parents[1]
LOCK = DOCS / "package-lock.json"


def versions(text):
    out = set()
    for key, pkg in json.loads(text).get("packages", {}).items():
        if key and "version" in pkg:
            out.add((pkg.get("name") or key.split("node_modules/")[-1], pkg["version"]))
    return out


def publish_times(name):
    r = subprocess.run(["npm", "view", name, "time", "--json"], cwd=DOCS,
                       capture_output=True, text=True, timeout=120)
    return json.loads(r.stdout) if r.returncode == 0 and r.stdout.strip() else None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--base", default="origin/main")
    args = ap.parse_args()
    if not LOCK.exists():
        print("lockfile absent; skip")
        return 0
    base = subprocess.run(["git", "show", f"{args.base}:docs/package-lock.json"],
                          cwd=DOCS, capture_output=True, text=True)
    old = versions(base.stdout) if base.returncode == 0 else set()
    new = sorted(versions(LOCK.read_text()) - old)
    if not new:
        print(f"ok: no new lockfile versions vs {args.base}")
        return 0
    cutoff = datetime.now(timezone.utc) - timedelta(days=args.days)
    names = sorted({n for n, _ in new})
    try:
        with ThreadPoolExecutor(16) as ex:
            times = dict(zip(names, ex.map(publish_times, names)))
    except Exception as e:  # registry or npm unavailable: do not block a push
        print(f"warn: could not read publish dates ({e}); skipped")
        return 0
    young, unknown = [], 0
    for name, ver in new:
        stamp = (times.get(name) or {}).get(ver)
        if not stamp:
            unknown += 1
            continue
        if datetime.fromisoformat(stamp.replace("Z", "+00:00")) > cutoff:
            young.append(f"{name}@{ver} ({stamp[:10]})")
    if young:
        print(f"FAIL: {len(young)} lockfile version(s) younger than {args.days} days "
              "(JFrog db-npm refuses them, so `npm ci` 403s in the docs deploy):")
        print("  " + "\n  ".join(young))
        print("Fix: regenerate with  cd docs && rm -rf node_modules package-lock.json && "
              "npm install --before=<today minus 8 days>  then set resolved hosts back to "
              "registry.npmjs.org.")
        return 1
    print(f"ok: {len(new) - unknown} new version(s) all older than {args.days} days"
          + (f" ({unknown} had no publish date)" if unknown else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
