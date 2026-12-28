#!/usr/bin/env python3
"""Release gate for `main`: no function, format or behaviour change newer than the package version.

A new function or format carries the `since` of the release that adds it, and a behaviour change carries a `changed`
entry for that release (python/geobrix/src/databricks/labs/gbx/manifest/functions.json). Sage syncs its catalog from
`main` and the public docs deploy from `main`, so nothing about an unreleased version may land there: the release PR
bumps `__version__`, and only then do rows for that version pass. Stdlib only.
"""

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PKG = ROOT / "python" / "geobrix" / "src" / "databricks" / "labs" / "gbx"
FIX = (
    "Fix: new functions and behaviour changes reach main in the release PR, "
    "which bumps __version__; keep them on the integration branch until then"
)


def key(version):
    """A release version as a tuple of ints, so 0.6.10 is newer than 0.6.9."""
    return tuple(int(p) for p in version.split("."))


def package_version(init):
    m = re.search(r'^__version__ = "([^"]+)"', Path(init).read_text(), re.M)
    if not m:
        raise SystemExit(f"{init}: no __version__ found")
    return m.group(1)


def offenders(manifest, version):
    """One line per row whose `since` or `changed[].in` is newer than `version`."""
    limit = key(version)
    out = []
    for kind, name_key in (("functions", "sql_name"), ("datasources", "name")):
        for row in manifest.get(kind, []):
            name = row[name_key]
            if row.get("since") and key(row["since"]) > limit:
                out.append(f"{name}: since {row['since']} > package version {version}")
            for c in row.get("changed", []):
                if key(c["in"]) > limit:
                    out.append(
                        f"{name}: changed in {c['in']} > package version {version}"
                    )
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--manifest", default=str(PKG / "manifest" / "functions.json"))
    ap.add_argument("--init", default=str(PKG / "__init__.py"))
    args = ap.parse_args(argv)
    version = package_version(args.init)
    found = offenders(json.loads(Path(args.manifest).read_text()), version)
    if found:
        print("\n".join(found))
        print(FIX)
        return 1
    print(f"OK: no function, format or change is newer than {version}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
