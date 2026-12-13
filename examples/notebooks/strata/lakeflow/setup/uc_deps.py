"""Stage the wheels the GeoBrix Unity Catalog functions install from, beside the env wheel: the `uc_deps` task of strata_lf_setup.

A Python function in Unity Catalog installs its packages in a sandbox on the SQL warehouse. On some workspaces that sandbox cannot
reach PyPI, and the create fails with `NO_MATCHING_DISTRIBUTION`. The job's own compute can, so this task downloads the wheels the
env wheel pins, for both architectures, and copies them into the folder of the env wheel (`x86_64/`, `aarch64/`, `wheels.txt`).
The raster and serving tasks then install the functions from that folder, with no PyPI (`gbx.uc.install(..., deps="volume")`): they
use it whenever the wheel's folder holds a `wheels.txt`. With `--mode shared` (the default of the dev target) it does nothing.

    python setup/uc_deps.py --wheel /Volumes/<c>/<s>/<v>/<folder>/geobrix-<version>+env6-py3-none-any.whl --mode volume
"""

import argparse
import os
import shutil
import sys
import tempfile
import time


def say(msg):
    print(msg, flush=True)


def staged(folder):
    """True when the folder already holds a staged set: `wheels.txt` and a non-empty folder for each architecture."""
    return os.path.isfile(os.path.join(folder, "wheels.txt")) and all(
        os.path.isdir(os.path.join(folder, a)) and any(n.endswith(".whl") for n in os.listdir(os.path.join(folder, a))) for a in ("x86_64", "aarch64")
    )


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--wheel", required=True, help="the Volume path of the env wheel")
    ap.add_argument("--mode", default="shared", choices=("shared", "volume"))
    ns = ap.parse_args(argv)
    if ns.mode != "volume":
        say("UC-DEPS mode shared: the functions install their packages from PyPI; nothing staged")
        return
    folder = os.path.dirname(ns.wheel)
    if staged(folder):
        say(f"UC-DEPS {folder}: already staged (wheels.txt, x86_64/, aarch64/), kept")
        return
    from databricks.labs.gbx import stage

    t0 = time.time()
    tmp = tempfile.mkdtemp(prefix="gbx-uc-deps-")
    try:
        local_wheel = os.path.join(tmp, os.path.basename(ns.wheel))
        shutil.copyfile(ns.wheel, local_wheel)
        out = os.path.join(tmp, "out")
        stage.download_deps(out, uc=True, wheel=local_wheel, python=sys.executable)
        say(f"UC-DEPS downloaded in {time.time() - t0:.0f}s")
        stage.stage_deps(folder, out)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    if not staged(folder):
        raise SystemExit(f"the wheels were copied but {folder} still lacks wheels.txt or an architecture folder. Fix: read the lines above.")
    say(f"UC-DEPS {folder}: staged in {time.time() - t0:.0f}s; the UC functions install from it without PyPI")


if __name__ == "__main__":
    main()
