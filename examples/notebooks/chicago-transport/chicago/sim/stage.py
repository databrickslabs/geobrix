"""Staging of simulation runs for the notebooks: ship the code to the workers, run a list of runs as one task each, skip a stage that is already done.

The calibration notebook (09a) and the simulation notebook (09) both stage runs, so the code is here and not in a cell of each.
"""
import hashlib
import json
import os
import threading
import time

import pandas as pd


class Stager:
    """Runs of one inputs folder. `spark` and `dbutils` are the notebook's; `sim_hours` is only used to print how far the runs are."""

    def __init__(self, spark, dbutils, inp_dir, sim_hours, force=False):
        self.spark, self.dbutils, self.inp_dir, self.sim_hours, self.force = spark, dbutils, inp_dir, sim_hours, force

    def code_digest(self):
        """`(digest, root, files)`: a hash of the files of the `chicago` package, the folder above it and the list of its files."""
        import chicago

        root = os.path.dirname(os.path.dirname(chicago.__file__))
        files = sorted(os.path.relpath(os.path.join(d, f), root) for d, _, fs in os.walk(os.path.dirname(chicago.__file__)) for f in fs if f.endswith(".py"))
        return hashlib.sha1(b"".join(open(os.path.join(root, f), "rb").read() for f in files)).hexdigest()[:10], root, files

    def ship_code(self):
        """Send the `chicago` package to the workers as a zip, so each task imports `chicago.sim` from it."""
        import zipfile

        digest, root, files = self.code_digest()
        path = f"/tmp/chicago_code_{digest}.zip"
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
            for f in files:
                z.write(os.path.join(root, f), f)
        self.spark.addArtifacts(path, pyfile=True)
        print(f"... the code of {len(files)} files goes to the workers as {os.path.basename(path)}")
        return digest

    def inputs_digest(self):
        """A hash of the names and sizes of the input files of this version: the stamp changes when the inputs do."""
        h = hashlib.sha1()
        for dp, _, fs in sorted(os.walk(self.inp_dir)):
            for f in sorted(fs):
                if f.startswith(("_", ".")) or f.endswith(".crc"):
                    continue
                h.update(f"{os.path.relpath(os.path.join(dp, f), self.inp_dir)}:{os.path.getsize(os.path.join(dp, f))}".encode())
        return h.hexdigest()[:10]

    def run_grid(self, rows, out_dir, params, per_row=None, progress_every_s=60):
        """Run the rows as one task each and print the runs done every minute: a run is done when its last file is written."""
        from . import grid

        self.ship_code()
        pj = [json.dumps({**params, **(per_row or {}).get(r["run_id"], {})}) for r in rows]
        pdf = pd.DataFrame(rows).assign(inputs_dir=self.inp_dir, out_dir=out_dir, ix=range(len(rows)), params_json=pj)
        for r in rows:                                 # the files of an earlier run of this id: removed, so the count shows this grid only
            if os.path.exists(f"{out_dir}/{r['run_id']}"):
                self.dbutils.fs.rm(f"{out_dir}/{r['run_id']}", True)
        box = {}
        # one row per partition: the range partitioner puts each distinct ix in its own task, and mapInPandas keeps the rows there
        sdf = self.spark.createDataFrame(pdf).repartitionByRange(len(rows), "ix").drop("ix")

        def go():
            try:
                out = sdf.mapInPandas(grid.map_runs, grid.SCHEMA).toPandas()
                out.attrs = {}                         # Spark Connect leaves its plan metrics in attrs, which parquet cannot store
                box["manifest"] = out
            except Exception as e:  # noqa: BLE001
                box["error"] = e

        th = threading.Thread(target=go)
        t0 = time.time()
        th.start()
        while th.is_alive():
            th.join(progress_every_s)
            done = sum(os.path.exists(f"{out_dir}/{r['run_id']}/interstate.parquet") for r in rows)
            hours = []
            for r in rows:
                try:
                    with open(f"{out_dir}/{r['run_id']}/heartbeat.json") as f:
                        hb = json.load(f)
                    hours.append(self.sim_hours * hb["step"] / hb["n_steps"])
                except (OSError, ValueError):
                    pass
            el = time.time() - t0
            print(f"... runs done {done} of {len(rows)}, {el / 60:.1f} min elapsed"
                  + (f", {done / (el / 60):.2f} runs per minute" if done else "")
                  + (f"; {len(hours)} runs started, at hour {min(hours):.0f} to {max(hours):.0f} of {self.sim_hours}" if hours else "; no run has started a day yet"))
        if "error" in box:
            raise box["error"]
        return box["manifest"], time.time() - t0

    def stage(self, name, rows, out_dir, params, per_row=None):
        """The manifest of `rows`: read from the Volume when a grid with this code, these inputs, parameters and seeds finished there, else run."""
        digest, _, _ = self.code_digest()
        now = json.loads(json.dumps({"rows": [(r["run_id"], r["seed"]) for r in rows], "params": params, "per_row": per_row or {}, "inputs": self.inputs_digest(), "code": digest}))
        stamp = f"{out_dir}/stage_stamp.json"
        if not self.force and os.path.exists(stamp) and json.load(open(stamp)) == now and os.path.exists(f"{out_dir}/manifest.parquet"):
            print(f"... {name}: the {len(rows)} runs are on the Volume already (same code, inputs, parameters and seeds): they are read, not run again")
            return pd.read_parquet(f"{out_dir}/manifest.parquet"), None
        self.dbutils.fs.mkdirs(out_dir)
        manifest, secs = self.run_grid(rows, out_dir, params, per_row)
        bad = manifest[manifest["status"] != "ok"]
        assert bad.empty, (f"{len(bad)} runs failed, the first is {bad.iloc[0]['run_id']}. Fix: read {bad.iloc[0]['out_dir']}/error.txt on the Volume.")
        manifest.to_parquet(f"{out_dir}/manifest.parquet")
        json.dump(now, open(stamp, "w"))
        print(f"... {name}: {len(manifest)} runs in {secs / 60:.1f} min; the largest had {int(manifest['n_agents_peak'].max()):,} vehicles on the road at once")
        return manifest, secs
