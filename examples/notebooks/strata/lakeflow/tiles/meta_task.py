"""The metadata of every tileset in the strata tile tables, set again from its published archive: the `tile_meta` task.

Each tile task publishes `<volume>/tiles/<tileset>.pmtiles` with the metadata it built for the tileset (name, description,
attribution, the GeoBrix calls, a legend). That metadata is the tileset's own in its tile table too
(`gbx.tiles.ts.<tileset>.<key>`). A table written before GeoBrix kept metadata per tileset held one set of keys for all of its
tilesets: those of the last tileset written. This task copies each archive's metadata to its tileset with
`gbx_tiles_set_metadata`, so no tile is rendered or written. The legend of a relief layer is the one `relief_task` gives it.
Once every tileset has its own keys, GeoBrix drops the table-wide ones.

It fails before any change when a tileset has no archive, and after the changes unless each tileset reads its own name.

    python tiles/meta_task.py --catalog <catalog> --schema <schema> --volume <volume> [--tables tiles_webp,tiles_png]
"""

import argparse
import json
import os
import sys
import time
from pathlib import Path


def _add_bundle_dirs():
    """Put the bundle folder and its `transformations` folder on sys.path (a job task may have no `__file__`)."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "tiles" / "_relief.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_relief.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
from _bronze import fq  # noqa: E402
from tiles import _relief as RL  # noqa: E402

TABLES = ("tiles_webp", "tiles_png", "tiles_mvt")
# keys an archive's metadata holds that are the slice's extent or the tile-table contract's, not the tileset's metadata
NOT_METADATA = ("bounds", "center", "minzoom", "maxzoom", "encoding", "version", "tile_type", "tile_compression", "time_col", "tileset_col")


def say(msg):
    print(msg, flush=True)


def archive_metadata(path):
    """The metadata JSON of a PMTiles archive, less the keys that are not a tileset's metadata."""
    from pmtiles.reader import MmapSource, Reader

    with open(path, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
    return {k: v for k, v in meta.items() if k not in NOT_METADATA}


def metadata_of(name, path):
    """The metadata to set for one tileset: its archive's, with the legend `relief_task` gives a relief layer."""
    meta = archive_metadata(path)
    if name in RL.BY_NAME:
        from tiles.relief_task import legend_of

        legend = legend_of(name)
        if legend is not None:
            given = json.dumps(legend)
            if meta.get("legend") != given:
                say(f"LEGEND {name}: the archive's differs from relief_task's; relief_task's is set (publish the layer again for the archive)")
            meta["legend"] = given
    return meta


def plan(spark, c, tables, folder):
    """[(table, tileset, metadata)] for every tileset of `tables`, from `<folder>/<tileset>.pmtiles`; refuses, before any change,
    a tileset with no archive."""
    out, missing = [], []
    for short in tables:
        table = fq(c, short)
        if not spark.catalog.tableExists(table):
            say(f"TABLE {table}: not there, skipped")
            continue
        for (name,) in sorted(spark.table(table).select("tileset").distinct().collect()):
            path = f"{folder}/{name}.pmtiles"
            if not os.path.isfile(path):
                missing.append(f"{short}.{name} ({path})")
                continue
            out.append((table, name, metadata_of(name, path)))
    if missing:
        raise RuntimeError(f"no archive for {', '.join(missing)}. Fix: run the publish step of the task that makes each of these tilesets, then this task again.")
    return out


def apply(spark, rows):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_set_metadata

    for table, name, meta in rows:
        t0 = time.time()
        gbx_tiles_set_metadata(spark, table, meta, tileset=name)
        say(f"META {table} {name}: {', '.join(sorted(meta))} ({time.time() - t0:.1f}s)")


def check(spark, rows):
    """Fail unless each tileset reads its own name and every metadata key it was given, and no table keeps table-wide metadata."""
    from databricks.labs.gbx.tiles import _contract as C
    from databricks.labs.gbx.tiles._write import table_properties

    bad = []
    for table in sorted({r[0] for r in rows}):
        props = table_properties(spark, table)
        shared = [k for k in props if k.startswith(C.PROP) and k[len(C.PROP):] not in C._OWN_KEYS and not k.startswith(C.PROP + C.TS)]
        if shared:
            bad.append(f"{table} keeps table-wide metadata {shared}")
        for t, name, meta in rows:
            if t != table:
                continue
            got = C.read_properties(props, name)["metadata"]
            if got.get("name") != name:
                bad.append(f"{table} {name} reads the name {got.get('name')!r}")
            own = C.tileset_prefix(name)
            wrong = [k for k, v in meta.items() if props.get(own + k) != C._dump_metadata(k, v)]
            if wrong:
                bad.append(f"{table} {name}: {wrong} differ from its archive")
            say(f"CHECK {table} {name}: name {got.get('name')!r}, legend {'yes' if 'legend' in got else 'no'}, {len(got)} keys")
    if bad:
        raise RuntimeError("tileset metadata is wrong: " + "; ".join(bad) + ". Fix: read the META lines above and run the task again.")


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--tables", default=",".join(TABLES), help=f"comma list of the tile tables, default {','.join(TABLES)}")
    return ap.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    ns = parse_args(argv)
    c = _config.cfg_from_args(ns)
    tables = [t for t in ns.tables.split(",") if t]
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"USE CATALOG {c['catalog']}")
    spark.sql(f"USE SCHEMA {c['schema']}")
    t0 = time.time()
    rows = plan(spark, c, tables, _config.paths_from(c)["tiles_dir"])
    say(f"PLAN {len(rows)} tilesets in {', '.join(tables)}")
    apply(spark, rows)
    check(spark, rows)
    say(f"DONE in {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
