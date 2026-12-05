"""Vector-tile task: the field map of the predictions, one PMTiles archive on the bundle's volume (notebook `10_score_fields`,
"The field map", and `write_field_archive` of `config_nb`).

It cuts the fields of the map season (the latest season with a NASS yield) coloured by `pred_bu_ac` into vector tiles, zoom 6 to 12,
and writes `<volume>/h3-pixels-crop-yield/tiles/field_yield_pred_v<version>_<run>_<season>.pmtiles`; the name holds the champion's
version and the first 8 characters of its run id, so a new champion never shows an old map. An archive that exists is kept, and once
the new one is there this task's older archives are removed. With no field predictions it prints one line and exits 0.
"""
import argparse
import functools
import json
import math
import os
import re
import sys
from pathlib import Path


def transformations_dir(here=None):
    """The folder of the shared modules (`_config.py`): next to the tiles folder. A job task runs this file with its own folder on
    sys.path and maybe no `__file__`, so the sys.path entries and the working directory are tried too."""
    spots = [Path(here).parent / "transformations"] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p) / "transformations", Path(p).parent / "transformations"]
    for spot in spots:
        if (spot / "_config.py").is_file():
            return str(spot.resolve())
    raise ImportError("transformations/_config.py not found next to the tiles folder. Fix: deploy the whole bundle folder.")


_here = globals().get("__file__")
_shared = transformations_dir(os.path.dirname(os.path.abspath(_here)) if _here else (sys.path[0] if sys.path else None))
if _shared not in sys.path:
    sys.path.insert(0, _shared)

import _champion as Ch  # noqa: E402
import _config as C  # noqa: E402

MIN_Z, MAX_Z, TILE_FEATURES = 6, 12, 6000  # zoom range of the field map; features a tile holds, about
FANOUT = 512  # Serverless parallelism: repartition(FANOUT, column)
OWN_ARCHIVE = re.compile(r"field_yield_pred_v\d+(_[0-9a-f]{8})?_\d{4}\.pmtiles")


def tiles_dir(c):
    """Where the archives go: under the bundle's own volume, whatever raw dir the run shares."""
    return f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}/h3-pixels-crop-yield/tiles"


def archive_path(c, version, run_id, season):
    """`field_yield_pred_v<version>_<first 8 of the run id>_<season>.pmtiles`: a model deleted and registered again restarts at
    version 1, so the version alone is not a name."""
    return f"{tiles_dir(c)}/field_yield_pred_v{version}_{str(run_id)[:8]}_{season}.pmtiles"


def older_archives(names, current):
    """This task's archives among `names` other than `current`, sorted: its name pattern only, so other archives stay."""
    return sorted(n for n in names if OWN_ARCHIVE.fullmatch(n) and n != current)


def write_field_archive(spark, fields_df, column, archive_path, min_z, max_z, tile_features, fanout=FANOUT, force=False):
    """Write the fields of `fields_df` as a PMTiles archive of vector tiles, zoom `min_z` to `max_z`, and return its path.
    `fields_df` has `field_id`, `g` (the field polygon in EPSG:4326) and the numeric `column`; each feature of the archive
    keeps `field_id` and `column`. `st_makevalid` repairs a polygon the tiler would refuse, and a repair that leaves lines or
    points is left out and counted. Each zoom simplifies the polygons to about half a screen pixel. A coarse zoom holds only
    a share of the fields, picked by a hash of `field_id` so that each zoom keeps the fields of the zoom above it, which
    keeps a tile near `tile_features` features. An archive that exists is skipped unless `force`."""
    from pyspark.sql import DataFrame
    from pyspark.sql import functions as F

    if os.path.exists(archive_path) and not force:
        print(f"... {archive_path} exists (kept)")
        return archive_path
    tiles_path = os.path.dirname(archive_path)
    name = os.path.basename(archive_path)[: -len(".pmtiles")]
    stem = re.sub(r"\W+", "_", name)
    os.makedirs(tiles_path, exist_ok=True)
    repaired = fields_df.select("field_id", F.expr("st_makevalid(g)").alias("g"), column)
    fields = repaired.where("st_geometrytype(g) IN ('ST_Polygon', 'ST_MultiPolygon')")
    w, s, e, n, n_fields = fields.agg(F.min(F.expr("st_xmin(g)")), F.min(F.expr("st_ymin(g)")), F.max(F.expr("st_xmax(g)")),
                                      F.max(F.expr("st_ymax(g)")), F.count(F.lit(1))).first()
    n_left_out = repaired.count() - n_fields
    if n_left_out:
        print(f"... {n_left_out:,} fields are left out: their repaired geometry is not a polygon")

    def tiles_over_data(z):
        """The number of zoom-z tiles over the fields' bounding box."""
        tx = lambda lon: int((lon + 180) / 360 * 2 ** z)  # noqa: E731
        ty = lambda lat: int((1 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2 * 2 ** z)  # noqa: E731
        return (tx(e) - tx(w) + 1) * (ty(s) - ty(n) + 1)

    def pyramid_at(z):
        """The tiles of zoom z, one row per field and tile: the fields simplified to half a screen pixel, and at a coarse
        zoom only the share of them that keeps a tile near `tile_features`."""
        keep = min(1.0, tile_features * tiles_over_data(z) / n_fields)
        tol = 180 / (256 * 2 ** z)  # half of a 256-pixel screen pixel, in degrees
        view = f"_{stem}_z{z}"
        fields.where(f"pmod(xxhash64(field_id), 1000000) < {round(keep * 1e6)}") \
              .selectExpr("field_id", column, f"gbx_st_simplifypreservetopology(st_asbinary(g), {tol}) AS geom") \
              .repartition(fanout, "field_id").createOrReplaceTempView(view)
        return spark.sql(f"""SELECT t.z, t.x, t.y, t.mvt_bytes FROM {view},
                             LATERAL gbx_st_asmvt_pyramid(geom, named_struct('field_id', field_id, '{column}', {column}), {z}, {z}, 'fields') t""")

    meta = {"name": name, "vector_layers": [{"id": "fields", "minzoom": min_z, "maxzoom": max_z,
                                             "fields": {"field_id": "String", column: "Number"}}]}
    # One row per field and tile; the writer merges the rows of a tile into one tile. Each write task makes scratch files, so the
    # unions of `fanout` partitions would be thousands of tasks. Repartitioning by tile gives `fanout` tasks, each with whole tiles.
    tiles = (functools.reduce(DataFrame.unionByName, [pyramid_at(z) for z in range(min_z, max_z + 1)])
             .select("z", "x", "y", F.col("mvt_bytes").alias("bytes")).repartition(fanout, "z", "x", "y"))
    print(f"... {n_fields:,} fields, zoom {min_z} to {max_z}; writing {name}.pmtiles")
    tiles.write.format("pmtiles_gbx").mode("overwrite").option("shardZoom", "0").option("fileName", name) \
         .option("metadata", json.dumps(meta)).save(tiles_path)
    print(f"... wrote {archive_path} ({os.path.getsize(archive_path) / 1e6:,.1f} MB)")
    return archive_path


def run_tiles(spark, c, client=None):
    preds = C.qualified(c, "field_yield_pred")
    if not spark.catalog.tableExists(preds):
        print("... no field predictions (score has not written field_yield_pred); tiles skipped")
        return 0
    ids = ", ".join(str(s) for s in c["seasons"])
    labelled = sorted(r["year"] for r in spark.sql(
        f"SELECT DISTINCT year FROM {C.qualified(c, 'nass_county_yield')} WHERE year IN ({ids}) AND yield_bu_ac IS NOT NULL").collect())
    have = sorted(r["season"] for r in spark.sql(f"SELECT DISTINCT season FROM {preds} WHERE pred_bu_ac IS NOT NULL AND season IN ({ids})").collect())
    if not have:
        print("... no field predictions (field_yield_pred has no prediction in the listed seasons); tiles skipped")
        return 0
    map_season = max(labelled) if labelled and max(labelled) in have else max(have)

    if client is None:
        import mlflow
        from mlflow import MlflowClient

        mlflow.set_registry_uri("databricks-uc")
        client = MlflowClient()
    model_name = C.qualified(c, "crop_yield_model")
    champion = Ch.get_champion(client, model_name)
    if champion is None:
        print(f"... no @champion of {model_name}, so the archive has no name to carry; tiles skipped")
        return 0
    scored_by = sorted(str(r["model_version"]) for r in spark.sql(
        f"SELECT DISTINCT model_version FROM {preds} WHERE season = {map_season} AND pred_bu_ac IS NOT NULL").collect())
    assert scored_by == [str(champion.version)], (f"field_yield_pred for {map_season} was made by model version {scored_by}, not by @champion "
                                                  f"version {champion.version}. Fix: run score first, so the archive shows the champion's predictions.")
    path = archive_path(c, champion.version, champion.tags["run_id"], map_season)

    map_fields = spark.sql(f"""
      SELECT p.field_id, st_transform(p.field_poly, 4326) AS g, round(y.pred_bu_ac, 1) AS pred_bu_ac
      FROM {preds} y JOIN {C.qualified(c, 'field_polys')} p USING (field_id, season)
      WHERE y.season = {map_season} AND y.pred_bu_ac IS NOT NULL""")
    C.register_gbx(spark, full=True)
    write_field_archive(spark, map_fields, "pred_bu_ac", path, MIN_Z, MAX_Z, TILE_FEATURES)
    folder = os.path.dirname(path)
    for old in older_archives(os.listdir(folder), os.path.basename(path)):
        mb = os.path.getsize(f"{folder}/{old}") / 1e6
        os.remove(f"{folder}/{old}")
        print(f"... removed the older archive {old} ({mb:,.1f} MB)")
    return 0


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Write the crop-yield field map as a PMTiles archive")
    C.add_cfg_args(p)
    return p.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    a = parse_args(argv)
    return run_tiles(SparkSession.builder.getOrCreate(), C.cfg_from_args(a))


if __name__ == "__main__":
    # A Serverless Python task treats any SystemExit, even 0, as a failure: raise only on a failure code.
    _rc = main()
    if _rc:
        raise SystemExit(_rc)
