"""What land measures once, so that no flow body has to: the eager half of the dataset layer.

A run-once flow body that acts on a table the pipeline itself produces (`.first()`, `.count()`, `collect`) sees that table empty on
its first update, and the flow never runs again. So everything the notebook reads from the first tile or from a count is measured
here, by the land task (which runs before the pipeline and may act on the raw files), and recorded in the part's marker
(`_config.write_staged_marker`): the fitted H3 resolution (02_fit_resolution), the sub-tile side (`retile_px`), the date rule of the
bands, and for HLS the scene count and the partitions of a gridding call. Nothing here is imported by a pipeline file.
"""
from pyspark.sql import functions as F

import _layer as L
from _layer import FailedTilesError, stop_on_failed_tiles


def retile_px(tiles, retile=L.RETILE_PX):
    """The sub-tile side in pixels: `retile`, less for a tile with many bands. A call returns a row for each band and
    cell, so a sub-tile holds retile x retile pixels at most, summed over its bands."""
    first = tiles.where("tile.raster IS NOT NULL").select(F.expr("gbx_rst_numbands(tile)")).limit(1).first()  # not an error tile
    bands = (first[0] if first else None) or 1
    return max(1, min(retile, int((retile ** 2 / bands) ** 0.5)))


def fitted_resolution(tiles, rule="not_larger"):
    """Replaces 02_fit_resolution's `fit` (a collect of `gbx_rst_h3_fitresolution` over one sample tile per dataset). The H3
    resolution of the first tile of `tiles`, or None where there is no tile."""
    row = tiles.limit(1).selectExpr(f"gbx_rst_h3_fitresolution(tile, '{rule}') AS r").first()
    return None if row is None else int(row["r"])


def check_tiles(df, dataset):
    """`df`, the tiles of `dataset`, or a FailedTilesError. A tile with no raster and a `last_error` is a call that failed (a
    memory cap, a missing file), not an empty tile; carried on, it would drop out of the layer without a word. Counts such
    tiles and names one of the errors."""
    err = F.col("tile.metadata").getItem("last_error")
    failed = F.col("tile.raster").isNull() & err.isNotNull()
    r = df.agg(F.count(F.lit(1)).alias("n"), F.sum(F.when(failed, 1).otherwise(0)).alias("bad"),
               F.min(F.when(failed, err)).alias("first_error")).first()
    if r["bad"]:
        raise FailedTilesError(
            f"{dataset}: {r['bad']:,} of {r['n']:,} tiles have no raster. An error: {r['first_error']}. "
            "Fix: resolve that error (over a memory cap, retile the inputs with gbx_rst_retile or use a compute with more "
            "memory; for a missing file, run the land task again), then re-run.")
    return df


def check_spread_key(spark, n=L.FANOUT):
    """The notebook's check in `spread_key`: some key hashes to each of the `n` partitions, or scenes would drop out."""
    assert L.spread_keys(spark, n).count() == n, (
        f"spread_key: no key hashes to some of the {n} partitions, so scenes would drop out. "
        "Fix: lower FANOUT or raise the key range in spread_keys.")


def key_params(tiles, key, scenes=None, rule="not_larger"):
    """The parameters of one key's gridding, measured on its `tiles` (the key's rows of one season): `h3_res`, `retile_px`,
    `band_date_rule`; for an HLS key (`scenes` given) also `n_scenes` and `n_partitions` (`call_partitions`' inputs, as NB03
    counts them). A key with no tile raises: land stages a part whole, so none is a fault."""
    is_hls = key in L.HLS_DATASETS
    res = fitted_resolution(stop_on_failed_tiles(tiles.limit(1), key), rule)
    if res is None:
        raise ValueError(f"{key}: no tile to fit a resolution on. Fix: run the land task for this season, then update again")
    px = L.RETILE_PX if is_hls else retile_px(tiles)  # an NDVI tile has one band; reading it runs its scene
    out = {"h3_res": res, "retile_px": px, "band_date_rule": tiles.select("band_date_rule").first()["band_date_rule"]}
    if is_hls:
        n = scenes.count()
        out.update(n_scenes=n, n_partitions=L.call_partitions(n, px))
    return out
