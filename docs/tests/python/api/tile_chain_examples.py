"""
Python code examples for rasterx.helpers.tile_chain.
Single source of truth for the tile_chain sections of docs/docs/api/raster-functions.mdx and docs/docs/api/performance.mdx.

JAR-free: the example builds a 4-band GeoTIFF in a temporary folder (rasterio + numpy) and reads it as virtual tiles.
"""


def block_ndvi(row, gbx):
    """Per tile: NoData set, the window read once, NDVI made once, then its 4 x 4 block mean and max."""
    tile = gbx.materialize(gbx.rst_initnodata(row["tile"]))  # read the window once
    ndvi = gbx.rst_ndvi(tile, 1, 4)
    return {
        "ndvi_mean": gbx.rst_resample_to_res(ndvi, 40.0, 40.0, "average"),
        "ndvi_max": gbx.rst_resample_to_res(ndvi, 40.0, 40.0, "max"),
    }


def tile_chain_example(spark, tiles):
    """``tiles``: a DataFrame with an ``id`` and a ``tile`` column. One Python call per batch runs the whole chain."""
    from databricks.labs.gbx.rasterx.helpers import tile_chain

    out = tile_chain(
        tiles,
        block_ndvi,
        {"ndvi_mean": "tile", "ndvi_max": "tile"},
        keep=["id"],
    )
    return out
