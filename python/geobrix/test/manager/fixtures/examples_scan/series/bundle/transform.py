"""A pipeline module; this docstring mentions gbx_rst_rotation and must not count."""

from databricks.labs.gbx.rasterx import functions as rx


def silver(df):
    return df.selectExpr("gbx_rst_pixelwidth(tile) AS pw").select(
        rx.rst_pixelheight("tile")
    )
