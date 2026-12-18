<!-- Generated; do not edit. -->

# Recipes of `geobrix`

Each recipe is an excerpt of code that a GeoBrix test or an executed notebook runs. Sample paths and UPPER_CASE
names (`SAMPLE`, `OUT_DIR`) are placeholders: replace them with your own Volume paths. A function excerpt
leaves out its docstring. The Prerequisites line comes from a scan of the excerpt.

## Register the functions once per session

Source: [`docs/tests/python/installation/verify_installation.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/installation/verify_installation.py) (`REGISTER_PYTHON_INSTALLATION`)

Run by: `docs/tests/python/installation/test_verify_installation.py::test_register_snippet_runs`.

Prerequisites: uses `spark` without defining it; imports `databricks.labs`.

```python
from databricks.labs import gbx

# The gbx_* SQL functions and the *_gbx readers and writers, once per session
gbx.register(spark)
```

## Read a raster and call a function

Source: [`docs/tests/python/quickstart/examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/quickstart/examples.py) (`USE_RASTERX`)

Run by: `docs/tests/python/quickstart/test_examples.py::test_exec_use_rasterx_snippet`.

Prerequisites: uses `spark` without defining it; imports `databricks.labs`, `databricks.labs.gbx.rasterx`.

```python
# Register, load raster, apply RasterX
from databricks.labs import gbx
from databricks.labs.gbx.rasterx import functions as rx
gbx.register(spark)
rasters = spark.read.format("raster_gbx").load("/Volumes/main/default/geobrix_samples/geobrix-examples/nyc/sentinel2/nyc_sentinel2_red.tif")
rasters.select(rx.rst_boundingbox("tile").alias("bbox"), rx.rst_width("tile"), rx.rst_height("tile")).limit(3).show()
```

## Check the install

Source: [`docs/tests/python/installation/verify_installation.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/installation/verify_installation.py) (`VERIFY_PYTHON_INSTALLATION`)

Run by: `docs/tests/python/installation/test_verify_installation.py::test_verify_python_snippet_runs`.

Prerequisites: uses `spark` without defining it; imports `databricks.labs`.

```python
from databricks.labs import gbx

# Register the functions and the lightweight readers
registered = gbx.register(spark)

# Each name maps to the level it runs at
print(len(registered), "functions registered")
print("gbx_rst_boundingbox runs at level", registered["gbx_rst_boundingbox"].level)

# Read the signature of one function
spark.sql("DESCRIBE FUNCTION gbx_rst_boundingbox").show(truncate=False)
```

## Draw two vector layers on one map (VizX)

Source: [`docs/tests/python/api/vizx_layers.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/vizx_layers.py) (`multilayer_static_example`)

Run by: `docs/tests/python/api/test_vizx_layers.py::test_multilayer_static_example`.

Prerequisites: imports `databricks.labs.gbx.vizx`, `geopandas`, `matplotlib`, `shapely`.

```python
def _small_polygon_gdf():
    import geopandas as gpd
    from shapely.geometry import Polygon

    poly = Polygon(
        [(-122.42, 37.76), (-122.40, 37.76), (-122.40, 37.78), (-122.42, 37.78)]
    )
    return gpd.GeoDataFrame({"value": [1]}, geometry=[poly], crs="EPSG:4326")


def _small_point_gdf():
    import geopandas as gpd
    from shapely.geometry import Point

    pts = [Point(-122.42, 37.77), Point(-122.40, 37.76)]
    return gpd.GeoDataFrame({"count": [10, 20]}, geometry=pts, crs="EPSG:4326")


def multilayer_static_example():
    import matplotlib.pyplot as plt

    from databricks.labs.gbx.vizx import plot_static, vector_layer

    plt.close("all")

    gdf_poly = _small_polygon_gdf()
    gdf_pts = _small_point_gdf()

    # Layer order: polygon footprint on the bottom, point sites on top.
    layers = [
        vector_layer(gdf_poly, color="#3388ff", opacity=0.5, label="zones"),
        vector_layer(gdf_pts, color="#e04e2a", label="sites"),
    ]
    ax = plot_static(layers, basemap=False)

    assert ax is not None, "plot_static should return an Axes"
    children = ax.get_children()
    assert len(children) >= 2, f"Expected >=2 artists on the axes, got {len(children)}"
    plt.close("all")
    return ax
```
