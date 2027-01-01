"""Code examples of the HRRR and EIA pipeline downloader pages. Snippets are constants (payload only in docs).

Single source of truth for docs/docs/sample-data/hrrr-zarr-downloader.mdx and eia-pipelines-downloader.mdx.
Tested by: docs/tests/python/sample_data/test_energy_downloaders.py, which runs each example with the downloader's
offline seam in place of the network.
"""

HRRR_CUBE = """import datetime as dt

from databricks.labs.gbx.sample import HrrrZarrDownloader

# Winter Storm Uri over the Permian Basin: hourly 2 m temperature and 10 m wind as one cube on a Volume
cube = HrrrZarrDownloader().download(
    "/Volumes/main/geo/energy",
    start=dt.datetime(2021, 2, 13, 0),
    end=dt.datetime(2021, 2, 20, 23),  # both ends inclusive: 192 hourly stores
    bbox=(-104.0, 30.0, -100.0, 33.0),  # west, south, east, north, in degrees
    name="uri_hrrr.zarr",
    spark=spark,  # the notebook's session
)
# cube is "/Volumes/main/geo/energy/uri_hrrr.zarr"; read it with zarr_gbx or gbx_zarr_read
"""

HRRR_READ = """import xarray as xr

# Any Zarr reader opens the cube; its CRS is the spatial_ref variable
ds = xr.open_zarr("/Volumes/main/geo/energy/uri_hrrr.zarr", consolidated=False)
print(ds["TMP"].dims, ds["TMP"].attrs["grid_mapping"])
# ('time', 'y', 'x') spatial_ref
"""

EIA_PIPELINES = """from databricks.labs.gbx.sample import EiaPipelinesDownloader

# The pipeline lines that cross the Permian Basin box, as two GeoJSON files
counts = EiaPipelinesDownloader().download((-104.0, 30.0, -100.0, 33.0), "/Volumes/main/geo/energy/pipelines")
print(counts)
# {'crude_oil_pipelines': 31, 'natural_gas_pipelines': 1229}
"""

EIA_READ = """# Read the lines with the GeoJSON reader
lines = spark.read.format("geojson_gbx").load("/Volumes/main/geo/energy/pipelines")
lines.select("geom_0", "geom_0_srid").show(3)
"""
