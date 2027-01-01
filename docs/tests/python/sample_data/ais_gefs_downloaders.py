"""Code examples of the AIS and GEFS downloader pages. Snippets are constants (payload only in docs).

Single source of truth for docs/docs/sample-data/ais-downloader.mdx and gefs-downloader.mdx.
Tested by: docs/tests/python/sample_data/test_ais_gefs_downloaders.py, which runs each example with the downloader's
offline seam in place of the network.
"""

AIS_DAY = """import datetime as dt

from databricks.labs.gbx.sample import AisDownloader

# Hurricane Helene in the Gulf of Mexico: cargo ships and tankers, one point per ship every 10 minutes
path = AisDownloader().download(
    dt.date(2024, 9, 26),
    "/Volumes/main/geo/shipping",
    bbox=(-98.0, 18.0, -80.0, 31.0),  # west, south, east, north, in degrees
    vessel_types=range(70, 90),  # AIS ship type codes: 70-79 cargo, 80-89 tanker
    thin_minutes=10,
)
# path is "/Volumes/main/geo/shipping/ais_2024_09_26.parquet"
"""

AIS_READ = """ships = spark.read.parquet("/Volumes/main/geo/shipping/ais_2024_09_26.parquet")
ships.select("MMSI", "BaseDateTime", "LAT", "LON", "VesselType", "geom").show(3, truncate=False)
print(dict(ships.dtypes)["BaseDateTime"])
# timestamp_ntz
"""

GEFS_FILES = """import datetime as dt

from databricks.labs.gbx.sample import GefsDownloader

# Two runs around Hurricane Helene: the control and two members, every 6 hours to 5 days
files = GefsDownloader().download(
    "/Volumes/main/geo/forecast/gefs",
    runs=[dt.datetime(2024, 9, 24, 0), dt.datetime(2024, 9, 25, 0)],
    members=["gec00", "gep01", "gep02"],
    leads=range(0, 121, 6),
)
print(len(files))
# 126
"""

GEFS_READ = """import rasterio

# Each file is a small GRIB2 file: one band for each message you asked for
with rasterio.open(files[0]) as src:
    print(src.count, [src.tags(i)["GRIB_ELEMENT"] for i in range(1, src.count + 1)])
# 4 ['TMP', 'UGRD', 'VGRD', 'PRMSL']
"""
