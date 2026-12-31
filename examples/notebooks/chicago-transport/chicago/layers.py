"""The public layers and files the series reads, each resolved once from its publisher and recorded here with the date.

Each ArcGIS layer is a `(service_root, layer)` pair, the two arguments of `ArcGisFeatureDownloader(service_root, layer)`:
the downloader adds the layer number itself, so a service root that already ends in `/0` would ask for `/0/0`.
A Socrata dataset is a `(domain, dataset_id)` pair, the first two arguments of `chicago.socrata.fetch`.

Read 2026-12-29 (ArcGIS Online search `title:"<name>" owner:USDOT_BTS`, the CMAP item JSON, the Socrata catalog
API). Layer sizes on that day are in the comments, so a changed count is a change in the publisher's data.
"""

_NTAD = "https://services.arcgis.com/xOi1kZaI0eWDREZv/arcgis/rest/services"

# U.S. DOT Bureau of Transportation Statistics, National Transportation Atlas Database (US government work)
NTAD_TRUCK_STOP_PARKING = (
    f"{_NTAD}/NTAD_Truck_Stop_Parking/FeatureServer",
    0,
)  # 1,915 sites; item fff36e0c37c748a5a1773b5784d4d9a5
NTAD_NBI = (
    f"{_NTAD}/NTAD_National_Bridge_Inventory/FeatureServer",
    0,
)  # 624,193 bridges; item bd1b6ee967134ea68fac351cef461b5e
NTAD_FAF5_LINKS = (f"{_NTAD}/NTAD_Freight_Analysis_Framework_Network_Links/FeatureServer", 0)  # 487,394 links

# USGS 3D Elevation Program index: layer 8 is "Lidar Point Cloud" (workunits, flight dates, quality level, EPT links)
USGS_3DEP_INDEX = ("https://index.nationalmap.gov/arcgis/rest/services/3DEPElevationIndex/MapServer", 8)

# The lidar projects on the public `usgs-lidar-public` bucket: one feature per Entwine Point Tile project
# (`name`, `url` of its ept.json). The project name is the folder `LidarDownloader` reads.
USGS_LIDAR_RESOURCES = "https://raw.githubusercontent.com/hobuinc/usgs-lidar/master/boundaries/resources.geojson"

# CMAP traffic analysis zones (2017): 3,632 zones and 17,418 subzones; the join key to the trip tables is `zone17`
_CMAP = "https://services5.arcgis.com/LcMXE3TFhi1BSaCY/arcgis/rest/services"
CMAP_ZONES17 = (f"{_CMAP}/Traffic_Analysis_Zone_Geography_2017/FeatureServer", 0)
CMAP_SUBZONES17 = (f"{_CMAP}/Trip_Generation_Zone_Subzone_Geography_2017/FeatureServer", 0)

# City of Chicago data portal
CHICAGO_LICENCES = ("data.cityofchicago.org", "r5kz-chrr")  # business licences
CHICAGO_HEIGHT_LIMITS = ("data.cityofchicago.org", "nc38-56x2")  # height and weight limits for trucks, 1,808 rows
# Transportation Network Providers (ride-hail) trips: one dataset per period, the newest is 2025 onward (169 million rows;
# filter with `where` and aggregate with `select` and `group`, never page the whole dataset)
CHICAGO_RIDEHAIL = ("data.cityofchicago.org", "6dvr-xwnh")
CHICAGO_RIDEHAIL_BY_PERIOD = {
    "2018-2022": ("data.cityofchicago.org", "m6dm-c72p"),
    "2023-2024": ("data.cityofchicago.org", "n26f-ihde"),
    "2025-": CHICAGO_RIDEHAIL,
}

# FHWA / ORNL Freight Analysis Framework 5.7.1 origin-destination flows, 2018-2024 (one 192 MB zip, one CSV in it).
# Columns include dms_orig, dms_dest (FAF zone codes, 171 is Chicago), dms_mode, sctg2, tons_YYYY, value_YYYY.
FAF5_OD_URL = "https://faf.ornl.gov/faf5/Data/Download_Files/FAF5.7.1_2018-2024.zip"
FAF5_OD_MEMBER = "FAF5.7.1_2018-2024.csv"

# FHWA FAF5 highway assignment results, 2022: the daily truck trips of each link of the FAF5 network (556 MB zip, tables of single-unit, combination and all trucks).
FAF5_HA_URL = "https://ops.fhwa.dot.gov/freight/freight_analysis/faf/faf_highway_assignment_results/FAF5_2022_HighwayAssignmentResults_04_07_2022.zip"
