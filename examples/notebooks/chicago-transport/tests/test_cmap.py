"""CMAP c26q2: the zip URL, a resumed download, nested trip tables, the time-of-day table and the link modes.

The zips here are tiny files built in the test, shaped like the real one (a stored zip inside a zip).
"""

import io
import zipfile

import pytest

from chicago import cmap

GUIDE = """<html><body><p>Daily truck and external trip time-of-day conversion:</p>
<table><tr><td>Conversion factors</td><td>TOD1</td><td>TOD2</td></tr>
<tr><td>Auto point-of-entry</td><td>0.163</td><td>0.052</td><td>0.127</td><td>0.051</td><td>0.211</td><td>0.133</td><td>0.155</td><td>0.109</td></tr>
<tr><td>Airport auto point-of-entry</td><td>0.163</td><td>0.052</td><td>0.127</td><td>0.051</td><td>0.211</td><td>0.133</td><td>0.155</td><td>0.109</td></tr>
<tr><td>B-plate truck</td><td>0.23</td><td>0.007</td><td>0.016</td><td>0.016</td><td>0.238</td><td>0.165</td><td>0.176</td><td>0.152</td></tr>
<tr><td>Light truck</td><td>0.23</td><td>0.007</td><td>0.016</td><td>0.016</td><td>0.238</td><td>0.165</td><td>0.176</td><td>0.152</td></tr>
<tr><td>Medium truck</td><td>0.23</td><td>0.007</td><td>0.016</td><td>0.016</td><td>0.238</td><td>0.165</td><td>0.176</td><td>0.152</td></tr>
<tr><td>Heavy truck</td><td>0.213</td><td>0.044</td><td>0.121</td><td>0.067</td><td>0.266</td><td>0.121</td><td>0.103</td><td>0.065</td></tr>
<tr><td>Truck point-of-entry</td><td>0.213</td><td>0.044</td><td>0.121</td><td>0.067</td><td>0.266</td><td>0.121</td><td>0.103</td><td>0.065</td></tr></table>
<p>Auto point-of-entry trip SOV value-of-time conversion: VOT1 0.10</p></body></html>"""

MF7 = "p/q/[val],1,2,3\n1,0.0,1.5,0.0\n2,2.0,0.0,0.25\n3,0.0,0.0,0.0\n"


def _stored_zip(members):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_STORED) as z:
        for n, b in members.items():
            z.writestr(n, b)
    return buf.getvalue()


@pytest.fixture
def czip(tmp_path):
    outer = tmp_path / "c26q2_200_2026.zip"
    with zipfile.ZipFile(outer, "w", zipfile.ZIP_STORED) as z:
        z.writestr("data_user_guide.html", GUIDE)
        z.writestr("trips_c26q2_200.zip", _stored_zip({"mf7.csv": MF7, "mf4.csv": MF7.replace("1.5", "9.0")}))
        z.writestr(
            "highwayshp_c26q2_200.zip",
            _stored_zip({"emme_links.shp": b"shp", "emme_links.dbf": b"dbf", "emme_links.prj": b"prj"}),
        )
        z.writestr("highwayshp_ampk_c26q2_200.zip", _stored_zip({"emme_links.shp": b"am"}))
    return str(outer)


def test_zip_url_pattern():
    assert cmap.zip_url(200, 2026).endswith("/c26q2/c26q2_200_2026.zip")
    assert cmap.zip_url(200, 2026).startswith("https://stargishub01.blob.core.windows.net/cmap-arcgis-hub01-blob/")
    assert cmap.zip_url(800, 2050).endswith("c26q2_800_2050.zip")
    with pytest.raises(ValueError):
        cmap.zip_url(200, 2030)
    assert cmap.ITEM_C26Q2 == "a7c835db805e4b54852120fd90aca80a"


def test_a_resumed_download_asks_only_for_the_missing_bytes(tmp_path):
    blob = bytes(range(256)) * 100
    out = tmp_path / "c.zip"
    (tmp_path / "c.zip.part").write_bytes(blob[:7000])
    asked = []

    def _get(url, *, headers=None, data=None):
        a, b = headers["Range"].split("=")[1].split("-")
        asked.append((int(a), int(b)))
        return blob[int(a) : int(b) + 1]

    cmap.fetch("https://x/c.zip", str(out), _get=_get, _head=lambda u: {"Content-Length": str(len(blob))})
    assert out.read_bytes() == blob and asked == [
        (7000, len(blob) - 1)
    ]  # one range from 7,000 to the end (64 MB chunks)


def test_read_trip_table_from_the_nested_zip(czip):
    df = cmap.read_trip_table(czip, "mf7")
    assert df.shape == (3, 3) and df.index.name == "o_zone" and df.columns.name == "d_zone"
    assert df.loc[1, 2] == 1.5 and df.loc[2, 3] == 0.25 and list(df.columns) == [1, 2, 3]
    assert cmap.read_trip_table(czip, "mf4.csv").loc[1, 2] == 9.0
    with pytest.raises(KeyError):
        cmap.read_trip_table(czip, "mf99")


def test_to_long_keeps_the_nonzero_cells(czip):
    long = cmap.to_long(cmap.read_trip_table(czip, "mf7"))
    assert sorted(map(tuple, long[["o_zone", "d_zone", "trips"]].values.tolist())) == [
        (1, 2, 1.5),
        (2, 1, 2.0),
        (2, 3, 0.25),
    ]


def test_tod_factors_from_the_user_guide(czip):
    f = cmap.tod_factors(czip)
    assert list(f) == list(cmap.TOD_CLASSES)
    assert f["Heavy truck"] == [0.213, 0.044, 0.121, 0.067, 0.266, 0.121, 0.103, 0.065]
    assert f["B-plate truck"][0] == 0.23 and len(f["Auto point-of-entry"]) == 8
    assert abs(sum(f["Heavy truck"]) - 1.0) < 0.01


def test_highway_shapefile_unpacks_only_the_daily_zip(czip, tmp_path):
    shp = cmap.highway_shapefile(czip, str(tmp_path / "hw"))
    assert shp.endswith("emme_links.shp") and open(shp, "rb").read() == b"shp"
    assert sorted(p.name for p in (tmp_path / "hw").iterdir()) == ["emme_links.dbf", "emme_links.prj", "emme_links.shp"]


def test_link_modes_say_which_trucks_are_allowed():
    assert cmap.heavy_truck_ok("ASHThmlb") and cmap.heavy_truck_ok("AThmlb")
    assert not cmap.heavy_truck_ok("ASHTlb") and not cmap.heavy_truck_ok("ASH") and not cmap.heavy_truck_ok(None)
    assert cmap.truck_classes("ASHTmlb") == frozenset("blm") and cmap.truck_classes("ASH") == frozenset()


def test_poe_locations_take_the_connector_end_at_the_external_zone():
    import geopandas as gpd
    from shapely.geometry import LineString

    links = gpd.GeoDataFrame(
        {
            "INODE": [3634, 100, 3640],
            "JNODE": [15000, 3640, 15001],
            "geometry": [
                LineString([(700000, 1900000), (700100, 1900000)]),  # starts at the external zone
                LineString([(710100, 1800000), (710000, 1800000)]),  # ends at the external zone
                LineString([(710000, 1800000), (710100, 1800000)]),  # a second connector of the same zone
            ],
        },
        crs="EPSG:26771",
    )
    out = cmap.poe_locations(links)
    assert out["zone"].tolist() == [3634, 3640] and list(out.columns) == ["zone", "lon", "lat"]
    assert out["lon"].between(-90, -86).all() and out["lat"].between(40, 44).all()


def test_poe_locations_can_take_the_road_end_of_the_connector_instead():
    import geopandas as gpd
    from shapely.geometry import LineString

    def one(inode, jnode, coords):
        return gpd.GeoDataFrame({"INODE": [inode], "JNODE": [jnode], "geometry": [LineString(coords)]}, crs="EPSG:26771")

    out_link = one(3634, 15000, [(700000, 1900000), (700100, 1900000)])  # starts at the zone, ends at the road node
    in_link = one(15000, 3634, [(700100, 1900000), (700000, 1900000)])  # the same connector the other way round
    zone_end = cmap.poe_locations(out_link)["lon"].iloc[0]
    road_end = cmap.poe_locations(out_link, end="road")["lon"].iloc[0]
    assert zone_end != road_end, "the two ends of the connector are different places"
    assert cmap.poe_locations(in_link)["lon"].iloc[0] == zone_end
    assert cmap.poe_locations(in_link, end="road")["lon"].iloc[0] == road_end, "the road end does not depend on the direction"
