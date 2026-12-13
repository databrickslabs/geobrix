"""Each source's bronze rows, prepared for the registry and for silver.

A prepared frame has `asset_id`, `feature_id`, the attributes the layer keeps, the lineage columns of bronze (`_source_*`), and
the geometry in its source CRS (`geom_src` and `srid`, see `_geo.py`). The registry counts it as it is. Silver (`to_silver`)
moves it to WGS 84 lon/lat with `st_transform` and repairs it with `st_makevalid`.

Wells: the two regulators publish different schemas, and `harmonise_wells` puts them in one. The field mapping:

| `wells` column | Texas (RRC well locations) | New Mexico (OCD data hub) |
|---|---|---|
| `well_id` | `TX-` and `UNIQID` | `NM-` and `GlobalID` without braces |
| `api` | `42-` and the 8-digit `API` as `CCC-NNNNN`; NULL when `API` is not 8 digits | `id`, already `30-CCC-NNNNN` |
| `state` | `TX` | `NM` |
| `operator` | the name of the operator of the wellbore, by `API`, from the RRC wellbore and P-5 files (`_operators.py`); NULL where the layer has no 8-digit `API` (a permitted location) or the wellbore file has no operator for it | `ogrid_name` |
| `status` | from `GIS_SYMBOL_DESCRIPTION`: Plugged, Permitted, Cancelled, Dry Hole, Shut-in, Unknown when it is NULL, else Active | from `status`: Plugged (Plugged, Zone Plugged, Reclamation Fund), Permitted (New), Cancelled (Cancelled, Never Drilled), Shut-in (Temporary Abandonment), Dry Hole, Unknown when it is NULL, else Active |
| `status_raw` | `GIS_SYMBOL_DESCRIPTION` | `status` |
| `well_type` | `GIS_SYMBOL_DESCRIPTION` | `type` |
| `spud_date` | NULL (the layer carries none) | `spud_date` as a date; NULL for the 1900 and 9999 placeholders (any year outside 1901-2100) |
| `source` | `TX RRC public viewer` | `NM OCD data hub` |
| `geom` | point, EPSG:4326 as published | point, EPSG:4269 as published, moved to 4326 |

Public and trust land: `silver_public_land` is one table of the land a public body holds the surface of, with the same columns for every
owner: `asset_id`, `feature_id`, `owner_class`, `owner_name`, `name`, `state`, `source`, `acres` and `geom`.

| `owner_class` | source | `owner_name` | rows kept |
|---|---|---|---|
| `BLM` | PAD-US fee land, as `silver_federal_land` | the PAD-US manager name (`BLM`) | the BLM surface of New Mexico, dissolved into `blm_surface_nm` |
| `Other federal` | PAD-US fee land, as `silver_federal_land` | the PAD-US manager name (`NPS`, `USFS`, ...) | the other federal features |
| `NM State Trust` | New Mexico State Land Office, trust lands by subdivision | the beneficiary of the surface leases | `OwnCode` 0 (surface) or 2 (surface and subsurface) in the basin window, dissolved by township, range and beneficiary |
| `TX PSF (GLO)` | Texas General Land Office, Permanent School Fund Lands | `Permanent School Fund` | the tracts whose surface the State still owns (`PSF_SURFACE`) |
| `University Lands` | University Lands, sections of the Permanent University Fund | `University of Texas System (Permanent University Fund)` | every section |

The federal rows are read from `silver_federal_land`, so the dissolved BLM polygon is the same one. A tract of the Permanent School Fund whose
surface was sold (a Relinquishment Act, free royalty or surface-sold tract: only the minerals are the State's) is not public land and is left
out; it stays in bronze.
"""

from _geo import GEOM, PRODUCT, SRC_INVALID, SRID, feature_hash, has_geometry, invalid_flag, with_geometry
from pyspark.sql import functions as F

HERO_FEATURE_ID = "blm_surface_nm"
BLM = "BLM"
FEDERAL = "FED"
# The Pecos basin: HUC 1306 (Upper Pecos) and 1307 (Lower Pecos).
PECOS_HUC4 = ("1306", "1307")


def _lineage(df):
    return [F.col(c) for c in df.columns if c.startswith("_source")]


def prep_watersheds(hu4, hu8, hu12, geo=PRODUCT, asset_id="strata.watersheds"):
    """The Pecos basin's watershed boundaries at three levels (HU4, HU8, HU12) as one frame with a `huc_level`."""

    def level(df, n):
        d = with_geometry(df, geo)
        huc = F.col(f"huc{n}").cast("string")
        return d.where(huc.substr(1, 4).isin(*PECOS_HUC4)).select(
            F.lit(asset_id).alias("asset_id"),
            huc.alias("feature_id"),
            F.lit(n).alias("huc_level"),
            huc.alias("huc"),
            F.col("name"),
            F.col("states"),
            F.col("areasqkm").alias("area_sqkm"),
            *_lineage(d),
            invalid_flag(geo).alias(SRC_INVALID),
            F.col(GEOM),
            F.col(SRID),
        )

    return level(hu4, 4).unionByName(level(hu8, 8)).unionByName(level(hu12, 12))


def prep_federal_land(df, geo=PRODUCT, asset_id="strata.federal_land"):
    """Federally managed PAD-US fee land in New Mexico, with the BLM surface dissolved into one feature.

    The 15 BLM features overlap in no area but touch along their edges, and one is 1,000+ parts. Each is repaired with
    `st_makevalid` (a few are not valid as published), then `st_union_agg` merges them in the source CRS (an equal-area
    projection) into one multipolygon, `blm_surface_nm`: the monster polygon. The count of invalid source features is kept in
    `_source_invalid`, so the registry shows the ones the dissolve repaired.
    """
    d = with_geometry(df.withColumn("_fid", feature_hash(df, "fl-")), geo)
    fed = d.where(F.col("Mang_Type") == FEDERAL)
    blm = F.col("Mang_Name") == BLM
    lineage = [c for c in d.columns if c.startswith("_source")]

    def attrs(frame):
        return frame.select(
            F.lit(asset_id).alias("asset_id"),
            F.col("_fid").alias("feature_id"),
            F.col("Own_Type").alias("own_type"),
            F.col("Own_Name").alias("own_name"),
            F.col("Mang_Type").alias("mang_type"),
            F.col("Mang_Name").alias("mang_name"),
            F.col("Unit_Nm").alias("unit_name"),
            F.col("Des_Tp").alias("des_type"),
            F.col("GAP_Sts").alias("gap_status"),
            F.col("GIS_Acres").cast("double").alias("gis_acres"),
            F.col("State_Nm").alias("state"),
            *[F.col(c) for c in lineage],
            invalid_flag(geo).alias(SRC_INVALID),
            F.col(GEOM),
            F.col(SRID),
        )

    rest = attrs(fed.where(~blm | blm.isNull()))
    hero = fed.where(blm & has_geometry(geo)).groupBy().agg(
        geo.union_agg(geo.makevalid(F.col(GEOM))).alias(GEOM),
        F.sum(invalid_flag(geo)).alias(SRC_INVALID),
        F.max(SRID).alias(SRID),
        F.sum(F.col("GIS_Acres").cast("double")).alias("gis_acres"),
        *[F.first(c).alias(c) for c in lineage],
    )
    hero = hero.select(
        F.lit(asset_id).alias("asset_id"),
        F.lit(HERO_FEATURE_ID).alias("feature_id"),
        F.lit(FEDERAL).alias("own_type"),
        F.lit(BLM).alias("own_name"),
        F.lit(FEDERAL).alias("mang_type"),
        F.lit(BLM).alias("mang_name"),
        F.lit("BLM surface, New Mexico (dissolved)").alias("unit_name"),
        F.lit(None).cast("string").alias("des_type"),
        F.lit(None).cast("string").alias("gap_status"),
        "gis_acres",
        F.lit("NM").alias("state"),
        *[F.col(c) for c in lineage],
        F.col(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )
    return rest.unionByName(hero)


# The classes of `silver_public_land.owner_class`.
CLASS_BLM = "BLM"
CLASS_OTHER_FEDERAL = "Other federal"
CLASS_NM_TRUST = "NM State Trust"
CLASS_TX_PSF = "TX PSF (GLO)"
CLASS_UNIVERSITY = "University Lands"
OWNER_CLASSES = (CLASS_BLM, CLASS_OTHER_FEDERAL, CLASS_NM_TRUST, CLASS_TX_PSF, CLASS_UNIVERSITY)

# The New Mexico State Land Office `Benef_Surf` domain (the metadata of `slo_STLStatusCombined`): the beneficiary of the surface leases.
NM_BENEFICIARY = {
    "01": "Common Schools",
    "02": "University of New Mexico",
    "03": "Saline Lands, University of New Mexico",
    "04": "New Mexico State University",
    "05": "Western New Mexico University",
    "06": "New Mexico Highlands University",
    "07": "Northern New Mexico College",
    "08": "Eastern New Mexico University",
    "09": "New Mexico Institute of Mining and Technology",
    "10": "New Mexico Military Institute",
    "11": "New Mexico Boys School",
    "12": "New Mexico Boys School",
    "13": "New Mexico State Hospital",
    "14": "New Mexico Penitentiary",
    "15": "New Mexico School for the Hearing Impaired",
    "16": "New Mexico School for the Visually Handicapped",
    "17": "Charitable, Penal, and Reform",
    "18": "Irrigation Reservoirs",
    "19": "Improvements to the Rio Grande",
    "20": "Capital (Public) buildings",
    "21": "Carrie Tingley Hospital",
    "22": "State Park Commission",
    "23": "Common Schools",
    "24": "Eastern New Mexico University Normal",
    "25": "Territorial normals",
    "26": "New Mexico Schools for Hearing/Visually Handicapped",
    "27": "Common Schools",
    "28": "New Mexico State University",
    "29": "Charitable, Penal, and Reform",
    "30": "New Mexico School for Hearing/Visually Handicapped",
    "31": "New Mexico School for the Hearing Impaired",
    "32": "New Mexico School for the Visually Handicapped",
    "33": "Improvements to the Rio Grande",
    "34": "New Mexico State Hospital",
    "35": "New Mexico Military Institute",
    "36": "New Mexico Miners Colfax Medical Center",
    "37": "New Mexico Western University/Highlands University",
    "38": "New Mexico Penitentiary",
    "39": "Capital (Public) buildings",
    "40": "New Mexico Boys School",
    "41": "New Mexico Institute of Mining and Technology",
    "42": "New Mexico State University",
    "43": "Irrigation Reservoirs",
    "44": "Long term lease",
    "45": "Saline Lands, University of New Mexico",
}
# `OwnCode` of the State Land Office layer: 0 trust surface, 1 trust subsurface, 2 trust surface and subsurface.
NM_SURFACE_OWNCODES = (0, 2)

# The Texas GLO `LandType` codes of a tract whose surface the State owns (the GLO "Land & Lease Mapping Viewer Legend"), with the label shown.
# 01, 02, 03 and 05 are submerged land (rivers, creeks, bays, the Gulf, lakes). The codes the State owns only the minerals of are not
# here: 07 (Relinquishment Act), 08 (free royalty), 15 and 16 (surface sold after 1973) and 28 (hard minerals), and the codes of other
# state agencies (50, 59, 60 and 31, 34, 51 to 56 and 61 to 64) and 99 (the University Lands, a source of its own).
PSF_SURFACE = {
    "01": "Submerged land",
    "02": "Submerged land",
    "03": "Submerged land",
    "05": "Submerged land",
    "04": "School land",
    "12": "Escheated land",
    "13": "Judgment land",
    "14": "Gift land",
    "17": "Surface-only acquisition",
    "18": "Surface and part minerals acquisition",
    "19": "Surface and all minerals acquisition",
    "20": "Undivided interest acquisition",
}
PSF_OWNER = "Permanent School Fund"
UNIVERSITY_OWNER = "University of Texas System (Permanent University Fund)"
SRC_PADUS = "PAD-US 4.1 (USGS)"
SRC_NMSLO = "New Mexico State Land Office, State Trust Lands by Subdivision"
SRC_GLO = "Texas General Land Office, Permanent School Fund Lands"
SRC_UL = "University Lands, The University of Texas System, UL_Section"


def _lookup(mapping, key):
    """A column that is `mapping[key]` (NULL for a key not in it)."""
    return F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])[key]


def prep_nm_trust(df, geo=PRODUCT, asset_id="strata.nm_trust"):
    """The New Mexico State Land Office trust land in the basin window whose surface the trust owns, dissolved by township and range.

    The source holds one polygon for each PLSS subdivision of the State (327,145, 40 acres each). `OwnCode` 0 is trust surface and
    2 is trust surface and subsurface; 1 is the subsurface only and is left out. The window is the basin (`BASIN_BBOX`). The
    subdivisions of one township and range with one beneficiary are repaired with `st_makevalid` and merged with `st_union_agg` in the
    source CRS (UTM zone 13N), so the layer is a few thousand polygons, not tens of thousands of squares. `acres` sums the
    published `Acres_Surf`.
    """
    d = with_geometry(df, geo)
    lineage = [c for c in d.columns if c.startswith("_source")]
    keep = d.where(F.col("OwnCode").isin(*NM_SURFACE_OWNCODES) & has_geometry(geo) & geo.in_basin(F.col(GEOM), F.col(SRID)))
    one = keep.groupBy("Township", "Range", "Benef_Surf").agg(
        geo.union_agg(geo.makevalid(F.col(GEOM))).alias(GEOM),
        F.sum(invalid_flag(geo)).alias(SRC_INVALID),
        F.max(SRID).alias(SRID),
        F.sum(F.col("Acres_Surf").cast("double")).alias("acres"),
        *[F.first(c).alias(c) for c in lineage],
    )
    township = F.concat(F.lit("T"), F.regexp_replace(F.col("Township").substr(1, 3), "^0+", ""), F.col("Township").substr(5, 1))
    rng = F.concat(F.lit("R"), F.regexp_replace(F.col("Range").substr(1, 3), "^0+", ""), F.col("Range").substr(5, 1))
    return one.select(
        F.lit(asset_id).alias("asset_id"),
        F.concat(F.lit("nm-trust-"), F.col("Township"), F.lit("-"), F.col("Range"), F.lit("-"), F.coalesce(F.col("Benef_Surf"), F.lit("na"))).alias("feature_id"),
        F.lit(CLASS_NM_TRUST).alias("owner_class"),
        F.coalesce(_lookup(NM_BENEFICIARY, F.col("Benef_Surf")), F.concat(F.lit("Trust beneficiary "), F.col("Benef_Surf"))).alias("owner_name"),
        F.concat(F.lit("State trust land, "), township, F.lit(" "), rng).alias("name"),
        F.lit("NM").alias("state"),
        F.lit(SRC_NMSLO).alias("source"),
        F.col("acres"),
        *[F.col(c) for c in lineage],
        F.col(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )


def prep_tx_psf(df, geo=PRODUCT, asset_id="strata.tx_psf"):
    """The Texas General Land Office Permanent School Fund tracts whose surface the State owns (`PSF_SURFACE`).

    A tract of another `LandType` is one whose surface was sold: the State holds only the minerals, and the tract is not public land.
    `DeedAcres` is on the largest part of a tract and 0 on the others, so `acres` is measured from the geometry (EPSG:5070).
    """
    d = with_geometry(df.withColumn("_fid", feature_hash(df, "psf-")), geo)
    keep = d.where(F.col("LandType").isin(*PSF_SURFACE) & has_geometry(geo))
    label = _lookup(PSF_SURFACE, F.col("LandType"))
    return keep.select(
        F.lit(asset_id).alias("asset_id"),
        F.col("_fid").alias("feature_id"),
        F.lit(CLASS_TX_PSF).alias("owner_class"),
        F.lit(PSF_OWNER).alias("owner_name"),
        F.concat_ws(" ", label, F.col("ControlNumber")).alias("name"),
        F.lit("TX").alias("state"),
        F.lit(SRC_GLO).alias("source"),
        geo.area_acres(F.col(GEOM), F.col(SRID)).alias("acres"),
        *_lineage(d),
        invalid_flag(geo).alias(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )


def prep_ul_sections(df, geo=PRODUCT, asset_id="strata.ul_sections"):
    """The University Lands sections of the Permanent University Fund in the basin window, each one a section of a block of a county."""
    d = with_geometry(df, geo)
    return d.where(has_geometry(geo)).select(
        F.lit(asset_id).alias("asset_id"),
        F.concat(F.lit("ul-"), F.regexp_replace(F.col("globalid"), "[{}]", "")).alias("feature_id"),
        F.lit(CLASS_UNIVERSITY).alias("owner_class"),
        F.lit(UNIVERSITY_OWNER).alias("owner_name"),
        F.concat(F.lit("Block "), F.col("blocknum"), F.lit(", Section "), F.col("sectionnum"), F.lit(", "), F.initcap(F.col("county")), F.lit(" County")).alias("name"),
        F.lit("TX").alias("state"),
        F.lit(SRC_UL).alias("source"),
        geo.area_acres(F.col(GEOM), F.col(SRID)).alias("acres"),
        *_lineage(d),
        invalid_flag(geo).alias(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )


def federal_as_public_land(federal):
    """The rows of `silver_federal_land` in the columns of `silver_public_land`: BLM, or another federal agency."""
    blm = F.col("mang_name") == CLASS_BLM
    return federal.select(
        "asset_id",
        "feature_id",
        F.when(blm, CLASS_BLM).otherwise(CLASS_OTHER_FEDERAL).alias("owner_class"),
        F.col("mang_name").alias("owner_name"),
        F.col("unit_name").alias("name"),
        "state",
        F.lit(SRC_PADUS).alias("source"),
        F.col("gis_acres").alias("acres"),
        "geom",
    )


def public_land(federal, nm_trust, tx_psf, ul_sections, geo=PRODUCT):
    """`silver_public_land`: the federal rows of silver and the three state and university sources, as prepared frames moved to WGS 84."""
    parts = [to_silver(f, geo, keep=("asset_id",)) for f in (nm_trust, tx_psf, ul_sections)]
    out = federal_as_public_land(federal)
    for p in parts:
        out = out.unionByName(p.select(*out.columns))
    return out


def prep_pipelines(df, geo=PRODUCT, asset_id="strata.pipelines"):
    d = with_geometry(df, geo)
    return d.select(
        F.lit(asset_id).alias("asset_id"),
        F.concat(F.lit("pl-"), F.col("FID").cast("string")).alias("feature_id"),
        F.col("TYPEPIPE").alias("pipeline_type"),
        F.col("Operator").alias("operator"),
        F.col("Status").alias("status"),
        *_lineage(d),
        invalid_flag(geo).alias(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )


def prep_roads(df, geo=PRODUCT, asset_id="strata.roads"):
    """Overture road, rail and water segments. The geometry arrives as GEOMETRY(4326) from the GeoParquet read."""
    return df.select(
        F.lit(asset_id).alias("asset_id"),
        F.col("id").alias("feature_id"),
        F.col("subtype"),
        F.col("class").alias("road_class"),
        F.col("subclass"),
        F.col("names.primary").alias("name"),
        *_lineage(df),
        geo.from_native(F.col("geometry")).alias(GEOM),
        F.lit(4326).alias(SRID),
    ).withColumn(SRC_INVALID, invalid_flag(geo))


def _tx_status(d):
    return (
        F.when(d.isNull(), "Unknown")
        .when(d.contains("Plugged"), "Plugged")
        .when(d == "Permitted Location", "Permitted")
        .when(d.startswith("Canceled"), "Cancelled")
        .when(d == "Dry Hole", "Dry Hole")
        .when(d.startswith("Shut-In"), "Shut-in")
        .otherwise("Active")
    )


def _nm_status(s):
    return (
        F.when(s.isNull(), "Unknown")
        .when(s.startswith("Plugged") | s.startswith("Zone Plugged") | s.startswith("Reclamation"), "Plugged")
        .when(s == "New", "Permitted")
        .when(s.isin("Cancelled", "Never Drilled"), "Cancelled")
        .when(s.startswith("Temporary Abandonment"), "Shut-in")
        .when(s == "Dry Hole", "Dry Hole")
        .otherwise("Active")
    )


def prep_wells_tx(df, geo=PRODUCT, asset_id="strata.wells_tx", operators=None):
    """The Texas wells. `operators` is `operator_by_api` of the wellbore and P-5 files: without it the operator is NULL."""
    d = with_geometry(df, geo)
    api = F.col("API").cast("string")
    api8 = F.when(F.length(api) == 8, api)
    desc = F.col("GIS_SYMBOL_DESCRIPTION")
    if operators is None:
        operator = F.lit(None).cast("string")
    else:
        d = d.join(operators.select(F.col("api").alias("_op_api"), F.col("operator").alias("_op_name")), api8 == F.col("_op_api"), "left")
        operator = F.col("_op_name")
    return d.select(
        F.lit(asset_id).alias("asset_id"),
        F.concat(F.lit("TX-"), F.col("UNIQID").cast("string")).alias("well_id"),
        F.when(F.length(api) == 8, F.concat(F.lit("42-"), api.substr(1, 3), F.lit("-"), api.substr(4, 5))).alias("api"),
        F.lit("TX").alias("state"),
        operator.alias("operator"),
        _tx_status(desc).alias("status"),
        desc.alias("status_raw"),
        desc.alias("well_type"),
        F.lit(None).cast("date").alias("spud_date"),
        F.lit("TX RRC public viewer").alias("source"),
        *_lineage(d),
        invalid_flag(geo).alias(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )


def prep_wells_nm(df, geo=PRODUCT, asset_id="strata.wells_nm"):
    d = with_geometry(df, geo)
    spud = F.substring(F.col("spud_date"), 1, 10)
    year = spud.substr(1, 4).cast("int")
    return d.select(
        F.lit(asset_id).alias("asset_id"),
        F.concat(F.lit("NM-"), F.regexp_replace(F.col("GlobalID"), "[{}]", "")).alias("well_id"),
        F.col("id").alias("api"),
        F.lit("NM").alias("state"),
        F.col("ogrid_name").alias("operator"),
        _nm_status(F.col("status")).alias("status"),
        F.col("status").alias("status_raw"),
        F.col("type").alias("well_type"),
        F.when(year.between(1901, 2100), F.try_to_timestamp(spud, F.lit("yyyy-MM-dd")).cast("date")).alias("spud_date"),
        F.lit("NM OCD data hub").alias("source"),
        *_lineage(d),
        invalid_flag(geo).alias(SRC_INVALID),
        F.col(GEOM),
        F.col(SRID),
    )


def to_silver(prepared, geo=PRODUCT, keep=("asset_id",)):
    """Prepared rows in WGS 84 lon/lat: `st_transform` to 4326, then `st_makevalid`, as `geom`. Lineage columns are dropped.

    A feature with a NULL or empty geometry has nothing to transform and is left out; the registry counts it in `fixes`.
    """
    cols = [c for c in prepared.columns if c not in (GEOM, SRID) and not c.startswith("_source")]
    cols = [c for c in cols if c not in ("asset_id",) or "asset_id" in keep]
    geom = geo.makevalid(geo.to_wgs84(F.col(GEOM), F.col(SRID)))
    return prepared.where(has_geometry(geo)).select(*cols, geom.alias("geom"))


def harmonise_wells(tx_df, nm_df, geo=PRODUCT, operators=None):
    """One `wells` frame from the Texas and New Mexico bronze rows: see the field mapping in the module docstring."""
    both = prep_wells_tx(tx_df, geo, operators=operators).unionByName(prep_wells_nm(nm_df, geo), allowMissingColumns=True)
    return to_silver(both, geo, keep=())
