"""The per-site crop: one folder a site with its points, its height grids, a shaded relief, its aerial image and a metadata file.

`crop_sql` composes the GeoBrix raster functions over the `site_rasters` table, all sites in one query: the DSM, DTM and
nDSM as Cloud Optimized GeoTIFFs (`gbx_rst_cog_convert`), a shaded relief of the DSM as PNG (`gbx_rst_hillshade`,
`gbx_rst_asformat`), and the NAIP chip as a COG and as a red-green-blue JPEG (`gbx_rst_band`, `gbx_rst_frombands`).
`build_crop` writes one site's bytes to its folder, the points as LAZ through the `lidar_gbx` writer, and `meta.json`.

The `lidar_gbx` writer writes `x`, `y` and `z` today; the full point attributes stay queryable in the table `site_points`,
and the metadata says so.
"""
import datetime as _dt
import json
import os

PATH_KEYS = ("laz_path", "dsm_path", "dtm_path", "ndsm_path", "hillshade_path", "naip_cog_path", "naip_jpg_path", "meta_path")
RASTER_FILES = {"dsm": "dsm.tif", "dtm": "dtm.tif", "ndsm": "ndsm.tif", "hillshade": "hillshade.png"}
NAIP_FILES = {"cog": "naip.tif", "jpg": "naip.jpg"}
CREDITS = ("Elevation: USGS 3D Elevation Program (3DEP)", "Imagery: USDA Farm Service Agency, NAIP")


def crop_sql(table="site_rasters"):
    """SQL giving, per site of `table`, the bytes of each crop file: `dsm_cog`, `dtm_cog`, `ndsm_cog`, `hillshade_png`,
    `naip_cog` and `naip_jpg` (NULL for a site with no NAIP chip)."""
    def layer(name):
        return f"(SELECT site_id, tile FROM {table} WHERE layer = '{name}')"
    return f"""
SELECT d.site_id,
       gbx_rst_cog_convert(d.tile).raster AS dsm_cog,
       gbx_rst_cog_convert(t.tile).raster AS dtm_cog,
       gbx_rst_cog_convert(n.tile).raster AS ndsm_cog,
       gbx_rst_asformat(gbx_rst_hillshade(d.tile), 'PNG').raster AS hillshade_png,
       gbx_rst_cog_convert(a.tile).raster AS naip_cog,
       gbx_rst_asformat(gbx_rst_frombands(array(gbx_rst_band(a.tile, 1), gbx_rst_band(a.tile, 2), gbx_rst_band(a.tile, 3))), 'JPEG').raster
           AS naip_jpg
FROM {layer('dsm')} d
JOIN {layer('dtm')} t USING (site_id)
JOIN {layer('ndsm')} n USING (site_id)
LEFT JOIN {layer('naip')} a USING (site_id)
""".strip()


def _write(path, data):
    with open(path, "wb") as fh:
        fh.write(bytes(data))
    return path


def build_crop(site, rasters, naip_tile, points_df, out_dir):
    """Write the crop of one site to `out_dir` and return the path of each file (`PATH_KEYS`; NAIP paths None without a chip).

    `site` holds the site's facts for the metadata: `site_id`, `site_h3_15`, `name`, `site_class`, `lon`, `lat`, `utm_epsg`,
    `workunit`, `project`, `ql`, `p_method`, `density_m2`, `window_half_m`, `naip_year`, `naip_gsd_m` and `passes` (dicts with
    `pass_id`, `start_local`, `duration_s`, `lot_points`). `rasters` holds the bytes `dsm`, `dtm`, `ndsm` (COG) and
    `hillshade` (PNG); `naip_tile` the bytes `cog` and `jpg`, or None. `points_df` is a Spark DataFrame of the site's points
    with `x`, `y`, `z` in its UTM zone.
    """
    missing = [k for k in RASTER_FILES if rasters.get(k) is None]
    if missing:
        raise ValueError(f"site {site['site_id']}: no bytes for {missing}. Fix: build the site's rasters (site_rasters) first.")
    os.makedirs(out_dir, exist_ok=True)
    (points_df.select("x", "y", "z").write.format("lidar_gbx").option("singleFile", "true").option("fileName", "points")
     .mode("overwrite").save(out_dir))
    paths = {"laz_path": os.path.join(out_dir, "points.laz")}
    if not os.path.exists(paths["laz_path"]):
        raise RuntimeError(f"site {site['site_id']}: the lidar_gbx writer left no points.laz in {out_dir}.")
    for k, name in RASTER_FILES.items():
        paths[f"{k}_path"] = _write(os.path.join(out_dir, name), rasters[k])
    has_naip = naip_tile is not None and naip_tile.get("cog") is not None
    paths["naip_cog_path"] = _write(os.path.join(out_dir, NAIP_FILES["cog"]), naip_tile["cog"]) if has_naip else None
    paths["naip_jpg_path"] = (_write(os.path.join(out_dir, NAIP_FILES["jpg"]), naip_tile["jpg"])
                              if has_naip and naip_tile.get("jpg") is not None else None)
    epsg = int(site["utm_epsg"])
    meta = {
        "site_id": str(site["site_id"]),
        "site_h3_15": str(site["site_h3_15"]) if site.get("site_h3_15") is not None else None,
        "name": site.get("name"),
        "site_class": site.get("site_class"),
        "lon": site.get("lon"),
        "lat": site.get("lat"),
        "crs": f"EPSG:{epsg}",
        "window_half_m": site.get("window_half_m"),
        "lidar": {"workunit": site.get("workunit"), "project": site.get("project"), "ql": site.get("ql"), "method": site.get("p_method"),
                  "density_points_m2": site.get("density_m2")},
        "passes": [{k: p.get(k) for k in ("pass_id", "start_local", "duration_s", "lot_points")} for p in site.get("passes") or []],
        "naip": {"year": site.get("naip_year"), "gsd_m": site.get("naip_gsd_m")} if has_naip else None,
        "laz": (f"points.laz holds x, y and z only, in EPSG:{epsg} metres. The class, intensity and GPS time of every point are in the "
                "table site_points."),
        "files": sorted(os.path.basename(p) for k, p in paths.items() if p is not None),
        "credits": list(CREDITS),
        "built_at": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    paths["meta_path"] = os.path.join(out_dir, "meta.json")
    with open(paths["meta_path"], "w") as fh:
        json.dump(meta, fh, indent=1)
    return {k: paths[k] for k in PATH_KEYS}
