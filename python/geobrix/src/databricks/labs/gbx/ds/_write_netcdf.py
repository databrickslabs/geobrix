"""netcdf_gbx writer (DataSource V2). Inverse of the netcdf_gbx reader.

Raster mode: (source, tile) grid tiles -> CF grid NetCDF, one .nc per row.
Serverless-safe: write(iterator) + netCDF4 encode to worker-local temp then
shutil.copyfile to the FUSE path. No Spark-config mutation or JVM/low-level
partition APIs.
"""

from __future__ import annotations

import glob
import os
import shutil
import uuid
from dataclasses import dataclass, field
from typing import Iterator, List, Optional

from pyspark.sql.datasource import DataSourceWriter, WriterCommitMessage
from pyspark.sql.types import StructType

from databricks.labs.gbx._gdal_policy import open_bytes
from databricks.labs.gbx.ds import _scratch
from databricks.labs.gbx.ds.writer import (  # noqa: F401
    _glob_merge_inputs,
    _publish_merged,
)
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_file


def _crs_canonical_str(rasterio_crs) -> Optional[str]:
    """Return the canonical CRS string for a rasterio CRS object.

    Uses crs_to_exact_canonical (an equivalent authority, else WKT) so non-EPSG CRS (ESRI:54008,
    WKT, PROJ4) produce a storable CF crs_wkt/crs_canonical attribute rather
    than being silently dropped when to_epsg() returns None.

    None-safe: returns None when rasterio_crs is None.
    """
    if rasterio_crs is None:
        return None
    from databricks.labs.gbx.core.crs import crs_to_exact_canonical

    return crs_to_exact_canonical(rasterio_crs)


def _write_crs_var(nc, crs_canonical: Optional[str]) -> None:
    """Write a CF grid_mapping 'crs' variable carrying the CRS.

    Writes:
    - ``crs_canonical``: the authority string ("ESRI:54008") or WKT fallback.
      The reader checks this first.
    - ``spatial_epsg``: the EPSG integer when the CRS is an EPSG code.
      Legacy readers that only understand spatial_epsg still work for EPSG CRS.
    - ``crs_wkt``: full WKT of the CRS (CF convention). Parsed by _crs_string
      as fallback for non-EPSG CRS.

    Does nothing when crs_canonical is None.
    """
    if not crs_canonical:
        return
    crs_var = nc.createVariable("crs", "i4")
    crs_var.grid_mapping_name = "latitude_longitude"
    crs_var.crs_canonical = crs_canonical
    # Also store the WKT via rasterio so readers that look for crs_wkt find it.
    try:
        from databricks.labs.gbx.core.crs import authority_srid_of, resolve_crs

        rio_crs = resolve_crs(crs_canonical)
        crs_var.crs_wkt = rio_crs.to_wkt()
        epsg = authority_srid_of(rio_crs)
        if epsg is not None:
            crs_var.spatial_epsg = int(epsg)
    except Exception:
        # Fallback: just store the canonical string; wkt derivation failed.
        pass


@dataclass
class NetcdfCommitMessage(WriterCommitMessage):
    paths: List[str] = field(default_factory=list)
    # singleFile mode: path of this partition's feather fragment in scratch.
    # Empty string means the partition was empty (no rows).
    frag_path: str = ""


def _var_from_source(source: Optional[str]) -> Optional[str]:
    """Parse variable name from a NETCDF:"<path>":<var> source selector."""
    if source and source.startswith("NETCDF:") and ":" in source:
        return source.rsplit(":", 1)[-1] or None
    return None


# ----------------------------------------------------------------------------
# Shared merge cores (used by BOTH singleFile fragments AND merge .nc files)
#
# The only thing that differs between singleFile and post-hoc directory merge
# is the INPUT source: singleFile feeds feather fragments from scratch, merge
# feeds on-disk .nc part files. The merge / validate / copy / verify / delete
# tail is identical (``_publish_merged`` + the caller's part-delete step).
# ----------------------------------------------------------------------------

_MERGE_POINTER = (
    "to mosaic window-tiles of one variable into a single grid, use "
    "gbx_rst_merge_agg / gbx_rst_merge before writing."
)

_FLOAT_NP_DTYPES = ("f4", "f8")

# CF conventions for the attribute types netCDF has no native type for. Each is the set of
# variable attributes that marks the type, so a merge of existing parts can tell it again.
#  - TimestampType: float64 seconds since the epoch (UTC), a CF time variable; a
#    TimestampNTZType (a wall-clock time with no zone) is the same number of seconds, read
#    as if it were UTC;
#  - DateType: int32 days since the epoch, a CF time variable;
#  - BooleanType: int8 0 / 1 with ``flag_values`` / ``flag_meanings``;
#  - StringType: a netCDF4 text (variable-length string) variable, a NULL is "".
_CF_TIME_CALENDAR = "proleptic_gregorian"
_CF_TIME_SECONDS = {
    "units": "seconds since 1970-01-01 00:00:00",
    "calendar": _CF_TIME_CALENDAR,
}
_CF_TIME_DAYS = {
    "units": "days since 1970-01-01 00:00:00",
    "calendar": _CF_TIME_CALENDAR,
}
_CF_FLAG_MEANINGS = "false true"
_TEXT = "str"  # the attr-spec dtype of a text variable


def _cf_flag():
    import numpy as np

    return {
        "flag_values": np.array([0, 1], dtype="i1"),
        "flag_meanings": _CF_FLAG_MEANINGS,
    }


def _cf_time_value(value):
    """The CF number of a ``datetime`` (seconds since the epoch, naive = UTC) or a ``date``
    (days since the epoch); any other value as is."""
    import datetime

    if isinstance(value, datetime.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=datetime.timezone.utc)
        return (
            value - datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
        ).total_seconds()
    if isinstance(value, datetime.date):
        return (value - datetime.date(1970, 1, 1)).days
    return value


def _cf_attrs_of(var):
    """The CF attributes of an existing variable that mark a time or boolean attribute
    (what :func:`_create_attr_var` sets), else ``None``."""
    if getattr(var, "calendar", None) == _CF_TIME_CALENDAR and hasattr(var, "units"):
        return {"units": var.units, "calendar": var.calendar}
    if getattr(var, "flag_meanings", None) == _CF_FLAG_MEANINGS:
        return _cf_flag()
    return None


def _create_attr_var(nc, name, d, cf):
    """The obs-dimension data variable ``name`` of attr-spec dtype ``d`` (a numpy code
    like ``f8`` / ``i4`` or ``str``), with the CF attributes ``cf`` when it has any."""
    import netCDF4 as _nc4
    import numpy as np

    if d == _TEXT:
        dv = nc.createVariable(name, str, ("obs",))
    elif d in _FLOAT_NP_DTYPES:
        dv = nc.createVariable(name, d, ("obs",), fill_value=np.nan)
    else:
        dv = nc.createVariable(name, d, ("obs",), fill_value=_nc4.default_fillvals[d])
    if cf:
        dv.setncatts(cf)
    dv.coordinates = "latitude longitude"
    return dv


def _attr_array(vals, d):
    """``vals`` (None = NULL) as the array a variable of dtype ``d`` takes: the fill value
    for a NULL, or "" in a text variable (netCDF text has no NULL)."""
    import netCDF4 as _nc4
    import numpy as np

    vals = [_cf_time_value(v) for v in vals]
    if d == _TEXT:
        return np.array(["" if v is None else v for v in vals], dtype=object)
    fv = np.nan if d in _FLOAT_NP_DTYPES else _nc4.default_fillvals[d]
    return np.array([fv if v is None else v for v in vals], dtype=d)


def _count_raster_data_vars(nc) -> int:
    return len([v for v in nc.variables if v not in ("lat", "lon", "crs")])


def _count_vector_obs(nc) -> int:
    return int(nc.dimensions["obs"].size)


def _count_raster_data_vars_path(path: str) -> int:
    """Path-based count_fn for _publish_merged: count raster data variables."""
    import netCDF4

    with netCDF4.Dataset(path, "r") as nc:
        return _count_raster_data_vars(nc)


def _count_vector_obs_path(path: str) -> int:
    """Path-based count_fn for _publish_merged: count observation records."""
    import netCDF4

    with netCDF4.Dataset(path, "r") as nc:
        return _count_vector_obs(nc)


# ---- Raster grid records --------------------------------------------------


def _raster_records_from_frags(frags: List[str]) -> List[dict]:
    """Read grid-fragment feather files into normalized grid records."""
    import numpy as np
    import pyarrow.feather as feather

    records: List[dict] = []
    for frag in frags:
        tbl = feather.read_table(frag)
        md = tbl.schema.metadata or {}
        dtype = md.get(b"dtype", b"<f4").decode()
        width = int(md.get(b"width", b"0"))
        height = int(md.get(b"height", b"0"))
        transform = tuple(
            float(x) for x in md.get(b"transform", b"").decode().split(",")
        )
        # Prefer crs_canonical (carries non-EPSG CRS such as ESRI:54008);
        # fall back to crs_epsg for fragments written by an older writer version.
        crs_canonical_raw = md.get(b"crs_canonical", b"").decode()
        epsg_raw = md.get(b"crs_epsg", b"").decode()
        crs_canonical = crs_canonical_raw or (f"EPSG:{epsg_raw}" if epsg_raw else None)
        nodata_raw = md.get(b"nodata", b"").decode()
        arr = np.array(tbl.column("value").to_pylist(), dtype=dtype).reshape(
            height, width
        )
        records.append(
            {
                "varname": md.get(b"varname", b"data").decode(),
                "width": width,
                "height": height,
                "dtype": dtype,
                "transform": transform,
                "crs_canonical": crs_canonical,
                # Keep epsg for legacy callers that only check this key.
                "epsg": int(epsg_raw) if epsg_raw else None,
                "nodata": float(nodata_raw) if nodata_raw else None,
                "array": arr,
            }
        )
    return records


def _raster_records_from_ncs(paths: List[str]) -> List[dict]:
    """Read on-disk grid .nc part files into normalized grid records (one per
    data variable). Reconstructs the north-up geotransform from lat/lon."""
    import netCDF4
    import numpy as np

    records: List[dict] = []
    for p in paths:
        nc = netCDF4.Dataset(p, "r")
        try:
            lons = np.asarray(nc.variables["lon"][:])
            lats = np.asarray(nc.variables["lat"][:])
            a = float(lons[1] - lons[0]) if len(lons) > 1 else 1.0
            e = float(lats[1] - lats[0]) if len(lats) > 1 else -1.0
            c = float(lons[0]) - a / 2.0
            f = float(lats[0]) - e / 2.0
            transform = (a, 0.0, c, 0.0, e, f)
            epsg = None
            crs_canonical: Optional[str] = None
            if "crs" in nc.variables:
                crs_v = nc.variables["crs"]
                # Prefer crs_canonical (authority string or WKT for non-EPSG CRS);
                # fall back to spatial_epsg for files written by older writer versions.
                cc = getattr(crs_v, "crs_canonical", None)
                if cc is not None:
                    crs_canonical = str(cc)
                    try:
                        from databricks.labs.gbx.core.crs import (
                            authority_srid_of,
                            resolve_crs,
                        )

                        epsg = authority_srid_of(resolve_crs(crs_canonical))
                    except Exception:
                        pass
                else:
                    # Legacy path: read crs_wkt or spatial_epsg
                    wkt = getattr(crs_v, "crs_wkt", None)
                    if wkt is not None:
                        crs_canonical = str(wkt)
                        try:
                            from databricks.labs.gbx.core.crs import (
                                authority_srid_of,
                                resolve_crs,
                            )

                            epsg = authority_srid_of(resolve_crs(crs_canonical))
                        except Exception:
                            pass
                    else:
                        se = getattr(crs_v, "spatial_epsg", None)
                        if se is not None:
                            epsg = int(se)
                            crs_canonical = f"EPSG:{epsg}"
            for name in nc.variables:
                if name in ("lat", "lon", "crs"):
                    continue
                v = nc.variables[name]
                if tuple(v.dimensions) != ("lat", "lon"):
                    continue
                v.set_auto_maskandscale(False)
                arr = np.array(v[:])
                nodata = getattr(v, "_FillValue", None)
                records.append(
                    {
                        "varname": name,
                        "width": int(len(lons)),
                        "height": int(len(lats)),
                        "dtype": np.dtype(v.dtype).str,
                        "transform": transform,
                        "crs_canonical": crs_canonical,
                        "epsg": epsg,
                        "nodata": float(nodata) if nodata is not None else None,
                        "array": arr,
                    }
                )
        finally:
            nc.close()
    return records


def _merge_raster_grids(records: List[dict], tmp_path: str) -> int:
    """Merge distinct same-grid data-var records into one CF grid .nc at
    ``tmp_path``. Runs the grid-compatibility gate (raises ValueError with the
    rst_merge_agg pointer on incompatible grids or duplicate vars). Returns the
    number of data variables written (== len(records))."""
    import numpy as np
    from netCDF4 import Dataset

    if not records:
        raise ValueError("netcdf_gbx merge: no grid records to merge.")
    ref = records[0]
    ref_w, ref_h, ref_t = ref["width"], ref["height"], ref["transform"]
    # Use crs_canonical for CRS comparison: supports non-EPSG CRS (ESRI:54008).
    # Fall back to epsg-based key for records from an older writer.
    ref_crs = ref.get("crs_canonical") or (
        f"EPSG:{ref['epsg']}" if ref.get("epsg") else None
    )
    seen_vars: set = set()
    for r in records:
        if (r["width"], r["height"]) != (ref_w, ref_h):
            raise ValueError(
                f"netcdf_gbx merge: tiles have incompatible grids (sizes "
                f"{(ref_w, ref_h)} vs {(r['width'], r['height'])}); {_MERGE_POINTER}"
            )
        r_crs = r.get("crs_canonical") or (
            f"EPSG:{r['epsg']}" if r.get("epsg") else None
        )
        if r_crs != ref_crs:
            raise ValueError(
                f"netcdf_gbx merge: tiles have incompatible grids (CRS "
                f"{ref_crs!r} vs {r_crs!r}); {_MERGE_POINTER}"
            )
        if not np.allclose(
            np.array(r["transform"]), np.array(ref_t), rtol=1e-9, atol=0.0
        ):
            raise ValueError(
                f"netcdf_gbx merge: tiles have incompatible grids (geotransform "
                f"{ref_t} vs {r['transform']}); {_MERGE_POINTER}"
            )
        if r["varname"] in seen_vars:
            raise ValueError(
                f"netcdf_gbx merge: duplicate variable {r['varname']!r} across "
                f"tiles (window-tiles are a mosaic, not a multi-variable merge); "
                f"{_MERGE_POINTER}"
            )
        seen_vars.add(r["varname"])

    a, b, c, d, e, f = ref_t
    lon = np.array([c + a * (i + 0.5) for i in range(ref_w)])
    lat = np.array([f + e * (j + 0.5) for j in range(ref_h)])

    nc = Dataset(tmp_path, "w")
    try:
        nc.createDimension("lat", ref_h)
        nc.createDimension("lon", ref_w)
        vlat = nc.createVariable("lat", "f8", ("lat",))
        vlat.standard_name = "latitude"
        vlat.units = "degrees_north"
        vlat[:] = lat
        vlon = nc.createVariable("lon", "f8", ("lon",))
        vlon.standard_name = "longitude"
        vlon.units = "degrees_east"
        vlon[:] = lon
        # Write CRS for any non-default (non-4326) CRS, including non-EPSG.
        if ref_crs and ref_crs != "EPSG:4326":
            _write_crs_var(nc, ref_crs)
        for r in records:
            kw = {} if r["nodata"] is None else {"fill_value": r["nodata"]}
            dv = nc.createVariable(r["varname"], r["dtype"][1:], ("lat", "lon"), **kw)
            if ref_crs and ref_crs != "EPSG:4326":
                dv.grid_mapping = "crs"
            dv[:] = r["array"]
    finally:
        nc.close()
    return len(records)


# ---- Vector point batches -------------------------------------------------


def _vector_batches_from_frags(frags: List[str], attr_cols: List[str]):
    """Yield (lons, lats, attrs) point batches from feather fragments."""
    import pyarrow.feather as feather

    for frag in frags:
        tbl = feather.read_table(frag)
        names = set(tbl.schema.names)
        lons = tbl.column("longitude").to_pylist()
        lats = tbl.column("latitude").to_pylist()
        attrs = {c: tbl.column(c).to_pylist() for c in attr_cols if c in names}
        yield lons, lats, attrs


def _vector_batches_from_ncs(paths: List[str], attr_cols: List[str]):
    """Yield (lons, lats, attrs) point batches from on-disk CF-DSG .nc files."""
    import netCDF4
    import numpy as np

    for p in paths:
        with netCDF4.Dataset(p, "r") as nc:
            lons = [float(x) for x in np.asarray(nc.variables["longitude"][:])]
            lats = [float(x) for x in np.asarray(nc.variables["latitude"][:])]
            attrs = {}
            for name in attr_cols:
                if name not in nc.variables:
                    continue
                var = nc.variables[name]
                col = var[:]
                if var.dtype is str:  # text: an object array, never masked
                    attrs[name] = [str(v) for v in col]
                    continue
                data = np.array(getattr(col, "data", col)).tolist()
                mask = np.ma.getmaskarray(col).tolist()
                attrs[name] = [None if m else v for v, m in zip(data, mask)]
            yield lons, lats, attrs


def _vector_nc_attr_specs(paths: List[str]):
    """Inspect the first readable part for (attr_specs, resolved_srid).

    attr_specs is an ordered list of (name, dtype, CF attributes or None) for the
    obs-dimension data variables (excluding latitude/longitude/crs): the numpy dtype code
    like 'f8'/'i4' (``str`` for a text variable) and the CF attributes of a time or boolean
    variable, so a merge keeps it one.
    """
    import netCDF4
    import numpy as np

    for p in paths:
        with netCDF4.Dataset(p, "r") as nc:
            specs = []
            for name in nc.variables:
                if name in ("latitude", "longitude", "crs"):
                    continue
                v = nc.variables[name]
                if tuple(v.dimensions) != ("obs",):
                    continue
                d = _TEXT if v.dtype is str else np.dtype(v.dtype).str[1:]
                specs.append((name, d, _cf_attrs_of(v)))
            srid = "4326"
            if "crs" in nc.variables:
                se = getattr(nc.variables["crs"], "spatial_epsg", None)
                if se is not None:
                    srid = str(int(se))
            return specs, srid
    return [], "4326"


def _merge_vector_points(batches, tmp_path: str, attr_specs, resolved_srid) -> int:
    """Stream point batches into one CF-DSG point .nc with an UNLIMITED obs
    dim at ``tmp_path``. attr_specs is an ordered list of (name, dtype, CF attributes or
    None). A ``datetime`` / ``date`` value of a time variable is stored as epoch seconds /
    days. Returns the total number of obs written."""
    import numpy as np
    from netCDF4 import Dataset

    nc = Dataset(tmp_path, "w")
    total = 0
    try:
        nc.featureType = "point"
        nc.createDimension("obs", None)  # UNLIMITED
        vlat = nc.createVariable("latitude", "f8", ("obs",))
        vlat.standard_name = "latitude"
        vlat.units = "degrees_north"
        vlon = nc.createVariable("longitude", "f8", ("obs",))
        vlon.standard_name = "longitude"
        vlon.units = "degrees_east"
        if resolved_srid not in ("4326", "mixed", ""):
            crs_var = nc.createVariable("crs", "i4")
            crs_var.spatial_epsg = int(resolved_srid)
        data_vars = {}
        for name, d, cf in attr_specs:
            data_vars[name] = (_create_attr_var(nc, name, d, cf), d)

        start = 0
        for lons, lats, attrs in batches:
            k = len(lons)
            if k == 0:
                continue
            vlat[start : start + k] = np.asarray(lats)
            vlon[start : start + k] = np.asarray(lons)
            for name, (dv, d) in data_vars.items():
                vals = attrs.get(name)
                if vals is None:
                    vals = [None] * k
                dv[start : start + k] = _attr_array(vals, d)
            start += k
            total += k
    finally:
        nc.close()
    return total


class NetcdfRasterGbxWriter(DataSourceWriter):
    def __init__(self, options: dict, schema: StructType, overwrite: bool):
        from databricks.labs.gbx.ds._listing import to_local_path
        from databricks.labs.gbx.ds.writer import assert_write_schema

        self.merge = str(options.get("merge", "false")).lower() == "true"
        # merge IGNORES the DataFrame rows (it folds the .nc files already on
        # disk), so a non-conforming DataFrame is legal on the merge path — skip
        # the (source, tile) schema gate there. See docs/readers/netcdf.mdx.
        if not self.merge:
            assert_write_schema(schema)  # exact (source, tile)
        self.path = to_local_path(options.get("path"))
        self.overwrite = overwrite
        self.name_col = options.get("nameCol")
        self.var_name_col = options.get("varNameCol")
        self.single_file = str(options.get("singleFile", "false")).lower() == "true"
        self.keep_parts = str(options.get("keepParts", "false")).lower() == "true"
        self.file_name = options.get("fileName")
        self.part_prefix = options.get("partPrefix") or "part"
        # merge wins over singleFile if both are set.
        if self.merge:
            self.single_file = False
        # NOTE: self.merge is parsed FIRST (above) so the schema gate can be
        # skipped on the merge path.
        # Use self.path (scheme stripped), NOT the raw path: a dbfs:/file:-qualified
        # path makes os.path.isdir(path) False, silently skipping overwrite cleanup.
        # In merge mode the directory's .nc files ARE the inputs, so the overwrite
        # glob-delete must NOT run (it would delete the very inputs to merge).
        if not self.merge and overwrite and os.path.isdir(self.path):
            for stale in glob.glob(os.path.join(self.path, "*.nc")):
                try:
                    os.remove(stale)
                except OSError:
                    pass
        # singleFile mode: per-write scratch dir for grid fragments.
        if self.single_file:
            from databricks.labs.gbx.ds import _scratch

            self.scratch_dir = _scratch.new_scratch_dir(self.path)
        else:
            self.scratch_dir = ""

    def _resolve_var(self, row, source) -> str:
        """Resolve the variable name: varNameCol override -> source selector -> data."""
        var: Optional[str] = None
        if self.var_name_col and row[self.var_name_col]:
            var = os.path.basename(str(row[self.var_name_col]))
        return var or _var_from_source(source) or "data"

    def write(self, iterator: Iterator) -> WriterCommitMessage:
        import numpy as np
        from netCDF4 import Dataset
        from rasterio.io import MemoryFile

        if self.merge:
            # merge mode: the directory's .nc files ARE the inputs. Do NOT
            # consume the DataFrame (no re-run); merge happens on the driver.
            return NetcdfCommitMessage(paths=[], frag_path="")
        if self.single_file:
            return self._write_single(iterator)

        os.makedirs(self.path, exist_ok=True)
        written: List[str] = []
        for row in iterator:
            source = row["source"]
            raster_bytes = bytes(row["tile"]["raster"])
            with MemoryFile(raster_bytes) as mf, open_bytes(mf) as ds:
                arr = ds.read(1)
                transform = ds.transform
                crs_canonical = _crs_canonical_str(ds.crs)
                nodata = ds.nodata
            h, w = arr.shape[-2], arr.shape[-1]
            # pixel-centre 1-D coords; array_2d is north-up so transform.e < 0
            # -> lat values are descending (south) as index increases.
            lon = np.array([transform.c + transform.a * (i + 0.5) for i in range(w)])
            lat = np.array([transform.f + transform.e * (j + 0.5) for j in range(h)])
            # variable name: varNameCol takes precedence as an explicit override,
            # then source selector, then "data".
            var: Optional[str] = None
            if self.var_name_col and row[self.var_name_col]:
                var = os.path.basename(str(row[self.var_name_col]))
            var = var or _var_from_source(source) or "data"
            # filename: nameCol (basename) -> resolved var name -> uuid fallback.
            # varNameCol also drives the stem when no nameCol is set, for consistency.
            if self.name_col and row[self.name_col]:
                stem = os.path.basename(str(row[self.name_col]))
            else:
                stem = (
                    var
                    if (self.var_name_col or _var_from_source(source))
                    else f"{self.part_prefix}-{uuid.uuid4().hex[:8]}"
                )

            tmp = new_local_temp_file(suffix=".nc")
            try:
                nc = Dataset(tmp, "w")
                try:
                    nc.createDimension("lat", h)
                    nc.createDimension("lon", w)
                    vlat = nc.createVariable("lat", "f8", ("lat",))
                    vlat.standard_name = "latitude"
                    # This writer targets GEOGRAPHIC (lon/lat degrees) grids — the
                    # round-trip contract of the netcdf_gbx reader. Callers with
                    # projected-CRS tiles should reproject to EPSG:4326 before writing
                    # (projected coords would be mislabeled as degrees here).
                    vlat.units = "degrees_north"
                    vlat[:] = lat
                    vlon = nc.createVariable("lon", "f8", ("lon",))
                    vlon.standard_name = "longitude"
                    vlon.units = "degrees_east"
                    vlon[:] = lon
                    kw = {} if nodata is None else {"fill_value": nodata}
                    dv = nc.createVariable(var, arr.dtype.str[1:], ("lat", "lon"), **kw)
                    # Preserve CRS via a CF grid_mapping variable so _netcdf._crs_string
                    # can recover it on re-read. Writes crs_canonical (authority string
                    # or WKT) + crs_wkt + spatial_epsg (when EPSG) to support both
                    # non-EPSG CRS (ESRI:54008) and legacy readers expecting spatial_epsg.
                    # Skips only when CRS is EPSG:4326 (the default; no attribute needed).
                    if crs_canonical and crs_canonical != "EPSG:4326":
                        _write_crs_var(nc, crs_canonical)
                        dv.grid_mapping = "crs"
                    dv[:] = arr
                finally:
                    nc.close()
                out = os.path.join(self.path, f"{stem}.nc")
                # shutil.copyfile is FUSE-safe: no chmod (copy2 sets perms, FUSE
                # rejects); no cross-device rename (os.rename fails on FUSE).
                shutil.copyfile(tmp, out)
                written.append(out)
            finally:
                os.unlink(tmp)
        return NetcdfCommitMessage(paths=written)

    # ------------------------------------------------------------------
    # singleFile mode (two-phase: executor fragment -> driver merge)
    # ------------------------------------------------------------------

    def _write_single(self, iterator: Iterator) -> WriterCommitMessage:
        """Per (source, tile) row, decode the tile and write a feather fragment
        into scratch capturing {varname, array, width, height, transform, crs, nodata}.

        The 2-D array is flattened to one feather column; grid metadata rides in
        the table schema metadata so commit() can reopen and run the grid gate.
        """
        import numpy as np
        import pyarrow as pa
        import pyarrow.feather as feather
        from rasterio.io import MemoryFile

        os.makedirs(self.scratch_dir, exist_ok=True)
        frags: List[str] = []
        for row in iterator:
            source = row["source"]
            raster_bytes = bytes(row["tile"]["raster"])
            with MemoryFile(raster_bytes) as mf, open_bytes(mf) as ds:
                arr = ds.read(1)
                transform = ds.transform
                crs_canonical = _crs_canonical_str(ds.crs)
                # Derive EPSG int from the canonical string for legacy compat.
                _epsg: Optional[int] = None
                if crs_canonical:
                    try:
                        from databricks.labs.gbx.core.crs import (
                            authority_srid_of,
                            resolve_crs,
                        )

                        _epsg = authority_srid_of(resolve_crs(crs_canonical))
                    except Exception:
                        pass
                nodata = ds.nodata
            h, w = int(arr.shape[-2]), int(arr.shape[-1])
            var = self._resolve_var(row, source)
            flat = np.asarray(arr).reshape(-1)
            # transform is an affine.Affine: (a, b, c, d, e, f) via [:6]
            t = tuple(float(x) for x in tuple(transform)[:6])
            meta = {
                b"varname": var.encode(),
                b"width": str(w).encode(),
                b"height": str(h).encode(),
                b"dtype": arr.dtype.str.encode(),
                b"transform": ",".join(repr(x) for x in t).encode(),
                # Store the full canonical CRS string so non-EPSG CRS (ESRI:54008)
                # survives the feather fragment -> merge -> .nc path without loss.
                # crs_epsg kept for backward-compat with any external fragment reader.
                b"crs_canonical": (
                    b"" if not crs_canonical else crs_canonical.encode()
                ),
                b"crs_epsg": (b"" if _epsg is None else str(int(_epsg)).encode()),
                b"nodata": (b"" if nodata is None else repr(float(nodata)).encode()),
            }
            tbl = pa.table(
                {"value": pa.array(flat)},
                metadata=meta,
            )
            frag = os.path.join(self.scratch_dir, f"frag-{uuid.uuid4().hex}.arrow")
            feather.write_feather(tbl, frag)
            frags.append(frag)
        # One partition may yield several tiles; return the first frag plus any
        # extras. NetcdfCommitMessage carries a single frag_path, so stash extras
        # in paths (they are scratch fragment paths here, not final outputs).
        if not frags:
            return NetcdfCommitMessage(paths=[], frag_path="")
        return NetcdfCommitMessage(paths=frags[1:], frag_path=frags[0])

    def _commit_single(self, messages: list) -> None:
        from databricks.labs.gbx.ds.vector import _resolve_single_file_output

        # Collect ALL fragment paths (frag_path + any extras in paths).
        frags: List[str] = []
        for m in messages:
            if isinstance(m, NetcdfCommitMessage):
                if m.frag_path:
                    frags.append(m.frag_path)
                frags.extend(m.paths)
        if not frags:
            _scratch.remove_scratch_dir(self.scratch_dir)
            return None

        target = _resolve_single_file_output(self.path, self.file_name, ".nc")
        try:
            records = _raster_records_from_frags(frags)
            tmp = new_local_temp_file(suffix=".nc")
            try:
                expected = _merge_raster_grids(records, tmp)
                _publish_merged(tmp, target, expected, _count_raster_data_vars_path)
            finally:
                os.unlink(tmp)
        finally:
            # Scratch fragments are always disposable (they are not user parts).
            _scratch.remove_scratch_dir(self.scratch_dir)
        return None

    def _commit_merge(self) -> None:
        """Post-hoc directory merge: fold existing .nc parts into one .nc."""
        from databricks.labs.gbx.ds.vector import _resolve_single_file_output

        target = _resolve_single_file_output(self.path, self.file_name, ".nc")
        parts = _glob_merge_inputs(self.path, target)
        if not parts:
            raise ValueError(
                f"netcdf_gbx merge: no .nc files to merge under {self.path} "
                f"(nothing to merge)."
            )
        records = _raster_records_from_ncs(parts)
        tmp = new_local_temp_file(suffix=".nc")
        try:
            expected = _merge_raster_grids(records, tmp)
            _publish_merged(tmp, target, expected, _count_raster_data_vars_path)
        finally:
            os.unlink(tmp)
        # DATA-SAFETY: only delete parts AFTER validate+copy+verify all passed.
        if not self.keep_parts:
            for p in parts:
                try:
                    os.remove(p)
                except OSError:
                    pass

    def commit(self, messages: list) -> None:
        if self.merge:
            return self._commit_merge()
        if self.single_file:
            return self._commit_single(messages)
        return None

    def abort(self, messages: list) -> None:
        for msg in messages:
            if isinstance(msg, NetcdfCommitMessage):
                for p in msg.paths:
                    try:
                        os.remove(p)
                    except OSError:
                        pass
                if msg.frag_path:
                    try:
                        os.remove(msg.frag_path)
                    except OSError:
                        pass
        if self.scratch_dir:
            _scratch.remove_scratch_dir(self.scratch_dir)


class NetcdfVectorGbxWriter(DataSourceWriter):
    """Write point rows to CF DSG .nc (featureType='point').

    Default (singleFile=false): one ``part-<uuid>.nc`` per Spark partition.
    singleFile=true: two-phase — executors write feather fragments to a shared
    scratch dir; the driver merges them into ONE .nc with an UNLIMITED obs
    dimension, streaming fragment by fragment to bound driver memory.

    Inverts the netcdf_gbx vector reader: consumes the dynamic vector schema
    (attribute columns + geom_0 WKB + geom_0_srid + geom_0_srid_proj) and
    writes latitude/longitude coord vars plus one data var per attribute column.
    Serverless-safe: no Spark-config mutation, JVM access, low-level partition
    APIs, or caching.
    """

    def __init__(self, options: dict, schema: StructType, overwrite: bool):
        from databricks.labs.gbx.ds._listing import to_local_path
        from databricks.labs.gbx.ds.vector import _writer_col_roles

        self.merge = str(options.get("merge", "false")).lower() == "true"
        names = [f.name for f in schema.fields]
        # Column-role overrides (parity with the shared vector writers). Default
        # to the `geom_0` / `geom_0_srid` / `geom_0_srid_proj` convention.
        self.geom_col = options.get("geomCol")
        self.srid_col = options.get("sridCol")
        self.proj_col = options.get("projCol")
        # merge IGNORES the DataFrame rows (it folds the CF-DSG .nc files already
        # on disk), so a non-conforming DataFrame is legal on the merge path —
        # skip the schema gate (role resolution) there. See docs/readers/netcdf.mdx.
        if not self.merge:
            (
                self.geom_col_resolved,
                self.srid_col_resolved,
                self.proj_col_resolved,
                _helper_attrs,
            ) = _writer_col_roles(schema, self.geom_col, self.srid_col, self.proj_col)
        else:
            self.geom_col_resolved = self.geom_col or "geom_0"
            self.srid_col_resolved = self.srid_col or "geom_0_srid"
            self.proj_col_resolved = self.proj_col or "geom_0_srid_proj"
        self.path = to_local_path(options.get("path"))
        self.overwrite = overwrite
        self.name_col = options.get("nameCol")
        self.single_file = str(options.get("singleFile", "false")).lower() == "true"
        self.keep_parts = str(options.get("keepParts", "false")).lower() == "true"
        self.file_name = options.get("fileName")
        self.part_prefix = options.get("partPrefix") or "part"
        # merge wins over singleFile if both are set.
        if self.merge:
            self.single_file = False
        # Exclude the resolved geom/srid/proj columns AND the nameCol: geom/CRS
        # columns are metadata (written as coords / the crs grid-mapping var), and
        # nameCol is file-naming metadata only — none may be written as a netCDF4
        # data variable (nameCol may be StringType, which netCDF4 cannot assign to
        # a numeric variable). The helper's attr_cols already drops geom/srid/proj;
        # additionally drop nameCol here.
        excluded = {
            self.geom_col_resolved,
            self.srid_col_resolved,
            self.proj_col_resolved,
        }
        if self.name_col:
            excluded.add(self.name_col)
        self.attr_cols = [n for n in names if n not in excluded]
        self.dtypes = {f.name: f.dataType for f in schema.fields}
        # In merge mode the directory's .nc files ARE the inputs, so the overwrite
        # glob-delete must NOT run (it would delete the very inputs to merge).
        if not self.merge and overwrite and os.path.isdir(self.path):
            for stale in glob.glob(os.path.join(self.path, "*.nc")):
                try:
                    os.remove(stale)
                except OSError:
                    pass
        # singleFile mode: set up a per-write scratch dir for feather fragments.
        if self.single_file:
            from databricks.labs.gbx.ds import _scratch

            self.scratch_dir = _scratch.new_scratch_dir(self.path)
        else:
            self.scratch_dir = ""

    # ------------------------------------------------------------------
    # Shared helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _np_dtype(dt) -> str:
        from pyspark.sql.types import (
            BooleanType,
            DateType,
            DoubleType,
            FloatType,
            IntegerType,
            LongType,
            StringType,
        )

        if isinstance(dt, IntegerType):
            return "i4"
        if isinstance(dt, LongType):
            return "i8"
        if isinstance(dt, FloatType):
            return "f4"
        if isinstance(dt, DoubleType):
            return "f8"
        if isinstance(dt, DateType):
            return "i4"  # days since the epoch
        if isinstance(dt, BooleanType):
            return "i1"  # 0 / 1
        if isinstance(dt, StringType):
            return _TEXT
        return "f8"  # a timestamp too (with or without a zone): seconds since the epoch

    def _cf_attrs(self, col: str):
        """The CF attributes that mark an attribute column as time or boolean, else None."""
        from pyspark.sql.types import (
            BooleanType,
            DateType,
            TimestampNTZType,
            TimestampType,
        )

        dt = self.dtypes[col]
        if isinstance(dt, (TimestampType, TimestampNTZType)):
            return dict(_CF_TIME_SECONDS)
        if isinstance(dt, DateType):
            return dict(_CF_TIME_DAYS)
        if isinstance(dt, BooleanType):
            return _cf_flag()
        return None

    def _write_nc(
        self,
        tmp_path: str,
        lons: list,
        lats: list,
        attrs: dict,
        srids: set,
    ) -> None:
        """Write lon/lat/attrs to a CF DSG point .nc at ``tmp_path``.

        Parts mode always writes a fixed-size ``obs`` dimension (one .nc per
        partition). The UNLIMITED-obs streaming merge lives in
        ``_merge_vector_points`` for singleFile / merge.
        """
        import numpy as np
        from netCDF4 import Dataset
        from pyspark.sql.types import TimestampType

        from databricks.labs.gbx.ds import _arrow_utc

        nc = Dataset(tmp_path, "w")
        try:
            nc.featureType = "point"
            n = len(lons)
            nc.createDimension("obs", n)
            vlat = nc.createVariable("latitude", "f8", ("obs",))
            vlat.standard_name = "latitude"
            vlat.units = "degrees_north"
            vlat[:] = np.array(lats)
            vlon = nc.createVariable("longitude", "f8", ("obs",))
            vlon.standard_name = "longitude"
            vlon.units = "degrees_east"
            vlon[:] = np.array(lons)
            if len(srids) == 1 and next(iter(srids)) not in ("4326", None):
                crs = nc.createVariable("crs", "i4")
                crs.spatial_epsg = int(next(iter(srids)))
            for c in self.attr_cols:
                vals = attrs[c]
                if isinstance(self.dtypes[c], TimestampType):
                    # A timestamp arrives as the worker's local time: store it as UTC.
                    vals = [None if v is None else _arrow_utc.to_utc(v) for v in vals]
                d = self._np_dtype(self.dtypes[c])
                dv = _create_attr_var(nc, c, d, self._cf_attrs(c))
                dv[:] = _attr_array(vals, d)
        finally:
            nc.close()

    # ------------------------------------------------------------------
    # DataSourceWriter API
    # ------------------------------------------------------------------

    def write(self, iterator: Iterator) -> WriterCommitMessage:
        import shapely

        if self.merge:
            # merge mode: the directory's .nc files ARE the inputs. Do NOT
            # consume the DataFrame (no re-run); merge happens on the driver.
            return NetcdfCommitMessage(paths=[], frag_path="")

        os.makedirs(self.path, exist_ok=True)
        lons: list = []
        lats: list = []
        attrs = {c: [] for c in self.attr_cols}
        srids: set = set()
        name = None
        for row in iterator:
            if name is None and self.name_col and row[self.name_col]:
                name = os.path.basename(str(row[self.name_col]))
            pt = shapely.from_wkb(bytes(row[self.geom_col_resolved]))
            lons.append(pt.x)
            lats.append(pt.y)
            if row[self.srid_col_resolved] is not None:
                srids.add(str(row[self.srid_col_resolved]))
            for c in self.attr_cols:
                attrs[c].append(row[c])

        if not lons:
            # Empty partition: return a no-op message regardless of mode.
            return NetcdfCommitMessage(paths=[], frag_path="")

        if self.single_file:
            # --- two-phase: write feather fragment into scratch ---
            import pyarrow as pa
            import pyarrow.feather as feather
            from pyspark.sql.types import TimestampType

            from databricks.labs.gbx.ds import _arrow_utc

            os.makedirs(self.scratch_dir, exist_ok=True)
            # Build Arrow table: longitude, latitude, then each attr col.
            # Carry the resolved srid in table metadata so commit() can reconcile.
            resolved_srid = (
                next(iter(srids))
                if len(srids) == 1
                else ("4326" if not srids else "mixed")
            )
            cols_data = {"longitude": lons, "latitude": lats}
            for c in self.attr_cols:
                # A timestamp arrives as the worker's local time: store it as UTC.
                cols_data[c] = (
                    [_arrow_utc.to_utc(v) for v in attrs[c]]
                    if isinstance(self.dtypes[c], TimestampType)
                    else attrs[c]
                )

            # Build Arrow schema: lon/lat as f8, attr cols typed from Spark schema.
            arrow_fields = [
                pa.field("longitude", pa.float64()),
                pa.field("latitude", pa.float64()),
            ]
            for c in self.attr_cols:
                arrow_fields.append(
                    pa.field(c, _arrow_utc.arrow_type_utc(self.dtypes[c]))
                )
            arr_schema = pa.schema(
                arrow_fields,
                metadata={"srid": resolved_srid},
            )
            arrays = [pa.array(cols_data[f.name]) for f in arrow_fields]
            tbl = pa.table(
                dict(zip([f.name for f in arrow_fields], arrays)), schema=arr_schema
            )
            frag = os.path.join(self.scratch_dir, f"frag-{uuid.uuid4().hex}.arrow")
            feather.write_feather(tbl, frag)
            return NetcdfCommitMessage(paths=[], frag_path=frag)

        # --- default (parts) mode: write one <partPrefix>-<uuid>.nc ---
        stem = name or f"{self.part_prefix}-{uuid.uuid4().hex[:8]}"
        tmp = new_local_temp_file(suffix=".nc")
        try:
            self._write_nc(tmp, lons, lats, attrs, srids)
            out = os.path.join(self.path, f"{stem}.nc")
            # shutil.copyfile is FUSE-safe: no chmod (copy2 sets perms, FUSE
            # rejects); no cross-device rename (os.rename fails on FUSE).
            shutil.copyfile(tmp, out)
        finally:
            os.unlink(tmp)
        return NetcdfCommitMessage(paths=[out])

    def commit(self, messages: list) -> None:
        if self.merge:
            return self._commit_merge()
        if not self.single_file:
            return None  # parts mode: executors already wrote the files
        return self._commit_single(messages)

    def _commit_single(self, messages: list) -> None:
        """singleFile: merge all feather fragments into one CF-DSG .nc."""
        import pyarrow.feather as feather

        from databricks.labs.gbx.ds.vector import _resolve_single_file_output

        frags = [
            m.frag_path
            for m in messages
            if isinstance(m, NetcdfCommitMessage) and m.frag_path
        ]
        if not frags:
            # All partitions were empty.
            _scratch.remove_scratch_dir(self.scratch_dir)
            return None

        target = _resolve_single_file_output(self.path, self.file_name, ".nc")

        # Reconcile srid across fragments: use the first non-4326/non-mixed srid.
        srids: set = set()
        expected = 0
        for frag in frags:
            tbl = feather.read_table(frag, columns=[])  # schema/metadata only
            md = tbl.schema.metadata or {}
            s = (md or {}).get(b"srid", b"4326").decode()
            if s not in ("4326", "mixed", ""):
                srids.add(s)
        resolved_srid = next(iter(srids)) if len(srids) == 1 else "4326"
        for frag in frags:
            expected += feather.read_table(frag, columns=["longitude"]).num_rows

        # attr_specs come from the Spark schema (dynamic vector schema).
        attr_specs = [
            (c, self._np_dtype(self.dtypes[c]), self._cf_attrs(c))
            for c in self.attr_cols
        ]

        try:
            batches = _vector_batches_from_frags(frags, self.attr_cols)
            tmp = new_local_temp_file(suffix=".nc")
            try:
                _merge_vector_points(batches, tmp, attr_specs, resolved_srid)
                _publish_merged(tmp, target, expected, _count_vector_obs_path)
            finally:
                os.unlink(tmp)
        finally:
            _scratch.remove_scratch_dir(self.scratch_dir)
        return None

    def _commit_merge(self) -> None:
        """Post-hoc directory merge: fold existing CF-DSG .nc parts into one."""
        import netCDF4

        from databricks.labs.gbx.ds.vector import _resolve_single_file_output

        target = _resolve_single_file_output(self.path, self.file_name, ".nc")
        parts = _glob_merge_inputs(self.path, target)
        if not parts:
            raise ValueError(
                f"netcdf_gbx merge: no .nc files to merge under {self.path} "
                f"(nothing to merge)."
            )
        # Discover attr specs + srid from the parts (schema is not threaded in).
        attr_specs, resolved_srid = _vector_nc_attr_specs(parts)
        attr_cols = [name for name, *_ in attr_specs]
        expected = 0
        for p in parts:
            with netCDF4.Dataset(p, "r") as nc:
                expected += int(nc.dimensions["obs"].size)

        tmp = new_local_temp_file(suffix=".nc")
        try:
            batches = _vector_batches_from_ncs(parts, attr_cols)
            _merge_vector_points(batches, tmp, attr_specs, resolved_srid)
            _publish_merged(tmp, target, expected, _count_vector_obs_path)
        finally:
            os.unlink(tmp)
        # DATA-SAFETY: only delete parts AFTER validate+copy+verify all passed.
        if not self.keep_parts:
            for p in parts:
                try:
                    os.remove(p)
                except OSError:
                    pass

    def abort(self, messages: list) -> None:
        for msg in messages:
            if isinstance(msg, NetcdfCommitMessage):
                for p in msg.paths:
                    try:
                        os.remove(p)
                    except OSError:
                        pass
                if msg.frag_path:
                    try:
                        os.remove(msg.frag_path)
                    except OSError:
                        pass
        if self.scratch_dir:
            _scratch.remove_scratch_dir(self.scratch_dir)
