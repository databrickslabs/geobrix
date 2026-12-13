"""Shared config for the Strata Lakeflow bundle.

`cfg(spark)` reads the pipeline `configuration` block (`strata.<key>` in spark.conf). `cfg_from_args(ns)` gives the same
dict from the argparse namespace of a job task (`add_cfg_args` declares the flags), so the pipeline and the tasks agree.
`paths(spark)` is the Volume folder tree every step reads and writes.
"""

# key -> default, as text (a bundle variable reaches spark.conf and the CLI as text)
DEFAULTS = {
    "catalog": "geospatial_docs",
    "schema": "strata",
    "volume": "data",
}


def cfg(spark):
    """The pipeline configuration (`strata.<key>`), with the defaults for a key that is not set."""
    out = {}
    for key, default in DEFAULTS.items():
        try:
            value = spark.conf.get(f"strata.{key}")
        except Exception:  # noqa: BLE001 - an unset key raises on Spark Connect and classic alike
            value = None
        out[key] = value or default
    return out


SCALES = ("hero", "core", "core_all")


def scale_of(spark):
    """The data tier the pipeline builds (`strata.scale`, the bundle variable `scale`): `hero` (the default) or a scale tier.

    It is not one of `DEFAULTS`: a job task that takes the tier declares its own `--scale` flag. A word that is not a tier stops the
    pipeline with a Fix, rather than build the hero tier by mistake.
    """
    try:
        value = spark.conf.get("strata.scale")
    except Exception:  # noqa: BLE001 - an unset key raises on Spark Connect and classic alike
        value = None
    value = (value or "hero").strip()
    if value not in SCALES:
        raise ValueError(f"strata.scale is {value!r}. Fix: set the bundle variable scale to one of {', '.join(SCALES)}.")
    return value


def add_cfg_args(ap):
    """Declare the flags `cfg_from_args` reads on an argparse parser."""
    for key, default in DEFAULTS.items():
        ap.add_argument(f"--{key}", default=default)
    return ap


def cfg_from_args(ns):
    return {key: getattr(ns, key) or default for key, default in DEFAULTS.items()}


def paths(spark):
    """`dict(catalog, schema, volume, raw_dir, tiles_dir)`: the Volume root, the raw files and the tile archives."""
    return paths_from(cfg(spark))


def paths_from(c):
    """`paths` for a config dict, as `cfg` or `cfg_from_args` gives it."""
    root = f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}"
    return {
        "catalog": c["catalog"],
        "schema": c["schema"],
        "volume": c["volume"],
        "raw_dir": f"{root}/raw",
        "tiles_dir": f"{root}/tiles",
    }
