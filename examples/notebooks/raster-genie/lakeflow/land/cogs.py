"""Master COGs for the files a downloader fetched whole (elevation tiles, land-cover tiles): one COG per file, named by
an asset id. No Spark."""

import os
import re
from typing import Callable, Dict, List, Optional


def safe_name(name: str) -> str:
    """`name` with every run of characters other than letters and digits replaced by one underscore, trimmed."""
    return re.sub(r"[^A-Za-z0-9]+", "_", name).strip("_")


def master_cogs(
    files: Dict[str, str],
    out_dir: str,
    prefix: str,
    label: str,
    verbose: bool = False,
    prepare: Optional[Callable] = None,
) -> List[dict]:
    """Rewrite downloaded files as master COGs (512-pixel blocks, GeoBrix compression) and return the assets.

    `files` maps a source path to the key that names its asset: the `asset_id` is `<prefix>_<key>`. Each asset is a dict
    with `asset_id`, `path` (the COG) and `written` (True when this call wrote it, False when it was already there).
    `prepare` is `prepare_cogs` by default. Raises `RuntimeError` when a file fails or comes back that was not asked
    for; the files finished by then stay, and a re-run skips them.
    """
    if prepare is None:
        from databricks.labs.gbx.rasterx.helpers import prepare_cogs as prepare
    summary = prepare(
        sorted(files),
        out_dir,
        blocksize=512,
        compress="auto",
        bigtiff="IF_SAFER",
        skip_if_exists=True,
        verbose=verbose,
    )
    by_name = {os.path.basename(p): key for p, key in files.items()}
    assets, errors = [], []
    for r in summary["results"]:
        key = by_name.get(os.path.basename(r["source"]))
        if key is None or r["output_path"] is None:
            errors.append(f"{key or r['source']}: {r['status']}")
        else:
            assets.append(
                dict(
                    asset_id=f"{prefix}_{key}",
                    path=r["output_path"],
                    written=r["status"].startswith("ok"),
                )
            )
    if errors:
        raise RuntimeError(
            f"{len(errors)} {label} COG(s) failed, e.g. {errors[0]}. "
            "Fix: run the cell again; finished files are skipped."
        )
    print(
        f"... {len(assets)} {label} master COGs in {out_dir} ({summary['ok']} written, {summary['skipped']} already there)"
    )
    return assets
