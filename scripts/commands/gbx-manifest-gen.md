# gbx:manifest:gen

Write or check every surface generated from the function manifest. It runs on the host in the curated venv (`gbx:venv:sync`), with no Docker and no JAR.

The manifest is `python/geobrix/src/databricks/labs/gbx/manifest/functions.json`. From each row it writes:

- the Python API entry;
- the docs signature and parameter block;
- the `function-info.json` entry;
- the availability matrix row;
- the JAR functions table (`docs/docs/api/jar-functions.mdx`), from the row's levels and the level table;
- the doc-test example;
- the function-count badges;
- the capability matrix of `docs/docs/api/rasterio-distributed.mdx` (`scripts/manifest/rasterio_matrix.py`): each `gbx_rst_*` row in one group, with its backing library;
- the as-provided driver tables (`docs/docs/gdal-drivers.mdx` and its `vector`, `raster` and `other` subpages), from `manifest/shipped_drivers.json`;
- `docs/static/llms.txt` and `docs/static/llms-full.txt` (`scripts/manifest/llms.py`): the docs index and the function index for agents, served at `/geobrix/llms.txt` and `/geobrix/llms-full.txt`. The release line comes from `__version__`, the page links from `docs/docs/`.

`--check` is the drift gate: it exits 1 with one finding per line.

## Usage

```bash
bash scripts/commands/gbx-manifest-gen.sh [--write | --check] [--only <surface>] [--log <path>]
```

## Options

- `--write` — write every generated surface from the manifest (the default)
- `--check` — exit 1 when a generated surface differs from the manifest, names a machine path, or fails a replacement gate. `--only` skips the gates
- `--only <surface>` — one of `manifest`, `python`, `docs`, `function-info`, `availability`, `jar-functions`, `examples`, `counts`, `drivers`, `llms`, `rasterio-matrix`
- `--log <path>` — write output to a log file (`filename` → `test-logs/filename`; relative → under `test-logs/`; absolute → as-is)
- `--help`, `-h` — show help and exit

## Examples

```bash
bash scripts/commands/gbx-manifest-gen.sh --write
bash scripts/commands/gbx-manifest-gen.sh --check --log manifest-check.log
```

## The replacement gates

`--check` also runs the gates in `scripts/manifest/check_surfaces.py`, one finding per line:

- completeness: every surface of a row exists (oracle row, Python entry, docs section, function-info, UC handler, Scala companion and wrapper);
- session/UC overlap: the same parameters, order and defaults, and each UC type a form of the session type;
- parameter names: every surface spells them as the manifest does (the Python entry, the lightweight API, the Scala wrappers, the function-info usage);
- rasterio matrix: every `gbx_rst_*` row has one capability group and a backing library (from its `gdal` block or `needs`, else its group's libraries in `rasterio_matrix.py`);
- docs tabs: a tab only for a surface the function has, one Python tab, and each tab's example and output exist.
