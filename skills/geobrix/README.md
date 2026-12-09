# GeoBrix skills plugin

Eight skills that teach an AI coding assistant to use [GeoBrix](https://databrickslabs.github.io/geobrix/) on Databricks.
The source lives in the GeoBrix repository under `skills/geobrix/`. A copy will be published to the marketplace from it.

| Skill | Use it for |
|---|---|
| `geobrix` | Install, `register`, levels, names, Serverless limits, imagery downloads and VizX maps. Start here. |
| `geobrix-raster` | `gbx_rst_*` raster functions, large rasters, spectral indices, terrain, zonal statistics, Geo AI. |
| `geobrix-grids` | BNG, Quadbin, custom grids and the H3 helpers. |
| `geobrix-tiles` | Vector tiles, PMTiles, tile tables, raster web tiles and terrain tiles. |
| `geobrix-formats` | The `*_gbx` readers and writers, GeoParquet and Zarr. |
| `geobrix-vector` | Geometry cleanup, CRS, the antimeridian, subdivide, TIN surfaces, legacy migration. |
| `geobrix-uc` | GeoBrix on SQL warehouses and Genie, as Unity Catalog functions. |
| `geobrix-lakeflow` | Lakeflow pipelines, the GeoBrix connector, Auto Loader and `read_paths`. |

## Layout

```
.claude-plugin/plugin.json        the plugin manifest
skills/<skill>/SKILL.md           hand-written: when to use, workflow, rules that bite, where to read more
skills/<skill>/resources/
  functions.md                    GENERATED: the functions, readers and writers of the skill's guides
  recipes.md                      GENERATED: excerpts of tested code, each with its source file and marker
  pitfalls.md                     hand-written: short list of mistakes to avoid
evals/geobrix.yaml                routing evals, one or two per skill
```

## Generated files

`functions.md` comes from the function manifest and `resources/capabilities.yaml`. `recipes.md` comes from
`resources/skills.yaml`, which names a tested source file and a marker for each recipe. Do not edit either file.

```bash
bash scripts/commands/gbx-sage-gen.sh --write   # refresh the generated files
bash scripts/commands/gbx-sage-gen.sh --check   # exit 1 on drift
```

The tests are in `python/geobrix/test/manager/test_skills.py`.

## Versions

The plugin version starts at 0.1.0. The skills describe GeoBrix 0.6.x. Bump the plugin version for every change to a
skill, a resource or an eval.
