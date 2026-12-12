# Strata app

The presenter app for the Strata workshop: an explainer and a live demo in one. A path of acts, each a sequence of three kinds of step:

- **Architecture**: the whole stage, no map. Reveals inside the step count as steps.
- **Live map**: the map is on, the explainer shrinks to a caption, and the camera flies to the step's view. The camera keeps its last view across other steps.
- **Live panel**: a data view. It sits over a dimmed map when `over_map` is set.

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

This example is part of the [Strata: a geospatial workshop on the Databricks platform](https://databrickslabs.github.io/geobrix/docs/notebooks/strata) example.

### Capabilities

No GeoBrix capability is called in the code of this example.

### Functions called

No GeoBrix function is called in the code of this example.

### Formats

No GeoBrix format is read or written in the code of this example.

### Compute and products

- Compute: A Databricks App and a SQL warehouse.
- Products: Databricks Apps, Unity Catalog

### How to run

1. Run the Strata Lakeflow bundle so that its tables exist.
2. Copy `databricks.env.example` to `databricks.env` and fill in your values.
3. Deploy the app with the bundle in `examples/apps/strata`.
<!-- END GENERATED what-this-shows -->

## Keys

| Key | Does |
|---|---|
| Left, Right | Previous and next step (PageUp and PageDown work for a clicker). A held key fires once. |
| E | Jump between the act's first architecture step and its first live step |
| U | Open or close "under the hood" |
| T | Show or hide the timer (hidden at first; `?timer=1` starts it shown) |
| R | Switch between live and recorded |

The URL hash (`#act/step`) follows the current step, so a link opens that step.

## Content

- `content/acts.yaml`: the running order. Each step has an id, a kind, a title, an explainer key and, by kind, a diagram, a panel or a view.
- `content/explainers.yaml`: the copy. A headline (words in asterisks take the gradient), a lead, and claims. Each claim carries a public source URL and a `reviewed` date.
- A step's `drawer` lists repo files to show under the hood. `scripts/extract_sources.mjs` copies the marked lines into `client/src/generated/sources.json`. A missing file or marker fails `pnpm build`.

Panels that are not built yet show a small "coming" note in dev builds only.

## Diagrams

`client/src/diagrams/` holds one React SVG component per architecture diagram. A step names its diagram in `acts.yaml`, and `client/src/registry.tsx` maps the name to the component.

- A diagram draws up to the reveal stage it is given. Anything past that stage is `display: none`, so it animates in when the stage shows. Each step's `reveals` count must match the stages the diagram uses; a test checks that every reveal shows something.
- The SVGs keep their dark-stage colours as attributes. `client/src/styles/diagrams.css` remaps them in the light theme, so a new colour needs a rule there.
- Motion uses the shared classes (`reveal`, `draw`, `pulse`). Reduced motion turns them off and hides the moving dots.
- Logos are the projects' own files, linked to the project sites. See `client/src/diagrams/LOGOS.md` before adding one.
- `open-spatial-types` is built and registered but no step names it yet.

## Run

```bash
bash scripts/commands/gbx-app-dev.sh --app strata --client-only   # the shell alone, no workspace
bash scripts/commands/gbx-app-dev.sh --app strata                 # with the server, needs databricks.env
```

Copy `databricks.env.example` to `databricks.env` for the full run. Deploy with `gbx:app:deploy --app strata --profile <profile>`, after filling in `databricks.override.yml` from its example.

## Test

```bash
pnpm test --run
pnpm lint
pnpm typecheck
```
