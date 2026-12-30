# gbx:sage:gen

Writes or checks what GeoBrix generates for AI discovery. It writes the "What this shows" block of each example series. It also writes the `functions.md` and `recipes.md` of each skill of the GeoBrix skills plugin in `skills/geobrix`. It also writes the catalog manifest `resources/catalog/sage/assets.yaml`. It also writes the 39 catalog listing reports (the library, thirteen example series and 25 capability guides) to a folder outside this repository. It runs on the host in the curated venv (`gbx:venv:sync`), with no Docker.

## Usage

```bash
bash scripts/commands/gbx-sage-gen.sh [--write | --check] [--out <dir>] [--log <path>]
```

## Options

- `--write` - write the example blocks into each series README and docs page, the skill resources and the catalog manifest. This is the default without `--out`.
- `--check` - exit 1 when a block, a skill resource or the catalog manifest is missing or out of date. With `--out`, also exit 1 when a file in `<dir>` differs from what the command writes.
- `--out <dir>` - write `listings/<id>.md`, `listings/<id>.json` and `README.md` to `<dir>`. The folder is outside this repository; the command never commits to it.
- `--log <path>` - write output to a log file (`filename` goes to `test-logs/filename`; a relative path goes under `test-logs/`; an absolute path is used as is).
- `--help`, `-h` - show help and exit.

## Examples

```bash
bash scripts/commands/gbx-sage-gen.sh --write
bash scripts/commands/gbx-sage-gen.sh --check
bash scripts/commands/gbx-sage-gen.sh --out /tmp/listings-preview
bash scripts/commands/gbx-sage-gen.sh --check --out <dir>
```

## What it reads

- `resources/capabilities.yaml`: the 25 guides and what each covers.
- `resources/examples.yaml`: the example series.
- `resources/listings.yaml`: the hand-written taglines and descriptions, and the `assets` entries of the catalog manifest.
- `resources/skills.yaml`: the recipes of each skill, as a source file and a marker. The excerpt comes from the tested file.
- The function manifest, the docs tree and the example notebooks.

## The listing files

- Each report has four headings: What it is, Who it's for, How to use it, Origin.
- Each `.json` file holds `title`, `links` (at most 20), `client_ref` (the listing id), `fields` and, for a Silver listing, `level`.
- A series that is `part_of` another is folded into the other series' listing.

## The catalog manifest

`resources/catalog/sage/assets.yaml` lists the GeoBrix assets that the catalog keeps in step with this repository. The catalog reads the file on the `main` branch, so a merge to `main` is what updates the catalog.

- Each asset is an entry in the `assets` section of `resources/listings.yaml`. An entry with `managed: true` goes into the manifest; `managed` is false when it is left out.
- An entry holds `external_ref` (kebab-case, unique, never renamed), `name`, `asset_type`, `resource_url`, `description`, `is_customer_facing` and `tags`. The manifest holds nothing else.
- `resource_url` is a public https link to a docs page or to a path of this repository. A docs page never ends in `/overview`: the catalog trims that to the parent path.
- The file is generated. Run `--write` after a change to an entry; `--check` fails on drift. `test_sage_manifest.py` checks the format.
- Each catalog card has an entry in the `assets` section of `resources/listings.yaml`. Only entries marked `managed: true` reach the manifest, and the catalog owns the rest of a card (thumbnail, maintainer, demo resources, relationships).
- `--out` writes the listing reports, which are kept for a later catalog listing; the catalog cards do not read them.

## Limits

- It states only facts of the repository. It names no customer, count of users or date that the repository does not hold.
- `--check --out` also reports a listing file that no listing has any more. It never deletes one.
