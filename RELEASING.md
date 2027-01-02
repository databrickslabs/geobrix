# Releasing GeoBrix

This is the release checklist. Run the steps in order. Each command has a `.md` file in `scripts/commands/` with its options.

Replace `X.Y.Z` with the release version. Switch to a GitHub account with write access before any push, tag or release step.

## 1. Before cutting

- CI is green on the release branch.
- Step 2, the agent-facing surfaces, is done.
- Run [`gbx:versions:bump --to X.Y.Z`](scripts/commands/gbx-versions-bump.md), then resolve its report. It lists every bare old version for you to judge.
- The release notes have a summary on `docs/docs/release-notes.mdx` and detail pages under `docs/docs/release-notes/` for the release.
- Check the GeoZarr convention tags: `for r in proj spatial multiscales; do git ls-remote --tags "https://github.com/zarr-conventions/$r" 'refs/tags/v1*'; done`. Any output means a `v1` tag exists. Then move `CONVENTION_TAG` in `zarr/_geozarr.py`, update the vendored schemas in `python/geobrix/test/zarr/fixtures/geozarr/`, and add a `changed` note. Also update the sentence "The convention repositories publish the `v0.1` tag only" in `docs/docs/api/zarr-pyramids.mdx`.

## 2. Agent-facing surfaces

Agents read these files to learn which release is current. A stale one sends users to the wrong version.

- The `AGENTS.md` "Using GeoBrix" version table and the README "Versions" block name the new current release. `gbx:versions:bump` rewrites them at a minor bump.
- `docs/docs/versions.mdx` has the new release line: its sentence, table row and list entry.
- The `docs/docs/intro.mdx` line "These docs describe GeoBrix" has the new release line, at a minor bump.
- `docs/static/llms.txt` and `llms-full.txt` are regenerated: run [`gbx:manifest:gen --write`](scripts/commands/gbx-manifest-gen.md), then `--check`. The check must report no drift.
- The `since` value of every new function is correct in `functions.json`. A function page shows it as a "Since" badge.
- Any catalog or index entries the team keeps that describe GeoBrix name the new release.
- Run [`gbx:sage:gen --check`](scripts/commands/gbx-sage-gen.md). It must report no drift in the example blocks or the skill resources. Run `--write` first when it does.
- The capability coverage guard is green. Every function in the manifest belongs to a capability guide in `resources/capabilities.yaml`.
- The catalog manifest `resources/catalog/sage/assets.yaml` is written by `gbx:sage:gen --write` from the entries marked `managed: true` in the `assets` section of `resources/listings.yaml`; the same `--check` covers it. The catalog syncs it when the change merges to `main`.
  - A card's name, description, type, URL and tags come from its entry. Edit them there, not in the catalog: a sync overwrites them.
  - The catalog keeps what it sets itself, such as a thumbnail, the maintainer, demo resources and relationships. A sync leaves them alone.
  - After the merge, check the GeoBrix sub-domain in the catalog for the changed cards.
- After the examples gate, update each series' `tested_with` in `resources/examples.yaml` from the `geobrix_run` records in the executed notebooks. Set it to the release version the run's wheels record, so the "Tested with" line agrees with the listing prerequisite (the data cubes series needs 0.6.2 or later). Then run `gbx:sage:gen --write`.

## 3. Merge

- Merge to `main` with CI green. The docs deploy from `main` only.
- Fast-forward the release branch to the merge commit. The wheels record the tag's `GIT_SHA`, so the tag, the branch and the merge commit must match.

## 4. Tag and draft release

- Create a plain tag `vX.Y.Z` on the merge commit.
- Create the GitHub release as a draft titled "GeoBrix vX.Y.Z".

## 5. Package the JAR, docs zip and Dockerfile

- Run the "package geobrix artifacts" workflow with `ref=vX.Y.Z` and `attach_to_tag=vX.Y.Z`.
- Do not rerun it after the wheels are built. A rerun rebuilds the JAR, and the wheels then carry a different JAR.

## 6. Env wheels

- Build the `+env5` and `+env6` wheels with the JAR from that workflow run, verify both, and upload them to the release. See [`gbx:build:wheel`](scripts/commands/gbx-build-wheel.md), section "Release: building and attaching the env wheels".

## 7. DCS images

The release owner runs this step.

- Build the image for both architectures with [`gbx:dcs:build`](scripts/commands/gbx-dcs-build.md).
- Publish the candidates with [`gbx:dcs:publish --candidate`](scripts/commands/gbx-dcs-publish.md). Note each digest.
- Probe the candidates on DBR 19 through the notebook runner ([`gbx:test:notebooks`](scripts/commands/gbx-test-notebooks.md)).
- Publish the release tags with `gbx:dcs:publish --release --confirm X.Y.Z --expect-digest sha256:<digest>`.

## 8. Publish

- Put the digests in the DCS docs page (`docs/docs/installation/dcs.mdx`) and in the release body.
- Publish the release: not a draft, and marked latest.

## 9. After

- Confirm the docs site deployed. Open `https://databrickslabs.github.io/geobrix/llms.txt` and check that it names the new release line.
- Confirm `https://databrickslabs.github.io/geobrix/docs/versions` lists the new line.
- Update the catalog listings from the regenerated reports.
- Open the skills plugin pull request to the marketplace when `skills/geobrix` changed. After it merges, set `skills_plugin_published: true` in `resources/listings.yaml` and regenerate the reports.
- Refresh the catalog entries that describe GeoBrix so they name the new release.
- Review the GeoBrix area of the catalog for gaps.
