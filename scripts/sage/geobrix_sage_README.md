# GeoBrix catalog listings

This repository holds the catalog listings of [GeoBrix](https://github.com/databrickslabs/geobrix): one report and one
field file for each of 39 listings. Do not edit them by hand. The GeoBrix repository generates them from its capability
inventory, its example manifest and its function manifest.

## Layout

- `listings/<id>.md`: the report, with the four headings of the catalog's submission guide.
- `listings/<id>.json`: the title, the links, the `client_ref` (the same as the id), the fields and, for a Silver
  listing, the level.

The listings are the library (`geobrix-library`), thirteen example series (`geobrix-example-<series>`) and 25 capability
guides (`geobrix-guide-<topic>`).

## Regenerate

From a checkout of the GeoBrix release you want to describe, run:

```bash
bash scripts/commands/gbx-sage-gen.sh --out <this folder>
```

Check this folder against the checkout without writing:

```bash
bash scripts/commands/gbx-sage-gen.sh --check --out <this folder>
```

Review the diff, commit it, and apply the changed listings to the catalog.

## Apply

For each changed listing, submit the report as the `report`, the file's `title`, `links` and `fields` as they are, the
`level` when there is one, and the `client_ref` as the idempotency key. Re-sending a listing with the same `client_ref`
updates it. Apply a listing only with the owner's go-ahead.
