"""`gbx:sage:gen`: write or check what is generated from the capability inventory, the examples and the manifest.

- `--write` (the default without `--out`): write the "What this shows" block of every example series and the
  `functions.md` and `recipes.md` of every skill of the plugin in `skills/geobrix`, and the catalog manifest
  `resources/catalog/sage/assets.yaml` (the entries of `resources/listings.yaml` marked `managed: true`).
- `--check`: exit 1 when a block, a skill resource or the catalog manifest is missing or out of date. With `--out`, also when the listing
  files in that folder differ from what would be written.
- `--out DIR`: write `DIR/listings/<id>.md` and `<id>.json` for each of the 37 listings, and `DIR/README.md`. The folder is
  not part of this repository; with `--check` it is only read.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Dict, List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import blocks  # noqa: E402
import catalog_manifest  # noqa: E402
import listings  # noqa: E402
import skills  # noqa: E402

README_TEMPLATE = Path(__file__).resolve().parent / "geobrix_sage_README.md"


def render_files() -> Dict[str, str]:
    """Every file `--out` holds, by path relative to the folder."""
    files: Dict[str, str] = {"README.md": README_TEMPLATE.read_text()}
    for item in listings.build_all():
        files[f"listings/{item.id}.md"] = item.report
        files[f"listings/{item.id}.json"] = (
            json.dumps(item.to_json(), indent=2, ensure_ascii=False) + "\n"
        )
    return files


def check_out(out: Path, files: Dict[str, str]) -> List[str]:
    """One finding per file that is missing, differs, or is a listing file this tool no longer writes."""
    findings = []
    for rel, text in sorted(files.items()):
        path = out / rel
        if not path.is_file():
            findings.append(f"{rel}: missing in {out}; run gbx:sage:gen --out")
        elif path.read_text() != text:
            findings.append(
                f"{rel}: differs from what gbx:sage:gen writes; run gbx:sage:gen --out"
            )
    folder = out / "listings"
    if folder.is_dir():
        for path in sorted(folder.iterdir()):
            if path.suffix in (".md", ".json") and f"listings/{path.name}" not in files:
                findings.append(
                    f"listings/{path.name}: no listing has this id any more; remove it from {out}"
                )
    return findings


def write_out(out: Path, files: Dict[str, str]) -> None:
    for rel, text in files.items():
        path = out / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(
        prog="gbx:sage:gen",
        description=__doc__,
        formatter_class=argparse.RawTextHelpFormatter,
    )
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument(
        "--write",
        action="store_true",
        help="write the example blocks, the skill resources and the catalog manifest (the default without --out)",
    )
    mode.add_argument(
        "--check",
        action="store_true",
        help="exit 1 on drift in the blocks, the skill resources and the manifest (and in --out, when given)",
    )
    ap.add_argument(
        "--out",
        type=Path,
        help="folder for the listing reports and field files, outside this repository",
    )
    args = ap.parse_args(argv)

    findings: List[str] = []
    if args.check:
        findings += blocks.apply(write=False)
        findings += skills.apply(write=False)
        findings += catalog_manifest.apply(write=False)
        if args.out:
            findings += check_out(args.out, render_files())
    else:
        if args.write or not args.out:
            findings += blocks.apply(write=True)
            findings += skills.apply(write=True)
            findings += catalog_manifest.apply(write=True)
        if args.out:
            files = render_files()
            write_out(args.out, files)
            print(f"wrote {len(files)} files to {args.out}")
    for line in findings:
        print(line)
    if findings:
        print(f"{len(findings)} finding(s)")
        return 1
    if args.check:
        print("gbx:sage:gen: no drift")
    return 0


if __name__ == "__main__":
    sys.exit(main())
