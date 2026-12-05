#!/usr/bin/env python3
"""Seed a Genie Space's instructions + example SQLs from docs/GENIE-SPACE.md.

The DAB `genie_space` resource only re-applies the table set
(genie_space.geniespace.json) on every deploy, which WIPES any instructions /
example SQL curated in the UI. This script re-seeds that curation from the
tracked single source of truth (docs/GENIE-SPACE.md, blocks A and B) via the
Genie spaces update API, so a redeploy no longer means manual re-pasting.

Schema notes (reverse-engineered — the update API validates serialized_space
loosely and only surfaces one error at a time):
  - instructions.text_instructions[]:      {id, content: [str, ...]}
  - instructions.example_question_sqls[]:  {id, question: [str], sql: [str]}
  - `id` MUST be a 32-char lowercase hex string (no hyphens).
  - example_question_sqls MUST be sorted by id.
We derive each id deterministically from an md5 of its content, so re-runs are
idempotent (same content -> same id) and the sort is stable.

The payload is built and applied by `databricks.labs.gbx.genie.space`
(`build_serialized_space` + `apply_space(..., merge=True)`): the DAB resource
owns the table set, so the update keeps the space's existing tables and version
and replaces only the text instructions and example SQLs. The md5 ids come from
that module's `_hid`, so they are unchanged for unchanged text.

Auth: the Databricks SDK `WorkspaceClient(profile=...)`, the same OAuth profile
as the rest of the gbx palette. Requires the profile to be valid
(`databricks auth profiles`). `--dry-run` prints the payload and makes no call.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

try:
    from databricks.labs.gbx.genie.space import apply_space, build_serialized_space
except ImportError:  # run from a checkout without the wheel installed
    _src = Path(__file__).resolve().parents[4] / "python" / "geobrix" / "src"
    sys.path.insert(0, str(_src))
    import databricks

    if hasattr(databricks, "__path__"):  # `databricks` may already be a regular package (SDK)
        databricks.__path__.append(str(_src / "databricks"))
    from databricks.labs.gbx.genie.space import apply_space, build_serialized_space

_SPACES_PATH = "/api/2.0/genie/spaces"


def parse_block_a(md: str) -> str:
    """Extract the block-A instruction text (the fenced body under 'Paste block A')."""
    m = re.search(
        r"### Paste block A.*?\n```\n(.*?)\n```",
        md,
        re.DOTALL,
    )
    if not m:
        raise SystemExit("Could not find 'Paste block A' fenced block in GENIE-SPACE.md")
    return m.group(1).strip()


def parse_block_b(md: str) -> list[tuple[str, str]]:
    """Extract (question, sql) pairs from block B.

    Each example is a `**Title** — *"QUESTION"*` line followed by a ```sql fence.
    The italicised quoted phrase is the natural-language question Genie matches on.
    """
    b = md.split("### Paste block B", 1)
    if len(b) != 2:
        raise SystemExit("Could not find 'Paste block B' section in GENIE-SPACE.md")
    body = b[1]
    # Pair each example header (with a "..." question) to the next sql fence.
    pairs: list[tuple[str, str]] = []
    # Split on example headers; capture the quoted question and the following sql.
    example_re = re.compile(
        r'\*\*.*?\*\*.*?[""\"](?P<q>[^""\"]+)[""\"].*?\n```sql\n(?P<sql>.*?)\n```',
        re.DOTALL,
    )
    for m in example_re.finditer(body):
        q = m.group("q").strip()
        sql = m.group("sql").strip()
        if q and sql:
            pairs.append((q, sql))
    if not pairs:
        raise SystemExit("Parsed zero example SQLs from block B — check GENIE-SPACE.md formatting")
    return pairs


def get_space(client, space_id: str) -> dict:
    return (
        client.api_client.do(
            "GET",
            f"{_SPACES_PATH}/{space_id}",
            query={"include_serialized_space": "true"},
        )
        or {}
    )


def build_payload(instr_text: str, examples: list[tuple[str, str]]) -> dict:
    """The serialized_space fragment to apply: instructions only (the DAB resource owns the tables)."""
    return build_serialized_space([], [], instr_text, examples)


def main() -> int:
    ap = argparse.ArgumentParser(description="Seed Genie Space instructions + examples from GENIE-SPACE.md")
    ap.add_argument("--space-id")
    ap.add_argument("--warehouse-id")
    ap.add_argument("--profile")
    ap.add_argument("--docs", default=str(Path(__file__).resolve().parents[1] / "docs" / "GENIE-SPACE.md"))
    ap.add_argument("--dry-run", action="store_true", help="Print the payload that would be written; make no call")
    args = ap.parse_args()
    if not args.dry_run:
        for opt in ("space_id", "warehouse_id", "profile"):
            if not getattr(args, opt):
                ap.error(f"--{opt.replace('_', '-')} is required unless --dry-run")

    md = Path(args.docs).read_text(encoding="utf-8")
    instr_text = parse_block_a(md)
    examples = parse_block_b(md)

    new_ss = build_payload(instr_text, examples)
    ex_objs = new_ss["instructions"]["example_question_sqls"]

    print(f"Parsed: 1 text-instruction block ({len(instr_text)} chars), {len(ex_objs)} example SQLs:")
    for e in ex_objs:
        print(f"  - {e['question'][0]}")

    if args.dry_run:
        print("\n[dry-run] payload merged into the space's existing tables/version (no call made):")
        print(json.dumps(new_ss, indent=2))
        print("\n[dry-run] not writing.")
        return 0

    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient(profile=args.profile)
    title = get_space(client, args.space_id).get("title", "")
    apply_space(
        title,
        args.warehouse_id,
        "",
        new_ss,
        space_id=args.space_id,
        client=client,
        merge=True,
    )
    # Verify round-trip.
    verify = json.loads(get_space(client, args.space_id).get("serialized_space") or "{}").get("instructions", {})
    n_text = len(verify.get("text_instructions", []))
    n_ex = len(verify.get("example_question_sqls", []))
    if n_text < 1 or n_ex != len(ex_objs):
        raise SystemExit(
            f"Verification failed: space now has {n_text} text blocks, {n_ex} examples (expected 1, {len(ex_objs)})"
        )
    print(f"\nSeeded OK: {n_text} instruction block, {n_ex} example SQLs written to space {args.space_id}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
