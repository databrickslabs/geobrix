---
paths:
  - "python/geobrix/src/databricks/labs/gbx/**"
  - "rust/**"
  - ".superpowers/specs/**"
  - ".superpowers/plans/**"
---

# Rust assessment (standing guidance)

Every design or change to a path where Python touches rows gets a Rust assessment. This applies to a new
capability, a new function family, or a hot path found in a review or a bench. Assess it; do not build it. The
decision record is the register `.superpowers/prompts/features/2026-11-01-rust-revisit-register.md`: read it, and
`grep -rn "RUST-REVISIT" .superpowers/`, before any Rust proposal.

## What the assessment says (one short section in the spec, or a note in the plan)

1. **Where Python touches rows.** Name each per-row or per-batch Python step. A step that Spark, the JVM, GDAL, GEOS
   or PROJ already runs in C is not a Rust candidate on its own.
2. **Kernel-bound or boundary-bound.** Estimate the kernel's share of the time per row against a floor form (the same
   call with a no-op kernel). Rust can win only on the kernel share.
3. **Batch first.** A row-at-a-time or pickled UDF is fixed by batching (Arrow, one vectorised call per batch)
   before Rust is considered. Measure again after batching; the ratio that counts is Rust against the batched Python.
4. **Estimated ratio and confidence.** Give MEASURED, ESTIMATED or UNMEASURED, and the basis.
5. **The register row.** Add the candidate to the register's section 7 table. Tag the code and plan locations
   `RUST-REVISIT`. Record a "no candidate" row too, with the reason, so the question is not asked again.

## The bars (user rulings; do not change them without a new ruling)

- No firm 2x gate (user ruling 2026-11-06). Track every candidate's ratio. A later run may target candidates at
  1.5x, or even 1.3x. Never dismiss a candidate as "below the bar".
- Measurement order: `gbx:bench:local-timing`, then a small 1x cluster round through the gbx runners, then the
  ladder. Compare Serverless only with Serverless, as ratios to the floor or to peer forms.

## What 0.6.0 measured (use these as priors)

- Pure arithmetic over coordinates wins big: the BNG east/north kernel is 12-20x (kept, shipping).
- Rust that only replaces glue around a C library is about 1x: the Rust GDAL decode was 0.81-1.64x (dropped).
  Expect the same for work that is mostly GEOS or PROJ (makevalid, transforms, tessellation).
- A "boundary-bound" claim must be measured: one was refuted (BNG kring, estimated about 3x, later about 1.8x after
  batching made Python faster).
- Per-call set-up can dominate (a PROJ transformer at 40 ms per chip). Cache it in Python first, then reassess.
