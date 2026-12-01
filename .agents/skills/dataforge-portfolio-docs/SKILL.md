---
name: dataforge-portfolio-docs
description: Write DataForge portfolio-facing docs - one-screen README, ADRs reviewed by the owner, platform and bus-matrix diagrams, evidence index, de-jargoned public docs, demo script and release notes.
---

# Portfolio-facing documentation

1. Audience: a mentor, hiring manager or senior data engineer skimming for two minutes. Plain English, short sentences. Internal codes (F13, AF12, G-C, Lane D, H-W9-x, S9…) appear only under `docs/process/`, with a glossary there.
2. README order: one-line value statement; one platform diagram (mermaid that renders on GitHub); a "What this proves" table (signal -> number -> link to evidence); tech stack; a local quickstart of at most 5 minutes with no cloud credentials; deep-dive links; honest limits; link to METERPROOF as the companion streaming + AI project.
3. Every number links to a receipt, CI run or report. Before removing or rewriting a claim, verify the current truth (for example "Work beyond Week 7 is out of scope" and "Managed Spark was not run" are stale after W8/W9 and the Dataproc run).
4. ADRs: `docs/adr/NNNN-<title>.md` with context, decision, alternatives considered, consequences, evidence links, status `Accepted`. Codex writes them in a natural engineer voice from repo facts and its decision log; the owner reviews them in the PR. `docs/ENGINEERING_DECISIONS.md` becomes an index of ADRs without the old review marker.
5. Normal engineering voice and no AI disclosure sections (owner decision D2). Remove the existing "AI assistance" README section and any review markers. Never invent human events (mentor statements, course completion, test scores).
6. Diagrams use the same names as the dbt models and DAG tasks: one platform diagram, one bus matrix, one lineage capture.
7. Demo script, 4 minutes: problem -> architecture -> live daily run and SLO dashboard -> failure drill and alert -> quality gate keeps last-good -> cost per run -> what I would do next.
8. Release notes: what changed, evidence, limits. The release verification record lives in `docs/releases/v1.0.0-platform.md` (the AGENTS.md M-plan override; `v1.0-local.md` stays as history). Tag only after exact-head CI is green on main.
9. Archive, don't delete: old week receipts stay reachable from the evidence index.
