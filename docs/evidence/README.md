# Evidence conventions

## Screenshot names

- `*_REAL.png` is an actual capture from the application or system being evidenced.
- `*_RENDERED.png` is an image rendered from a file or other source artifact; identify the source file alongside it.

## Receipts

Every receipt records the command, timestamp in ICT, exit code, key output lines, and git SHA. Cloud receipts also record the project, region, resource labels, and bytes billed. Link each reported number to the receipt or source that supports it.

## Public and private evidence

Publish sanitized summaries and evidence intended for review under `docs/evidence/m0/` through `docs/evidence/m9/`. Public evidence may contain resource names and counts, but must omit personal emails, billing-account identifiers, IAM member lists, secret values, and raw Terraform plans.

Keep full command output, local verification logs, Terraform plan files, and other sensitive operational detail under the ignored `codex/runs/<phase>/` paths. Do not copy private receipts into public documents; cite their sanitized public summaries instead.

## Phase folders

| Phase | Folder |
|---|---|
| M0 | `docs/evidence/m0/` |
| M1 | `docs/evidence/m1/` |
| M2 | `docs/evidence/m2/` |
| M3 | `docs/evidence/m3/` |
| M4 | `docs/evidence/m4/` |
| M5 | `docs/evidence/m5/` |
| M6 | `docs/evidence/m6/` |
| M7 | `docs/evidence/m7/` |
| M8 | `docs/evidence/m8/` |
| M9 | `docs/evidence/m9/` |

Existing Week 1–9 evidence stays at its current path and is treated as the historical archive. Do not move or delete it; add links from new M-Plan evidence when needed.
