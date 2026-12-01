# ADR-0002: Use the existing Week 9 Terraform state prefix

**Status:** Accepted

**Date:** 2026-12-01

## Context

The `week9_dataops` Terraform root has no local backend configuration. A read-only listing of the configured state bucket found one object whose prefix matches this root: `week9_dataops/default.tfstate`. The other listed objects belong to the dev root, Week 7 roots, or the state-backend-bucket root.

## Decision

Configure the local, ignored `backend.hcl` for `week9_dataops` to use its existing root-matching state prefix. Keep the state bucket name and backend config out of version control.

## Alternatives considered

- Park the plan and request the backend config from the owner, although the read-only listing identifies one exact root match.
- Use `terraform/state-backend-bucket/default.tfstate`; this belongs to a different Terraform root.
- Guess a generic `week9` prefix; no object with that prefix appeared in the listing.

## Evidence

- The private read-only listing and prefix evaluation are saved at `codex/runs/M0.2/week9-state-prefixes.txt` and `codex/runs/M0.2/week9-prefix-evaluation.txt`.
- The local backend config is ignored by `cloud/terraform/week9_dataops/.gitignore`.
- [Terraform preflight summary](../evidence/m0/terraform_summary.md): the Week 9 plan shows No changes with the close-out variable file, so the prefix holds the live state. The raw bucket listing stays private.

## Reversal

Point the ignored `backend.hcl` at another prefix and re-run `init -reconfigure`; no state object is moved.

## Consequences

`terraform init` can read the existing Week 9 state so the required plan can verify drift without creating a parallel empty state. No state object or cloud resource is changed by this decision.
