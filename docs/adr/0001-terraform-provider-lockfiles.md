# ADR-0001: Commit Terraform provider lockfiles for every root

**Status:** Accepted

**Date:** 2026-12-01

## Context

The Airflow VM Terraform configuration had an untracked `.terraform.lock.hcl`, while the repository's other Terraform roots already commit lockfiles. The lockfiles pin the selected `hashicorp/google` provider version and package checksums. Committing one for every root keeps provider installation consistent across developer machines and CI.

## Decision

Track `.terraform.lock.hcl` in every Terraform root, including `cloud/terraform/airflow_vm`.

## Alternatives considered

- Keep the Airflow VM lockfile untracked and initialize providers separately on each machine.
- Add the lockfile to `.gitignore`.
- Generate multi-platform hashes with `terraform providers lock`.

## Evidence

- All four committed roots (`dev`, `week7_ops`, `week9_dataops`, `airflow_vm`) pin `hashicorp/google` 8.9.0 with the same `h1:Y1Xegnr/rzY3Jm3r9j/yQG7LEMld+TYIPByRLRIho64=` hash. This keeps the Airflow VM root aligned with the existing convention.
- [Terraform static validation (never apply) (airflow_vm), successful CI job](https://github.com/Dat071104/dataforge-commerce-platform/actions/runs/46577232728/job/142402662698).

## Consequences

Terraform initializes with the provider versions and checksums recorded for each root. Any provider change must include a reviewed lockfile diff and follow the repository's Terraform runbook.
