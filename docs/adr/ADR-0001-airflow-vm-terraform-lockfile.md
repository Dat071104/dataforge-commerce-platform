# ADR-0001: Track the Airflow VM Terraform provider lockfile

**Status:** Accepted

**Date:** 2026-12-01

## Context

The Airflow VM Terraform configuration had an untracked `.terraform.lock.hcl`. It records the selected `hashicorp/google` provider version (8.9.0) and package checksums. Leaving it untracked can make provider installation vary between developer machines and CI.

## Decision

Commit `cloud/terraform/airflow_vm/.terraform.lock.hcl` with the Terraform configuration.

## Consequences

Terraform initializes with the same provider version and verified package checksums across environments. Any provider change must include a reviewed lockfile diff and follow the repository's Terraform runbook.
