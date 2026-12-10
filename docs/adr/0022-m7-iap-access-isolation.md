# ADR 0022: M7 VM access isolation

**Status:** Accepted

**Date:** 2026-12-09

## Context

The M7 runbook authorizes one short-lived streaming VM, IAP-only SSH, and requires project-level SSH keys to remain unchanged. The project metadata reports OS Login disabled. Changing project metadata or adding a project-wide SSH key would violate the M7 isolation rules.

## Decision

Create the M7 VM with `block-project-ssh-keys=TRUE`. Use IAP SSH with a VM-instance-scoped key, and verify the project SSH-key hash before VM creation, after access, and at teardown. Do not enable or modify project-level OS Login metadata.

## Consequences

- IAP is the only network path used for SSH.
- Project-level SSH keys remain unchanged.
- Any instance-scoped key material is limited to the ephemeral VM and disappears when the VM is deleted.
- If the key cannot be scoped to the instance, stop cloud operations and report the mismatch.
