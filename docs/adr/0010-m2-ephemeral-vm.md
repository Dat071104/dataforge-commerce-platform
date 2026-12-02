# ADR-0010: Use one ephemeral VM for the M2 scale measurements

**Status:** Accepted

**Date:** 2026-12-02

## Context

The 20-million-row generator and PostgreSQL EXPLAIN matrix exceed the available laptop memory and produce noisy timings while other local agent sessions are active. The owner explicitly approved a bounded cloud offload in RUN_M2 Part X.

## Decision

Use one on-demand `n2-standard-8` VM in `us-central1-a` (fall back only to the approved zones), with a 200 GB auto-delete SSD, a 12-hour maximum runtime and automatic deletion, no service account or scopes, and the `purpose=m2-scale` label. Use a git bundle of the exact branch head; no GitHub credential is installed on the VM.

Before the VM is created, add only two network-tagged firewall rules: allow IAP TCP:22 at priority 900 and deny public TCP:22/TCP:3389 at priority 1000 for tag `m2-scale`. Keep the existing default SSH and RDP rules unchanged. Verify IAP SSH succeeds and a direct external TCP:22 probe fails. Delete the VM and both temporary rules after receipts are copied back and verified.

## Alternatives considered

- Run on the laptop; this risks memory pressure and noisy measurements at the specified scale.
- Use Terraform for one short-lived batch VM; that adds state and configuration for an explicitly temporary resource.
- Use a service account or public SSH source; both add access beyond what the isolated workload needs.

## Consequences

The VM and two rules are temporary measurement infrastructure, not part of the DataForge platform. Reported cloud spend is a rate-based estimate until the owner checks the billing console.

## Evidence

- The exact execution boundary and resource limits are specified in `M_PLAN/RUN_M2.md` Part X.
- The SSH isolation result is recorded with the run receipts; no public IP address is published.
