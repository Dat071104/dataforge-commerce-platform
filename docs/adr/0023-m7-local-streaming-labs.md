# ADR 0023: Local streaming semantics labs

**Status:** Accepted

**Date:** 2026-12-10

## Context

The streaming labs require Kafka delivery-semantics experiments, Protobuf compatibility checks, and Pub/Sub behavior without using the production Pub/Sub service. The Pub/Sub emulator and Schema Registry have different feature coverage.

## Decision

Run the Kafka semantics experiments against the Week 8 local broker. Demonstrate loss and duplicate windows by separating record delivery from processing and commit. Use an idempotent transactional producer to compare `read_committed` with `read_uncommitted`: commit a record, abort a record, then commit a sentinel, and read both isolation levels through that sentinel so the comparison never depends on a mode-dependent record count. The corrected lab runs in the Week 8 CI Compose job and its receipt is the evidence.

Run Protobuf BACKWARD compatibility checks against the local Schema Registry. Run ordering, acknowledgment deadline/redelivery, and dead-letter forwarding against a separate local Pub/Sub emulator service. Generate an ephemeral emulator project label at runtime and do not save it in receipts. Never call the production Pub/Sub API.

The emulator test output labels every mapping row and result `Pub/Sub emulator`. The mentor workbook referenced during planning is not present in this repository, so the lab implements only the behavior areas specified for this exercise and does not infer extra workbook requirements.

## Consequences

- Kafka, Schema Registry, and Pub/Sub emulator artifacts are clearly separated.
- The Pub/Sub emulator service has its own Compose file and lifecycle; the Week 8 stack memory cap does not change.
- Emulator limitations remain visible: in particular, Pub/Sub Protobuf schema support is not claimed.
- W8 syllabus status remains PARTIAL until runtime receipts exist; W8-01 also requires an owner laptop receipt to become MET.
