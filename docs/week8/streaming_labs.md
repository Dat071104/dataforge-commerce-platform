# Streaming semantics labs

These are local lab exercises. Receipts are saved under `docs/evidence/m7/m73/`; generated keys, topics, and subscriptions are temporary emulator data.

Install the streaming integration dependencies before running the host-side lab commands. On the M7 VM, `bash scripts/m7/install_host_requirements.sh` creates the lab venv and installs `labs/streaming_cdc/requirements-integration.txt`, including the Pub/Sub client used by the emulator exercise. Use `~/.venvs/dataforge-m7-py311/bin/python` for the module commands below on that VM.

Before the live labs, run `bash scripts/m7/run_fixture_tests_in_compose.sh` on the VM. It runs the streaming CDC fixture/unit suite with Spark parity required, stores JUnit results under the ignored `_state` directory, then prepares the Compose images used by the labs.

## Kafka semantics

Run after the Week 8 local Compose stack is healthy:

```sh
python -m labs.streaming_cdc.kafka_semantics --receipt docs/evidence/m7/m73/kafka_semantics.json
```

The lab checks that repeated messages with one key land on one partition in offset order, records the assignment before and after a consumer joins and leaves a group, and demonstrates the offset boundary around processing and commit. The auto-commit probe shows the loss window when a fetched record is committed before processing. The manual-commit probe simulates a crash after processing but before commit and shows the duplicate on restart. An idempotent transactional producer writes, in three transactions, one committed record, one aborted record and a committed sentinel. Both isolation levels then read the partition from the start through that sentinel, so neither reader stops on a mode-dependent record count. The lab asserts the complete observed sequences, their offsets, the consumer's stopping position and the partition end offset: `read_committed` must observe exactly the committed record and the sentinel, `read_uncommitted` must additionally observe the aborted record between them, and a sentinel that never arrives is an error. Offline negative-control tests make a client that exposes aborted data in both modes fail this check.

CI result: [`kafka_semantics.json`](../evidence/m7/m73/kafka_semantics.json) is the unmodified output of the corrected lab, run by the `Compose integration (T1-T11)` job of [Week 8 CI run 48549252821](https://github.com/Dat071104/dataforge-commerce-platform/actions/runs/48549252821) on PR code `db41a4e` against the Week 8 Compose stack (the CI runner, not the M7 VM; SHA-256 `a616860e3f87...`). It records ordered offsets for one key, changed assignments on both join and leave, the auto-commit loss window and the manual-commit duplicate window. For transactions, `read_committed` observed `committed-record` (offset 0) and `committed-sentinel` (offset 4), while `read_uncommitted` also observed `aborted-record` (offset 2); both stopped at position 6, equal to the partition end offset, since offsets 1, 3 and 5 hold transaction markers. This replaces the earlier VM receipt, whose transaction proof stopped `read_committed` after one record and could not detect a client that ignored isolation.

## Protobuf compatibility

Run against the local Schema Registry after the Week 8 stack is healthy:

```sh
python -m labs.streaming_cdc.protobuf_lab --receipt docs/evidence/m7/m73/protobuf_compatibility.json
```

The harness creates a uniquely named local subject, sets `BACKWARD`, registers a base Protobuf message, adds an optional field, then changes an existing field's wire type. It requires the compatible registration to succeed and the incompatible registration to return HTTP 409. Each request body and response status/body is retained in the receipt. The subject is local to this disposable Schema Registry; the receipt labels the environment as local emulator.

VM result: [`protobuf_compatibility.json`](../evidence/m7/m73/protobuf_compatibility.json) records `BACKWARD` accepted, the optional-field change accepted, and the incompatible field-type change rejected with HTTP 409.

## Pub/Sub emulator

Run the Pub/Sub emulator lab on the M7 VM; it starts only the separate `pubsub-emulator.compose.yaml` service and always tears that service down:

```sh
python -m labs.streaming_cdc.pubsub_emulator --receipt docs/evidence/m7/m73/pubsub_emulator.json
```

The lab checks ordering for one synthetic ordering key, waits past a 10-second acknowledgment deadline and verifies redelivery, then nacks a poison message until the configured dead-letter policy forwards it. The receipt records the observed attempt count and marks the entire environment `Pub/Sub emulator`. The Kafka mapping table uses the same label on every row.

VM result: [`pubsub_emulator.json`](../evidence/m7/m73/pubsub_emulator.json) records five ordered messages, acknowledgment-deadline redelivery, and DLQ forwarding after five delivery attempts. Every scenario and mapping row labels the environment `Pub/Sub emulator`.


The official [Pub/Sub emulator documentation](https://cloud.google.com/pubsub/docs/emulator) lists ordering and dead-letter forwarding as supported features, and documents that emulator IAM is not supported. The emulator also does not support Protobuf schema registration; therefore, the Protobuf compatibility lab uses the local Schema Registry and does not claim Pub/Sub Protobuf support.

The mentor workbook referenced during planning is not present in this repository. This lab documents and tests the four behavior areas explicitly defined for the streaming exercise and does not infer extra workbook requirements.

The sheet-07 P1-P4 workbook is unavailable here, so those specific checks remain unverified; the mapping below records the documented Kafka-to-emulator concepts only.

| Environment label | Kafka concept | Pub/Sub emulator concept | Mapping note |
|---|---|---|---|
| Pub/Sub emulator | Topic | Topic | Named publish destination. |
| Pub/Sub emulator | Partition key | Ordering key | Kafka maps a key to one partition; Pub/Sub emulator orders messages sharing a key when ordering is enabled. |
| Pub/Sub emulator | Consumer group and committed offset | Subscription and acknowledgment | Kafka stores a group offset; Pub/Sub emulator tracks acknowledgments per subscription message. |
| Pub/Sub emulator | Offset replay | Nack, expired acknowledgment deadline, or seek/replay | Both can redeliver; consumers need idempotent processing. |
| Pub/Sub emulator | Dead-letter topic and consumer group | Dead-letter topic and subscription policy | Pub/Sub emulator forwarding is best-effort; its IAM behavior is not emulated. |

## Laptop receipt

When the owner laptop is free, run:

```sh
python -m labs.streaming_cdc.cli laptop-receipt
```

The command requires at least 6,144 MiB of host RAM available and the full 5,376 MiB Docker Compose cap. It does not start containers when either preflight fails or when a Week 8 stack is already active. On success it starts the stack, runs the source-to-silver parity test and the Kafka per-key ordering test, writes a timestamped sanitized receipt, and removes the stack and its volumes. Until that owner-laptop receipt exists, the laptop evidence remains incomplete; VM evidence is recorded separately.

## Cost and teardown

The Protobuf and Pub/Sub emulator receipts were produced on the same ephemeral M7 VM as the M7.2 latency runs; the corrected Kafka lab ran on the CI runner and used no VM. The VM was deleted after the receipts were copied back. Usage, the price-page estimate and its exclusions are recorded in the [cost receipt](../evidence/m7/cost_estimate.json) and [M7 cost ledger entry](../finops/cost_ledger.md#m7-streaming-latency-and-labs-2026-12-10); no cloud Pub/Sub, BigQuery or GCS resource was used.
# Connector archive cache

CI restores a pinned connector archive into the Connect build context and verifies its SHA-256 before use. On a cache miss it downloads the archive with bounded retries; it verifies a warm reuse as well. For an uncached local Compose build, the Dockerfile downloads and verifies the same pinned archive inside the image. The archive is ignored by Git.
