# W8-05 — Kafka, Schema Registry, and Flink

## Resources
- [Confluent Developer courses](https://developer.confluent.io/courses/) — accessed 2026-12-01.
- [Apache Kafka 101](https://developer.confluent.io/courses/apache-kafka/events/), [Schema Registry 101](https://developer.confluent.io/courses/schema-registry/key-concepts/), and [Apache Flink 101](https://developer.confluent.io/courses/apache-flink/intro/) — official course pages, accessed 2026-12-01. The official page outlines were checked and saved privately; this note does not reproduce transcripts.

Completion: not confirmed by the owner

## What this week asks
Build a vocabulary for event streams, data contracts, and stateful stream processing. The syllabus names Kafka, Schema Registry, and Flink; the official course pages introduce those topics. This note connects them to the repository's local CDC exercise and does not claim production-streaming experience.

## Concept → DataForge map
| Concept | DataForge path | How it connects |
|---|---|---|
| Event envelope and keys | `labs/streaming_cdc/envelopes.py` | Defines the event shape used by the local CDC exercise. |
| Schema compatibility boundary | `labs/streaming_cdc/registry.py`, `tests/streaming_cdc/test_envelopes.py` | Exercises schema registration and compatibility behavior in the lab. |
| Ordering and dedupe | `labs/streaming_cdc/windows.py`, `tests/streaming_cdc/test_windows.py` | Demonstrates per-key ordering and duplicate handling. |
| End-to-end local lab evidence | `docs/week8/adr_cdc_streaming.md`, `docs/week8/evidence/README.md` | Records the bounded exercise and its evidence without presenting it as a production service. |

## Exercises on DataForge
Run these from the repository root in PowerShell. The integration stack is not started by these commands.
```powershell
.\.venv\Scripts\python.exe -m pytest tests/streaming_cdc/test_stream_config.py -q
.\.venv\Scripts\python.exe -m pytest tests/incremental/test_source_oracle.py -q
rg -n "^## " docs/week8/README.md
```
Expected results: stream-configuration tests pass, the incremental oracle tests pass or report their documented opt-in skip, and the final command lists the Week 8 evidence sections. The local lab is bounded CI evidence; it is not a continuously running Kafka or Flink deployment.

## Explain-back
1. What is an event, and how does it differ from a current-state row?
2. Why should a producer and consumer share a schema contract?
3. What does per-key ordering protect?
4. Why do event time and processing time differ?
5. What evidence is needed before calling a stream processor production-ready?

## Where DataForge goes deeper
M7 advances the CDC, late-data, and streaming labs. M8 adds governance and lineage. These phases build on the local tests; they do not retroactively turn course study into a completion claim.
