# Four-minute demonstration script

**0:00–0:30 — Problem.** Explain the synthetic commerce workload and why repeatable ingestion, explicit grain and trustworthy publication matter.

**0:30–1:10 — Architecture.** Follow the [platform overview](../../README.md) from source through warehouse and quality checks. Use the [bus matrix](../modeling/bus_matrix.md) to explain grain and shared dimensions. Show the [CI fixture lineage capture](../evidence/m8/marquez-ci-fixture-lineage.png), identified as a historical fixture rather than a live graph.

**1:10–1:50 — Daily run and SLO.** Show live status only if the operator provides a current, authorized demonstration. Otherwise use the documented [SLO design](../ops/slo.md) and state that a live run is pending.

**1:50–2:30 — Failure and alert.** Explain a recorded failure and the alert path using the [fault matrix](../week9/evidence/fault_matrix.md). A live drill and human acknowledgement require their own receipts.

**2:30–3:00 — Quality gate.** Explain how a failed candidate leaves the last good publication in place; show [publication controls](../../src/dataforge/dq/wap.py) and their tests.

**3:00–3:30 — Cost.** Unit-cost report and independent verification are pending acceptance. Show the [cost design](../finops/cost_design.md) as a forecast, not an invoice or a measured daily cost.

**3:30–4:00 — Next steps.** Complete the long-running reliability evidence, independent cost verification, owner ADR review and the real mentor demonstration. A narrated video remains pending; a script or still image is not a video.

## Capture provenance

The Marquez frame is an authentic CI fixture screenshot, not a live soak capture. Source: [fixture evidence](../evidence/m8/marquez-ci-fixture-lineage.png), committed on 2026-12-10; run and commit are documented in [its receipt](../evidence/m8/m8_2_ci_fixture_lineage.md), SHA-256 `9dbc558188890aa7ae504009cfd2d81a2a4659827b710822d78c15a9e807a026`. The script links the original; no copy, masking or padding is applied. A genuine pipeline-and-dashboard GIF remains pending source frames with provenance and an authorized operator capture.
