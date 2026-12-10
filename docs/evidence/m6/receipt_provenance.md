# Spark receipt assembly and recovered provenance

The initial measurements and the VM5 revision are separate batches. No measurement was rerun for this provenance correction. Timings, task/resource totals and final event-log plans remain unchanged.

| Batch | Canonical manifest SHA256 | Raw manifest file SHA256 | Measured application ID |
|---|---|---|---|
| Initial | `3912c87f93595bd775eaa6728260962ef375e898c59c08441a7962f451074ae1` | `9e46b1b8866857cf230d2b4e74fe617f05f468235ae5b6a821c945e833f9649f` | `local-1796720631089` |
| VM5 revision | same canonical SHA | `0b70be26fa0434dbb337e5bac6eabf417fb470d8c4e26a0155ba0c3ee8c9255b` | `local-1796829162376` |

The initial dataset/runtime fields were recovered from the saved pre-merge receipt, also present in Git at `2d2203b:docs/evidence/m6/spark_depth_receipt.json`. They are now retained in `measurement_batches.initial`. The VM5 application ID was recovered from the saved History Server capture metadata. It is recorded in the revision runtime with its recovery source; it was not newly measured by this correction.

The [capture metadata](spark_ui_capture_metadata.json) records default group `m6-skew-default_no_aqe-timed-0-6c2aecdf`, SQL 8, jobs 22/23 and stage 58. The receipt's stage has 96 successful tasks, median 230.5 ms and max 6,263 ms, matching the capture. SQL 9 belongs to the AQE timed-0 group. The assembly script checks these relationships and adds both group IDs to the metadata.

The stable canonical hash excludes `versions`, `timestamps` and the stored `manifest_sha256` itself, matching `dataforge.generator_v2.manifest.manifest_sha256`. The raw manifest contains generated timestamps and versions, so its byte SHA differs between generations. VM5 recomputed the canonical SHA before staging and saved the verification result; 25 used input files (1,014,739,412 bytes) were hash/size checked. The original VM-side wrapper performed this recomputation explicitly. The committed `verify_m2_manifest` now performs it directly, rejecting stale stored identities, and has an offline equivalence test against the generator's canonical function. The stdlib hash helper avoids adding NumPy to the Spark image.

The raw VM files have been deleted with the VM. Assembly consumes the saved verification record; it does not claim to re-read those deleted files. For future regenerated data, run this before measurement:

```bash
python -c "from pathlib import Path; from labs.spark_depth.experiments import verify_m2_manifest; print(verify_m2_manifest(Path('.local/m2/data/large-seed42')))"
```

The committed assembly command replaces only skew/cache/W6 and preserves the original shuffle sweep, file sizing and Delta blocks. Use the recovered artifact files (retained outside Git) as inputs:

```bash
git show 2d2203b:docs/evidence/m6/spark_depth_receipt.json > initial.json
python -m labs.spark_depth.receipt \
  --initial initial.json --fix1 fix1_cells.json \
  --verification generator_manifest_verification.json \
  --capture spark_ui_capture_metadata.json \
  --source-commit 2d2203b6cf3376e67a92cd671981ecaba36f0840 \
  --output merged.json --capture-output linked_captures.json
```

To reproduce the assembly using only the published receipt's preserved batches and capture metadata, without downloading raw logs or starting Spark:

```bash
python -m labs.spark_depth.receipt \
  --published docs/evidence/m6/spark_depth_receipt.json \
  --capture docs/evidence/m6/spark_ui_capture_metadata.json \
  --output rebuilt.json --capture-output rebuilt_captures.json
```

The skew `unexecuted_plan_excerpt` fields retain the original unordered-frame plan bytes. AQE excerpts can show `isFinalPlan=false` because collection executes an ordered derived frame. The authoritative measured plans are `runs[].event_metrics.event_log_final_plan`. W6's separate `executed_plan` and `executed_plan_excerpt` describe the summary actually collected, and retain their final-plan verification.
