# GCP Dataproc Distributed Spark Skew Benchmark (v1.1)

STATUS: LIVE_COMPLETE_TEARDOWN_VERIFIED

This document records the Middle-DE v1.1.0 distributed Spark skew benchmark
package and its validated live run. The package, Terraform module, plan safety
checker, PySpark job, FinOps calculator, report renderer and offline tests are
built and verified locally. After two failed owner-authorized ephemeral
attempts on 2026-12-22 (live-only PySpark job-group API misuse), a third
authorized run completed with status `COMPLETE` and semantic parity `PASS`.
Every measured number below comes from the sanitized validated receipt at
[`../evidence/v11/dataproc_skew_receipt.json`](../evidence/v11/dataproc_skew_receipt.json);
no benchmark number is fabricated. After the run the cluster and staging
bucket were destroyed and verified absent (`NOT_FOUND`/`404`). See
"Live results" and "Live attempts on 2026-12-22" below.

## Why upgrade from M6 single-node Spark to distributed Dataproc?

The M6 baseline (`docs/perf/spark_skew_and_tuning.md`) ran Spark 3.5.9 on a
single host in a Docker-limited `local[4]` session (4 CPUs, 16 GiB) with a 4 GiB
driver. That answered single-JVM questions but could not exercise the failure
modes of a real multi-node shuffle:

- **Cross-node network shuffle:** all M6 shuffle bytes were process-local. A
  distributed cluster exposes the remote vs local shuffle-read split, which is
  the dominant new cost on a YARN cluster and can be reduced by broadcast or
  AQE skew splitting.
- **Per-executor spill and GC:** single-JVM heap pressure cannot separate
  memory spill, disk spill and executor JVM GC time across executors. Dataproc
  runs one JVM per executor on separate worker nodes, so GC ratio and spill
  are real distributed measurements.
- **Task skew across executors and nodes:** a hot `product_id` (~15.8% of order
  items) creates long-tail tasks on whichever executors host the hot
  partitions. Measuring task p50, p95, max and max/median skew ratio on the
  distributed job shows whether M6 tuning conclusions survive real shuffle
  boundaries.
- **Spot FinOps:** Dataproc allows Spot secondary workers. The v1.1 package
  quantifies the Spot savings against on-demand rates while keeping total
  workers, machine types and auto-delete TTLs hard-capped.
- **Apples-to-apples scale:** the v1.1 generator reproduces the M6 skew profile
  deterministically (5,000 products, top-1 product 15.8334%, top-10 products
  42.4177% of order items) at 20M rows by default (up to 50M hard cap), so the
  live run compares directly with M6.

### Published M6 reference (not a v1.1 result)

The table below is copied from M6 single-node `local[4]` measurements only as
the comparison baseline for the future live run:

| M6 strategy (local[4]) | Median (s) | p95 (s) | Shuffle read (B) | Shuffle write (B) | Spill memory / disk (B) | Join-stage max/median task ratio |
|---|---:|---:|---:|---:|---:|---:|
| Default | 12.760 | 13.565 | 180,627,274 | 180,157,418 | 0 / 0 | 24.77x |
| AQE skew join | 11.755 | 12.339 | 180,025,435 | 179,854,994 | 0 / 0 | 2.10x |
| Manual salting, factor 16 | 15.154 | 15.511 | 277,833,113 | 277,197,090 | 0 / 0 | 2.84x |
| Broadcast | 7.446 | 7.862 | 60,351 | 33,421 | 0 / 0 | 1.01x |

Source: `docs/perf/spark_skew_and_tuning.md` (M6 `order_items` join benchmark).
These numbers are **M6 reference values**, not v1.1 distributed Dataproc
results.

## Architecture

### Ephemeral Terraform module (`cloud/terraform/dataproc_bench/`)

Provisions only five managed resources with local state:

1. `google_service_account.dataproc_worker` (`dataforge-v11-dataproc-sa`) -
   least-privilege worker identity.
2. `google_storage_bucket.staging` (`<project_id>-df-v11-dataproc-bench`) -
   isolated staging/input/receipt bucket.
3. `google_storage_bucket_iam_member.dataproc_bucket_object_admin` - bucket-
   scoped `roles/storage.objectAdmin` only.
4. `google_project_iam_member.dataproc_worker` - project-level
   `roles/dataproc.worker` only.
5. `google_dataproc_cluster.skew_bench` (`dataforge-v11-skew-bench`) -
   ephemeral image `2.2-debian12` cluster.

Mandatory labels on the GCS bucket and Dataproc cluster:
`team = "dataforge"`, `phase = "v11"`, `purpose = "dataproc-skew-bench"`,
`managed_by = "terraform"`. GCP Service Accounts and IAM members do not support
labels, so those resources carry none.

Exact guardrails:

- **IAM:** no `roles/owner`, `roles/editor`, `roles/storage.admin` or any
  project-wide storage administration. The worker service account is used by
  the cluster's `gce_cluster_config.service_account`.
- **Bucket:** `uniform_bucket_level_access = true`,
  `public_access_prevention = "enforced"`, `force_destroy = true`, soft-delete
  retention 0s, and a 7-day `Delete` lifecycle rule.
- **Cluster shape:** region `us-central1`, `2.2-debian12` (Spark 3.5),
  1 master `n2-standard-4` (50 GiB `pd-standard`), 2 primary workers
  `n2-standard-4` (50 GiB each) by default, optional Spot secondary workers via
  `preemptible_worker_config` with `preemptibility = "SPOT"`. Variable
  validation caps primary workers at 4, Spot workers at 4, total workers at 6,
  and allows only `n2-standard-4`/`e2-standard-4` machine types.
- **Auto-delete TTLs:** `idle_delete_ttl = "1800s"` (validated `<= 3600s`) and
  `auto_delete_ttl = "7200s"` (validated `<= 7200s`). Because the google
  provider 8.9.0 schema exposes `lifecycle_config.auto_delete_time` as an
  absolute timestamp rather than a literal `auto_delete_ttl` argument, the
  module sets `auto_delete_time = timeadd(timestamp(), var.auto_delete_ttl)`
  and exposes `auto_delete_ttl` as an output. The plan checker bounds both
  explicit timestamps and the planned TTL budget.
- **Node hardening:** `enable-oslogin = "TRUE"`,
  `block-project-ssh-keys = "TRUE"`, shielded secure boot / vTPM / integrity
  monitoring enabled, `internal_ip_only = false` on the isolated cluster, and
  `dataproc:dataproc.logging.stackdriver.enable = "true"`.
- **Fail-closed plan gate (`scripts/v11_check_dataproc_plan.py`):** reads
  `terraform show -json` and exits 1 on soak/week7/week9/external `pose`
  touches, resource types outside the v1.1 allowlist, project-wide broad IAM
  roles, missing or wrong mandatory labels, missing/over-bound TTLs, worker
  counts over 6 or over individual 4-worker caps, disallowed machine types,
  wrong image, missing bucket lifecycle Delete rule or uniform access, or
  destructive plan actions.

### Distributed PySpark job (`labs/dataproc_skew_v11/benchmark_skew.py`)

Runs on the Dataproc YARN cluster (no `local[*]` hardcoding). The job:

1. Generates deterministic synthetic `order_items` and `dim_products` Parquet
   directly under `gs://<project_id>-df-v11-dataproc-bench/input/` at
   `--rows` (default 20,000,000, hard maximum 50,000,000).
   - `dim_products`: 5,000 products.
   - Skew profile matches M6: top-1 product `P000001` is ~15.8334% of order
     items; top-10 products are ~42.4177%.
2. Runs the three required strategies (plus optional `salted_join`):
   - `baseline_default`: AQE disabled, auto-broadcast disabled, explicit merge
     hint -> sort-merge shuffle join.
   - `aqe_skew_join`: AQE and AQE skew join enabled, auto-broadcast disabled,
     merge hint.
   - `broadcast_join`: explicit `F.broadcast(dim_products)`.
   - `salted_join` (optional 4th mode): manual 16x salt on the product key with
     AQE disabled, for cases where the dimension exceeds the broadcast
     threshold.
3. Clears the Spark cache between every warm-up and timed iteration, records
   wall-clock elapsed seconds, and collects real Spark stage/task metrics
   through the driver's Spark REST API/SparkStatusTracker
   (`metrics_collector.py`, with retries).
4. Proves semantic parity: result row count and SHA256 checksums of grouped
   rows and total gross/net revenue/margin must match across all strategies
   and iterations (`protocol.parity = PASS`); otherwise the job exits non-zero
   and marks the receipt incomplete.

Metrics captured per iteration from real Spark REST stage/task JSON:

- wall-clock elapsed seconds (median and nearest-rank p95 across iterations);
- shuffle read bytes total, remote cross-node vs local, and remote-read-to-disk;
- shuffle write bytes;
- memory bytes spilled and disk bytes spilled;
- executor run time (ms), executor JVM GC time (ms), and GC ratio (%);
- task duration p50, p95, max (ms) and max/median skew ratio on the
  skew-selected stage;
- result row count, group row count, and revenue/row SHA256 checksums.

### FinOps calculator (`labs/dataproc_skew_v11/finops_cost.py`)

Pure-Python transparent rate card for `us-central1` (USD):

- N2/E2 on-demand Compute Engine rates:
  - `n2-standard-4`: `$0.031611/vCPU-hour` + `$0.004237/GB-hour`
    (4 vCPU, 16 GB) = `$0.194236/hour`.
  - `e2-standard-4`: `$0.021811/vCPU-hour` + `$0.002923/GB-hour`
    (4 vCPU, 16 GB) = `$0.134012/hour`.
- Dataproc surcharge: `$0.01/vCPU-hour` across master + primary + Spot workers.
- PD-standard disk: `$0.04/GiB-month`; GCS Standard staging:
  `$0.02/GiB-month`; both amortized over 730 hours/month.
- Spot workers: default Spot factor 40% of on-demand (60% discount), with
  on-demand equivalent and savings reported separately.

Returned values include exact `usd_per_minute`, `usd_per_run`,
`usd_per_10m_rows`, hourly component breakdown, Spot savings and rate card.

Cost envelope with default shape (1 master + 2 primary `n2-standard-4`):
about `$0.71/hour`, `$0.01185/minute`, about `$0.18` for a 15-minute burst,
and about `$1.42` at the 2-hour hard auto-delete ceiling - inside the `~$1-$2`
approved burst envelope. Spot secondary workers lower the compute component
further. Settled GCP invoices, network egress and taxes remain external.

### Report renderer and wrapper

- `labs/dataproc_skew_v11/report_renderer.py` renders a structured JSON
  receipt into Markdown. With `--final` it fails closed (exit 1) if any
  required field is missing, malformed, a placeholder, or parity is not PASS;
  it never invents benchmark numbers.
- `labs/dataproc_skew_v11/run_dataproc_bench.ps1` is a safe operator wrapper.
  It defaults to `-DryRun` (prints the command sequence only, zero cloud
  calls). With `-Execute` it runs `terraform init/plan` -> JSON export ->
  resolve planned `project_id` / `staging_bucket` / `cluster_name` / `region`
  from the plan JSON -> `v11_check_dataproc_plan.py` -> explicit confirmation
  token -> `apply` -> upload modules -> `gcloud dataproc jobs submit pyspark`
  -> download JSON receipt -> final Markdown render -> `terraform destroy` in a
  `finally` block -> `gcloud` describe checks proving cluster and bucket are
  absent (requiring an explicit `NOT_FOUND` / `404` / `does not exist`
  response; auth or network errors fail verification). When
  `-TerraformVarsFile` is combined with explicit CLI parameters, `-var-file`
  is followed by `-var` overrides so CLI values win consistently across plan,
  apply, submit, destroy and verification.

## Live run protocol (post-D14 only)

1. **Preconditions:** M8.3 soak closeout complete on D14; operator has approval
   for the GCP project and billing budget; authenticated `gcloud`/ADC and
   `terraform` available; private `*.tfvars` file prepared outside git.
2. **Dry run:** run `labs/dataproc_skew_v11/run_dataproc_bench.ps1` with no
   `-Execute`; review the printed plan/checker/apply/submit/destroy sequence.
3. **Review plan offline:** run the plan + checker commands from the module
   README; the checker must print PASS and exit 0.
4. **Execute:** run with `-Execute` and type the confirmation token only after
   reviewing the plan summary. A live run creates billable GCP resources.
5. **Collect receipt:** the wrapper downloads
   `v11_dataproc_skew_receipt.json` and calls the renderer with `--final`.
   If the receipt is incomplete, parity failed or JSON is malformed, the job
   fails and the wrapper still destroys the cluster and bucket in `finally`.
6. **Verify cleanup:** the wrapper verifies `gcloud dataproc clusters
   describe` and `gcloud storage buckets describe` both fail with not-found.
7. **Publish only real results:** the result cells below come only from the
   validated live JSON receipt rendered with `--final`; no hand-entered
   benchmarks.

## Live results (validated receipt, 2026-12-22)

Source: [`../evidence/v11/dataproc_skew_receipt.json`](../evidence/v11/dataproc_skew_receipt.json)
(schema `v11.dataproc_skew.receipt.v1`, status `COMPLETE`, generated
`2026-12-22T14:16:07Z`). The receipt was sanitized: the real GCP project ID is
replaced with `gcp-project-redacted` and the driver UI host with
`dataproc-master-redacted`.

Environment (from the validated live receipt):

| Field | Value |
|---|---|
| Cluster name | `dataforge-v11-skew-bench` |
| Project | `gcp-project-redacted` |
| Region / master | `us-central1` / `yarn` |
| Dataproc image / Spark version | `2.2-debian12` / `3.5.3` |
| Rows / products | 20,000,000 / 5,000 |
| Top-1 / top-10 product share | 0.158334 / 0.424177 |
| Application ID | `application_1797948474696_0001` |
| Iterations / warm-ups | 3 / 1 |
| Shuffle partitions | 96 |
| Semantic parity | `PASS` |
| Result row count | 20,000,000 |
| Total revenue checksum SHA256 | `5d88496b4aad4989b7ac3aa3c8b034034c5e2ffd0dd8c6fdfe2449de5d0092de` |
| Row checksum SHA256 | `983cad552596b59f033ed27ed2b154215649a305642f448eb0c9fefbf816df1b` |

Distributed Spark metrics (median over 3 timed iterations per strategy; the
Spark cache was cleared between every warm-up and timed iteration):

| Metric | baseline_default | aqe_skew_join | broadcast_join |
|---|---:|---:|---:|
| Wall median (s) | 15.109 | 11.407 | 8.082 |
| Wall p95 (s) | 16.349 | 11.76 | 8.384 |
| Shuffle read total (B) | 262,382,645 | 262,293,483 | 13,244 |
| Shuffle remote read (B) | 125,032,908 | 121,487,097 | 6,617 |
| Shuffle local read (B) | 137,349,737 | 140,806,386 | 6,627 |
| Shuffle write (B) | 262,382,645 | 262,289,659 | 13,244 |
| Memory spilled (B) | 0 | 0 | 0 |
| Disk spilled (B) | 0 | 0 | 0 |
| JVM GC time (ms) | 1,177 | 670 | 772 |
| GC ratio (%) | 1.292 | 0.806 | 1.278 |
| Task p50 / p95 / max (ms) | 413 / 2,285 / 7,798 | 1,668.5 / 2,302 / 3,082 | 21 / 44 / 63 |
| Task max/median ratio | 18.88 | 1.85 | 3 |
| Result row count | 20,000,000 | 20,000,000 | 20,000,000 |
| Revenue checksum SHA256 (prefix) | `5d88496b4aad4989` | `5d88496b4aad4989` | `5d88496b4aad4989` |

Per-iteration receipts are in the rendered report and the linked JSON receipt.
All nine timed runs (3 strategies x 3 iterations) produced 20,000,000 result
rows with identical total-revenue and grouped-row SHA256 checksums, so
`protocol.parity = PASS`.

FinOps cost estimate (job-level values from the receipt, runtime
`3.452456` minutes):

| Metric | Value |
|---|---:|
| Hourly rate (USD/h) | 0.71092718 |
| USD per minute | 0.01184879 |
| USD per run | 0.04090742 |
| USD per 10M rows | 0.02045371 |
| Compute total (USD/h) | 0.582708 |
| Dataproc surcharge (USD/h) | 0.12 |
| PD-standard disk (USD/h) | 0.00821918 |
| GCS staging (USD/h) | 0 |
| Total hourly rate (USD/h) | 0.71092718 |

The default shape is 1 master + 2 primary `n2-standard-4` workers (12 vCPUs,
150 GiB PD-standard). The receipt `usd_per_run` uses the in-job FinOps runtime
minutes (`3.452456`), not the full wrapper wall clock.

Teardown proof (captured independently after the run in
`review_scratch/v11_dataproc_live/teardown_proof.txt`):

- `gcloud dataproc clusters describe dataforge-v11-skew-bench` -> `NOT_FOUND`
  (exit 1).
- `gcloud storage buckets describe gs://<project>-df-v11-dataproc-bench` ->
  `404` not found (exit 1).
- `gcloud dataproc clusters list --region=us-central1` -> `Listed 0 items.`
  (0 clusters).
- `gcloud compute instances list` matches the pre-run baseline: soak VM
  `dataforge-m5-airflow-m5soak01` is still `TERMINATED` and the external team
  VMs are untouched.
- `.terraform/` and `terraform.tfstate*` were moved out of the worktree into
  the scratch state archive and `.terraform.lock.hcl` was restored, leaving the
  Terraform module directory clean.

### Live attempts on 2026-12-22 (three authorized ephemeral cluster creations)

Attempts 1 and 2 failed before producing a receipt; attempt 3 produced the
validated receipt quoted above. All three ran the fail-closed plan checker
(`scripts/v11_check_dataproc_plan.py`, exit 0) before `terraform apply` on the
default shape (1 master + 2 primary `n2-standard-4`, 50 GiB `pd-standard`,
`us-central1-a`, 20,000,000 rows, 3 iterations, 1 warmup), and all three were
torn down by the wrapper `finally` destroy.

| Attempt | Wrapper window (UTC) | Plan checker | Outcome | Teardown proof | Gross FinOps estimate |
|---|---|---|---|---|---:|
| 1 | 13:13:29-13:22:07 (8.6 min) | PASS (5 resources) | `TypeError: 'NoneType' object does not support the context manager protocol` at `run_timed_iteration` (`with spark.sparkContext.setJobGroup(...)`; PySpark `setJobGroup` returns `None`) | Cluster `NOT_FOUND`, bucket `404`, 0 clusters listed; soak VM still `TERMINATED` | ~$0.102 |
| 2 | 13:23:59-13:34:16 (10.3 min) | PASS (5 resources) | `AttributeError: 'SparkContext' object has no attribute 'clearJobGroup'` in the timed-iteration `finally` (PySpark 3.5 has no Python `clearJobGroup`) | Cluster `NOT_FOUND`, bucket `404`, 0 clusters listed; soak VM still `TERMINATED` | ~$0.122 |
| 3 | 14:04:29-14:18:37 (14.1 min) | PASS (5 resources) | Success: receipt `COMPLETE`, parity `PASS`, 20,000,000 result rows, 3 strategies x 3 iterations | Cluster `NOT_FOUND`, bucket `404`, 0 clusters listed; soak VM still `TERMINATED` | ~$0.167 |

Gross FinOps estimates are list-price upper bounds from
`labs/dataproc_skew_v11/finops_cost.py` (`$0.01184879/minute` for this shape)
over the full wrapper windows, which include Terraform init/plan/apply/destroy
overhead; they are not a settled invoice. Total burst cost across attempts 1-3
is about `$0.39` gross (`~$0.102 + ~$0.122 + ~$0.167`); the attempt-3 receipt's
in-job FinOps estimate is `$0.04090742` over `3.452456` runtime minutes.

Fixes applied before attempt 3 and verified live: `setLocalProperty(key, None)`
clears job-group local properties (no `clearJobGroup`/`removeLocalProperty`),
full `taskList?offset=0&length=...` pagination, skipped-stage guard (no
`/taskList` fetch for AQE-skipped stages), sub-millisecond task-duration ratio
floor, a short retry loop on weakly consistent `SparkStatusTracker` stage IDs,
and a PowerShell 5.1 `ErrorActionPreference` guard around the post-destroy
`describe` absence checks. Dataset generation, warm-ups, all timed iterations,
REST metrics collection, receipt writing, final report rendering and destroy
all succeeded live in attempt 3.

## Verification and limits

- Offline verification: `terraform fmt -check -recursive` on the module,
  offline `terraform init -backend=false` + `validate` against the local
  provider mirror, `pytest -q tests/test_v11_dataproc_bench.py
  tests/test_m9_hygiene.py`, `ruff check` on the new Python files, and
  `git diff --check`.
- The offline test suite includes hostile plan mutations (missing/over-bound
  TTLs, missing labels, oversized workers, broad IAM, soak/pose resource
  touches, missing bucket controls, disallowed machine types) that must exit 1,
  plus parser, FinOps and fail-closed renderer tests.
- This benchmark measures one ephemeral cluster shape and one deterministic
  synthetic skew profile; results are not a general Spark tuning guarantee.
  Spot preemption, Dataproc cold start and GCS metadata latency vary by run
  and must be read from the actual receipt.
- The 2026-12-22 live attempts above created and destroyed only the isolated
  five-resource benchmark stack; shared soak/week/external resources were not
  touched. Attempts 1-2 published no benchmark number; attempt 3 is published
  only from the validated `COMPLETE` receipt at
  [`../evidence/v11/dataproc_skew_receipt.json`](../evidence/v11/dataproc_skew_receipt.json)
  with verified teardown (`NOT_FOUND` cluster, `404` bucket, 0 clusters).
