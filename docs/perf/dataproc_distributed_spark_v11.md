# GCP Dataproc Distributed Spark Skew Benchmark (v1.1)

STATUS: LIVE_ATTEMPTS_FAILED_TEARDOWN_VERIFIED_RERUN_PENDING

This document defines the Middle-DE v1.1.0 distributed Spark skew benchmark
package. The package, Terraform module, plan safety checker, PySpark job,
FinOps calculator, report renderer and offline tests are built and verified
locally. Two owner-authorized ephemeral live attempts ran on 2026-12-22; both
failed on live-only PySpark job-group API misuse, and after each attempt the
cluster and staging bucket were destroyed and verified absent (`NOT_FOUND`).
The narrow job-group fix is applied and unit-tested, but the live rerun needs
fresh authorization beyond the exhausted 2-cluster-creation cap. Every result
cell below therefore remains intentionally `PENDING_LIVE_RUN`; no benchmark
number is fabricated. See "Live attempts on 2026-12-22" below.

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
7. **Publish only real results:** replace `PENDING_LIVE_RUN` cells only from a
   validated live JSON receipt rendered with `--final`; never hand-enter
   benchmarks from a partial run.

## Live results placeholder (ZERO fabricated numbers)

Environment (to be filled only from a validated live receipt):

| Field | Value |
|---|---|
| Cluster name | PENDING_LIVE_RUN |
| Dataproc image / Spark version | PENDING_LIVE_RUN |
| Rows / products | PENDING_LIVE_RUN |
| Top-1 / top-10 product share | PENDING_LIVE_RUN |
| Application ID | PENDING_LIVE_RUN |
| Iterations / warm-ups | 3 / 1 (protocol) |

Distributed Spark metrics (all cells pending post-D14 live run):

| Metric | baseline_default | aqe_skew_join | broadcast_join | salted_join (optional) |
|---|---|---|---|---|
| Wall median (s) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Wall p95 (s) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Shuffle read total (B) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Shuffle remote read (B) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Shuffle local read (B) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Shuffle write (B) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Memory spilled (B) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Disk spilled (B) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| JVM GC time (ms) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| GC ratio (%) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Task p50 / p95 / max (ms) | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Task max/median ratio | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Result row count | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| Revenue checksum SHA256 | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |
| USD per run / USD per 10M rows | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN | PENDING_LIVE_RUN |

### Live attempts on 2026-12-22 (no benchmark numbers published)

Owner authorized an ephemeral burst (`go dataproc, already logged in`, about
$0.2-$1.4 envelope) on the default shape: 1 master + 2 primary workers
`n2-standard-4`, 50 GiB `pd-standard`, `us-central1-a`, 20,000,000 rows,
3 iterations, 1 warmup. Both attempts ran the fail-closed plan checker
(`scripts/v11_check_dataproc_plan.py`, exit 0) before `terraform apply`, and
both were torn down by the wrapper `finally` destroy. No receipt was produced
by either attempt, so no live number is published in this document.

| Attempt | Wrapper window (UTC) | Plan checker | PySpark failure | Teardown proof | Gross FinOps estimate |
|---|---|---|---|---|---:|
| 1 | 13:13:29-13:22:07 (8.6 min) | PASS (5 resources) | `TypeError: 'NoneType' object does not support the context manager protocol` at `run_timed_iteration` (`with spark.sparkContext.setJobGroup(...)`; PySpark `setJobGroup` returns `None`) | Cluster `NOT_FOUND`, bucket `404`, 0 clusters listed; soak VM still `TERMINATED` | ~$0.10 |
| 2 | 13:23:59-13:34:16 (10.3 min) | PASS (5 resources) | `AttributeError: 'SparkContext' object has no attribute 'clearJobGroup'` in the timed-iteration `finally` (PySpark 3.5 has no Python `clearJobGroup`) | Cluster `NOT_FOUND`, bucket `404`, 0 clusters listed; soak VM still `TERMINATED` | ~$0.12 |

Estimates are gross list-price upper bounds from
`labs/dataproc_skew_v11/finops_cost.py` (`$0.01184879/minute` for this shape)
over the full wrapper windows, which include init/plan/destroy overhead; total
about `$0.22`, not a settled invoice. Fixes applied after the attempts: timed
iterations now call `setJobGroup`, collect, then clear job-group state via
`removeLocalProperty` on the `spark.jobGroup.*` keys; metrics collection also
falls back to driver-localhost REST on the UI port, and the receipt writer
flushes explicit UTF-8 bytes. All three are covered by fake-Spark unit tests;
dataset generation and the baseline warmup query succeeded live in both
attempts, but REST metrics collection and receipt writing were not reached
live. A rerun needs authorization for one more ephemeral cluster creation
(the 2-creation cap for this wave is exhausted) and must replace the
`PENDING_LIVE_RUN` cells only from a validated `COMPLETE` receipt at
[`../evidence/v11/dataproc_skew_receipt.json`](../evidence/v11/dataproc_skew_receipt.json).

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
  touched, and no live benchmark number is claimed until an authorized rerun
  produces a validated `COMPLETE` receipt.
