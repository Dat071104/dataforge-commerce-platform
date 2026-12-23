# DataForge v1.1 Ephemeral GCP Dataproc Skew Benchmark (Terraform)

This module provisions the isolated, ephemeral GCP Dataproc resources for the
Middle-DE v1.1 distributed Spark skew benchmark. It is intentionally separate
from the M5 soak stack, Week 7/Week 9 operations stacks and any external
`team=pose` resources.

## Resource inventory (5 managed resources)

| Resource | Name | Purpose |
|---|---|---|
| `google_service_account.dataproc_worker` | `dataforge-v11-dataproc-sa` | Dedicated least-privilege worker identity |
| `google_storage_bucket.staging` | `<project_id>-df-v11-dataproc-bench` | Isolated staging, input and receipt bucket |
| `google_storage_bucket_iam_member.dataproc_bucket_object_admin` | bucket-scoped `roles/storage.objectAdmin` | Object access only on the isolated bucket |
| `google_project_iam_member.dataproc_worker` | project-level `roles/dataproc.worker` | Dataproc worker registration only |
| `google_dataproc_cluster.skew_bench` | `dataforge-v11-skew-bench` | Ephemeral 2.2-debian12 benchmark cluster |

## Guardrails

- **Least-privilege IAM:** the dedicated service account receives only
  `roles/dataproc.worker` at project level and bucket-scoped
  `roles/storage.objectAdmin` on the isolated staging bucket. It never receives
  `roles/owner`, `roles/editor`, `roles/storage.admin`, or project-wide storage
  administration.
- **Isolated bucket:** name ends with `-df-v11-dataproc-bench`,
  `uniform_bucket_level_access = true`, `public_access_prevention = "enforced"`,
  `force_destroy = true`, soft-delete retention 0 days, and a mandatory
  7-day `Delete` lifecycle rule so no Parquet or receipt data lingers.
- **Mandatory labels:** the GCS bucket (`google_storage_bucket.staging`) and
  the Dataproc cluster (`google_dataproc_cluster.skew_bench`) carry
  `team = "dataforge"`, `phase = "v11"`, `purpose = "dataproc-skew-bench"`,
  `managed_by = "terraform"`. GCP service accounts and IAM member resources do
  not support labels in the provider schema, so those resources carry none.
- **Cluster shape and bounds:** image `2.2-debian12`; region `us-central1`;
  1 master (`n2-standard-4` or allowlisted `e2-standard-4`); primary workers
  `0..4`; Spot secondary workers `0..4` with `preemptibility = "SPOT"`; total
  workers `1..6`. Machine types outside `n2-standard-4` / `e2-standard-4` are
  rejected by variable validation.
- **Hard auto-delete TTLs:** `idle_delete_ttl` defaults to `1800s` (validated
  `60s..3600s`) and `auto_delete_ttl` defaults to `7200s` (validated
  `60s..7200s`, and at least `idle_delete_ttl`). The cluster cannot be left
  running overnight.
- **Provider v8.9.0 note:** the google provider schema for
  `google_dataproc_cluster` exposes `lifecycle_config.idle_delete_ttl` and
  `lifecycle_config.auto_delete_time` (absolute RFC3339 deadline), not a
  literal `auto_delete_ttl` argument. The module computes the hard deadline as
  `timeadd(timestamp(), var.auto_delete_ttl)` and exposes `auto_delete_ttl` as
  an output. The plan safety checker bounds both any explicit
  `auto_delete_time` delta and the planned `auto_delete_ttl` budget.
- **Cluster hardening:** `enable-oslogin = "TRUE"`,
  `block-project-ssh-keys = "TRUE"`, shielded instance config with secure boot,
  vTPM and integrity monitoring enabled, and Dataproc Stackdriver logging
  enabled.
- **Local state only:** this ephemeral module has no shared GCS backend and
  never touches M5 soak state.

## Files

- `versions.tf` - pinned Terraform and google provider versions.
- `variables.tf` - validated inputs and FinOps bounds.
- `main.tf` - resources and cluster configuration.
- `outputs.tf` - cluster, bucket, URI and TTL outputs.
- `terraform.tfvars.example` - placeholder-only example (`your-gcp-project-id`).
- `.terraform.lock.hcl` - provider lockfile for offline validation.

## Usage (operator runbook)

All commands are local/offline until an operator explicitly runs the approved
post-D14 live burst. Keep real project IDs in a private `*.tfvars` outside
version control (ignored by `.gitignore`).

```powershell
# 1. Copy terraform.tfvars.example to a private tfvars file and set project_id.
# 2. Plan without applying:
terraform -chdir=cloud/terraform/dataproc_bench init -input=false
terraform -chdir=cloud/terraform/dataproc_bench plan -input=false `
  -var-file=<private.tfvars> -out=v11_dataproc_bench.tfplan
terraform -chdir=cloud/terraform/dataproc_bench show -json v11_dataproc_bench.tfplan |
  Set-Content -Encoding utf8 v11_dataproc_bench.tfplan.json
# 3. Fail-closed plan safety gate (must print PASS and exit 0):
python scripts/v11_check_dataproc_plan.py v11_dataproc_bench.tfplan.json
# 4. Only after approval, use the safe wrapper (dry-run by default):
pwsh labs/dataproc_skew_v11/run_dataproc_bench.ps1 -ProjectId <approved-project-id>
pwsh labs/dataproc_skew_v11/run_dataproc_bench.ps1 -ProjectId <approved-project-id> -Execute
```

The live wrapper performs: plan -> fail-closed checker -> explicit operator
confirmation -> apply -> upload job modules -> Dataproc `pyspark` submit ->
download receipt(s) -> render final report (`--final` fails closed on
incomplete data) -> destroy -> verify cluster and bucket are absent.

When `-TerraformVarsFile` is supplied together with explicit Terraform
parameters (`-ProjectId`, `-WorkerCount`, `-SpotWorkerCount`,
`-WorkerMachineType`), the wrapper passes `-var-file` first and appends the
explicit parameters as `-var` overrides so CLI values take precedence. After
`terraform plan`, the wrapper resolves the planned `project_id`,
`staging_bucket`, `cluster_name` and `region` from the plan JSON and uses those
exact values for the safety checker, apply, Dataproc submit, destroy and
post-destroy absence verification. Absence is accepted only on an explicit
`NOT_FOUND` / `404` / `does not exist` response; auth or network errors fail
cleanup verification.

## Offline validation (no cloud calls)

`terraform validate` requires the provider schema. With a local filesystem
mirror of `hashicorp/google` 8.9.0 (for example under an untracked
`.terraform/providers` cache), copy the module to a scratch directory and run:

```powershell
terraform fmt -check -recursive cloud/terraform/dataproc_bench
terraform -chdir=<scratch-copy> init -backend=false -input=false `
  -plugin-dir=<provider-mirror-root>
terraform -chdir=<scratch-copy> validate
```

`-plugin-dir` must point at the provider-mirror root (the directory containing
`registry.terraform.io/`), not the platform subdirectory. Both commands make
zero GCP calls.

## Cost envelope

Using the transparent rate card in `labs/dataproc_skew_v11/finops_cost.py`
(us-central1 N2/E2 rates, Dataproc `$0.01/vCPU-hour` surcharge, PD-standard and
GCS staging monthly storage amortized over 730 hours), the default shape
(1 master + 2 primary `n2-standard-4` workers) is about `$0.71/hour` and the
2-hour hard auto-delete ceiling bounds the run at about `$1.42`, inside the
`~$1-$2` burst envelope. A typical 15-minute benchmark is about `$0.18` at
list rates. Spot secondary workers use a 40% of on-demand Spot factor
(60% savings) in the calculator. Settled GCP invoices, network egress and
taxes remain external to the estimate.

## Cleanup verification

The wrapper always destroys in a `finally` block and then verifies:

```powershell
gcloud dataproc clusters describe dataforge-v11-skew-bench `
  --project <approved-project-id> --region us-central1
gcloud storage buckets describe gs://<project_id>-df-v11-dataproc-bench `
  --project <approved-project-id>
```

Both commands must return a not-found error after destroy. The bucket's
`force_destroy` and lifecycle rules ensure zero orphaned benchmark data.
