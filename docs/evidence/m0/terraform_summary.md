# M0.2 Terraform preflight summary

Collected: 2026-12-01 (ICT)
Region: us-central1
Terraform: 1.17.1; Google provider: 8.9.0.
Plans used the configured backend, `-lockfile=readonly`, `-lock=false`, and `-input=false`. The Week 9 plan used `week9_closeout.tfvars.example`. No `terraform apply` ran. Raw plans, JSON, and complete show output remain private under `codex/runs/M0.2/`.

| Root | Workspace | Result | Resource actions |
|---|---|---|---|
| `cloud/terraform/dev` | `p7-dataforge-p7-lab-d0f725` | No changes | 0 creates, 0 updates, 0 destroys, 0 replacements |
| `cloud/terraform/week9_dataops` | `default` | No changes with the required close-out variable file | 0 creates, 0 updates, 0 destroys, 0 replacements |
| `cloud/terraform/airflow_vm` | `default` | No resource changes; Terraform adds the empty `airflow_secret_names` output | 0 creates, 0 updates, 0 destroys, 0 replacements |

The Airflow VM, secret, and runtime IAM flags were explicitly false. This matches the Week 7 close-out state where the VM was not applied. The output-only change does not create cloud resources.

For the airflow_vm read-only init, the exact provider lockfile blob from PR #59 was copied locally because origin/main did not yet contain it. The temporary copy was removed after planning and was not staged in this PR.

Raw plan receipts: `codex/runs/M0.2/tf-dev-receipt.txt`, `codex/runs/M0.2/tf-week9-receipt.txt`, and `codex/runs/M0.2/tf-airflow-receipt.txt`.

Cost: 0 USD — metadata reads and read-only Terraform plans only; no apply and no BigQuery query.
