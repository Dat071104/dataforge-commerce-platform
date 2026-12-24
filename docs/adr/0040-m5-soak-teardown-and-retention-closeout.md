# ADR-0040: M5 soak teardown and retention closeout

**Status:** Accepted & Applied (2026-12-24) — owner `GO M8.3` authorized the reviewed closeout plan; execution and convergence verified per the Execution Evidence section below.

**Date:** 2026-12-21

## Context

The finite M5 synthetic soak created isolated datasets, a transport bucket, a scheduled VM/network, scoped IAM, secrets, Artifact Registry images, a weather Cloud Run job, three alert policies/log metrics, one SLO dashboard, an optional parked budget and accepted telemetry/marts. T0 is `2026-12-10T00:00:00Z`, E is `2026-12-24T00:00:00Z` and R is `2026-12-31T00:00:00Z`.

Schedule expiry at E is not teardown. RUN_M8 C-R4 requires a reviewed closeout configuration for the existing soak backend/state that preserves accepted soak data and the state backend while retiring only the approved runtime, IAM and observability resources. The existing `enable_foundation` / `enable_vm` switches are insufficient: they also drop retained datasets/APIs from desired state, and the 40 GiB data disk has `prevent_destroy = true`.

RUN_M5 X9 is the exact closeout manifest. Destructive closeout requires its own reviewed plan, exact resource IDs, SHA-256 verification, owner `GO M8.3`, and a second refresh/plan after apply that shows **No changes** with no recreation, no blanket destroy and no state removal.

## Decision

1. **Add an explicit closeout mode to `cloud/terraform/soak`.** `enable_closeout = true` fences every runtime/IAM/observability switch off, retains only the accepted soak datasets, enumerated CI scratch datasets, the M5 transport bucket and (by default) the 40 GiB data disk, and never creates resources. A stale legacy tfvars file or a second plan cannot recreate retired resources.
2. **Keep the data disk behind a separate owner decision.** `closeout_destroy_soak_data_disk` defaults to `false`. The disk keeps static `prevent_destroy = true`; setting the flag true still fails closed at plan time until a separately reviewed lifecycle change removes `prevent_destroy` after durable backup verification and explicit owner approval.
3. **Use `scripts/m5_check_plan_safety.py --stage closeout`.** The checker accepts only: retained resources as `no-op` with their M5 labels and R date unchanged; enumerated X9 resources as `delete`; and an owner-approved data-disk delete only with `--allow-data-disk-destroy`. It rejects any create/update/replace/forget/removed action, any change to retained datasets, the state backend, transport bucket, shared APIs, shared notification channels, W7/C3 policies or project SSH metadata, and any EXTERNAL `team=pose` resource.
4. **Apply only the exact reviewed plan, then prove convergence.** Save the plan and JSON, verify their SHA-256, apply only after owner `GO M8.3`, then refresh and plan again with the same closeout configuration. The second plan must show **No changes** and must not recreate retired resources or extend/delete retained evidence. Never use blanket `terraform destroy`, state removal/forgetting or an unreviewed target-only plan.
5. **Retain accepted soak data only to R, with a dated cleanup receipt.** The four accepted datasets (`m_soak_raw`, `m_soak_core`, `m_soak_marts`, `m_soak_dq`), enumerated CI scratch dataset containers and the transport bucket remain protected through D14 closeout. Their objects/tables remain capped at R; a separately recorded cleanup no later than `2026-12-31T00:00:00Z` removes remaining transport objects and empty data containers and records exact-name receipts. The operator is named at `GO M8.3`; the deadline is fixed at R.
6. **Retain the Terraform state backend pending separate retirement.** The dedicated soak backend bucket/prefix remains occupied with `force_destroy = false` and is not deleted or expired at D14. It is retired only after verified teardown and a separately reviewed state archive/retirement step.

## RUN_M5 X9 closeout checklist

| X9 item | Closeout disposition | Terraform / operational evidence |
|---|---|---|
| Schedule policy `m5-U-window` | Delete | `google_compute_resource_policy.soak_window[0]`; detach/remove after M5 operator removes future starts and verifies VM stop |
| VM `dataforge-m5-airflow-U` and 20 GiB boot disk | Delete | `google_compute_instance.soak_airflow[0]`; boot disk `auto_delete=true`; verify zero active own jobs and clean PG shutdown/archival |
| 40 GiB data disk `dataforge-m5-data-U` | Retain by default; delete only with separate owner-approved flag/lifecycle review | `google_compute_disk.soak_data[0]`; static `prevent_destroy=true`; verify authorized durable backup without exposing secrets before any delete |
| Scoped firewall rules `m5-U-allow-iap`, `m5-U-deny-public-admin` | Delete | `google_compute_firewall.allow_iap[0]`, `.deny_public_admin[0]` |
| NAT, address, router, subnet, VPC | Delete | `google_compute_router_nat.soak[0]`, `google_compute_router.soak[0]`, `google_compute_subnetwork.soak[0]`, `google_compute_network.soak[0]` |
| Weather Cloud Run job `m5-weather-U` | Delete | `google_cloud_run_v2_job.weather[0]`; verify no active executions first |
| M5-only identities and bindings | Delete | Service accounts, dataset/bucket/AR/secret IAM members, project IAM members, custom roles, instance schedule binding and weather job binding |
| Runtime secrets and versions | Delete | Four `m5-U-*` secret shells, versions and accessor bindings; no secret payload in state/output/logs |
| Artifact Registry repository and runtime images | Delete | `google_artifact_registry_repository.soak[0]`; delete exact M5 image digests/tags before repository removal if required by the provider/API |
| Three M5 alert policies, three log metrics and dashboard | Delete | `dq_p1`, `deadman`, `cost_warning`, `m5_U_dq_failure`, `m5_U_heartbeat`, `m5_U_cost`, `m5-U-slo`; shared C9 channel and W7/C3 policies remain untouched |
| Optional budget `m5-U-forecast` | Inventory; delete only if actually present | Budget was parked in M5; do not assume it exists in state |
| Accepted soak datasets | Retain to R | `m_soak_raw`, `m_soak_core`, `m_soak_marts`, `m_soak_dq` remain `no-op` with `prevent_destroy=true` and R TTL labels |
| Enumerated CI scratch containers | Retain to R cleanup | Keep enumerated `dbt_ci_pr_<number>` dataset containers as `no-op` in closeout; remove M5-owned CI bindings; dated container cleanup at R |
| Transport bucket `P-dataforge-m5-U` | Retain to R cleanup | Keep bucket container `no-op`; remove M5 bucket IAM; delete remaining approved transport objects and container no later than R with receipt |
| Terraform state backend `P-dataforge-m5-state-U` | Preserve pending separate archive/retirement | Not managed/deleted by soak root closeout; never force-destroy or expire active state |
| Shared APIs, W7/C3 policies, shared channels, project SSH metadata, EXTERNAL `team=pose` | Preserve | Checker rejects any delete/update/create; inventory/audit records EXTERNAL resources without touching them |
| Exact-ID NotFound proofs and no-active-own-jobs check | Required evidence | Capture saved-plan SHA-256, apply output, post-apply read-only inventory, exact-name NotFound receipts and second-plan **No changes** log before PR |

## Retained data and R cleanup

- Accepted soak telemetry/marts/evidence remain in the four `m_soak_*` datasets only until `R = 2026-12-31T00:00:00Z`. Closeout does not extend their TTL labels or delete them early for convenience.
- The designated operator (named in `GO M8.3`) performs a separately receipted cleanup on or before R for remaining transport objects under the approved prefixes and any remaining empty data containers, including enumerated CI scratch containers. That cleanup is not a substitute for the D14 closeout plan and does not touch retained W4–W9 resources or EXTERNAL `team=pose` resources.
- The state backend remains until a separate state-archive/retirement review; an occupied backend is never force-destroyed.

## Execution Evidence (2026-12-24 UTC)

- **Artifact Registry pre-clean:** 12 enumerated runtime images deleted by exact ID (12/12 exit 0); post-clean repository inventory was empty (12 -> 0).
- **Terraform apply:** only the approved saved closeout plan (SHA-256 verified before apply) was applied; result `0 added, 0 changed, 53 destroyed` (exit 0). No `terraform destroy`, state removal or `-target` was used.
- **Retained resources:** 7 retained no-op resources, including the 40 GiB data disk, the transport bucket, the four `m_soak_*` datasets and the enumerated CI scratch dataset; the state backend was untouched.
- **Post-closeout convergence:** the follow-up plan exited 0 with `No changes`, and the closeout plan safety check returned `PLAN_SAFETY_OK` (exit 0, without `--allow-data-disk-destroy`).
- **NotFound and preservation proofs:** 47/47 exact-name checks PASS (0 failed): the retired runtime resources (VM, boot disk, schedule policy, firewalls, NAT/router/subnet/VPC, weather Cloud Run job, Artifact Registry repository, service accounts, custom roles, secrets, log metrics, alert policies and dashboard) are absent; project SSH metadata SHA-256 is unchanged; zero residual soak IAM bindings remain; external resources were untouched.

## Alternatives considered

- **Reuse only `enable_foundation=false` / `enable_vm=false`.** Rejected: dropping foundation also plans deletion of the four accepted datasets, CI scratch datasets, transport bucket and SAs/secrets, and does not provide an explicit retained/retired allowlist or convergent no-change proof.
- **Run `terraform destroy` or remove state entries.** Rejected: blanket destroy has no reviewed delete/no-op set, risks retained evidence/backend/external collisions, and state removal loses teardown provenance.
- **Use an unreviewed `-target` plan.** Rejected by RUN_M8 C-R4; dependencies and post-apply convergence would not be proven.
- **Delete the data disk by default.** Rejected: the disk holds PG metadata and would destroy accepted checkpoints before verified backup and the required separate owner exception; it remains protected by `prevent_destroy`.
- **Delete transport objects, datasets and state backend at D14.** Rejected: RUN_M8 C-R4 keeps accepted data to R with a dated cleanup receipt and keeps the backend pending separately verified retirement.
- **Extend or keep the always-on/runtime stack.** Rejected: the finite soak ends at E; any extension is a new owner decision and is not implicit in later phases.

## Consequences and limitations

- This ADR and the closeout configuration were prepared offline; execution was gated on D12–D13 checks, owner `GO M8.3`, a recorded handoff from the M5 operator, saved-plan review and SHA-256 verification, and the verified live closeout recorded above.
- Terraform deletes the Artifact Registry repository resource; exact runtime image digests/tags are not Terraform resources and must be enumerated/cleaned before repository deletion if required by the API.
- The optional budget was parked; closeout inventories it and must not assume it exists.
- A second plan after apply must show **No changes** with the same closeout tfvars. If any retained resource shows drift or any retired resource would be recreated, stop and resolve before PR/acceptance.
- The offline tests prove checker/config behavior and negative controls; live teardown and post-closeout convergence are recorded in the Execution Evidence section above. Alert notification delivery remains unverified and is not claimed.
- Public documentation and receipts omit project IDs, secrets, real notification resources and host-level details; plans/state/tfvars stay private.
