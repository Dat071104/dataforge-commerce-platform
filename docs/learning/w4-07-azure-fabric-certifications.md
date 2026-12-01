# W4-07 — Azure and Fabric fundamentals for a GCP-based project

## Resources
- [AZ-900: Azure Fundamentals](https://learn.microsoft.com/en-us/credentials/certifications/azure-fundamentals/) — accessed 2026-12-01.
- [DP-900: Azure Data Fundamentals](https://learn.microsoft.com/en-us/credentials/certifications/azure-data-fundamentals/) — accessed 2026-12-01.
- [DP-700: Fabric Data Engineer Associate](https://learn.microsoft.com/en-us/credentials/certifications/fabric-data-engineer-associate/) — accessed 2026-12-01.
- [Microsoft Fabric trial](https://learn.microsoft.com/en-us/fabric/fundamentals/fabric-trial) — accessed 2026-12-01; the trial page is a resource link, not evidence that a trial was started.
- [freeCodeCamp AZ-900 search](https://www.youtube.com/@freecodecamp/search?query=AZ-900), [freeCodeCamp DP-900 course article](https://www.freecodecamp.org/news/azure-data-fundamentals-certification-dp-900-pass-the-exam-with-this-free-4-5-hour-course/), and [DP-700 course playlist](https://www.youtube.com/watch?v=XECqSfKmtCk&list=PLug2zSFKZmV2Ue5udYFeKnyf1Jj0-y5Gy) — accessed 2026-12-01. No video-specific content is summarized here.

Completion: not confirmed by the owner

## What this week asks
Understand the cloud and data-platform vocabulary used by the syllabus, then compare services by responsibility and operating boundary. Microsoft Learn describes AZ-900 as cloud concepts, core Azure services, and management/governance; DP-900 covers core Azure data concepts; DP-700 targets Fabric data loading patterns, data architectures, and orchestration. Passing a certification is not claimed.

## Concept → DataForge map
| Concept | DataForge path | How it connects |
|---|---|---|
| Azure/Fabric to GCP comparison | `docs/cloud/syllabus_mapping.md` | Records the closest capability and the important differences; it explicitly avoids claiming one-to-one equivalence. |
| Deployment workflow boundaries | `cloud/workflows/week7_weather_workflow.yaml` | Shows a GCP workflow that coordinates finite jobs. |
| Data lake, warehouse, and orchestration vocabulary | `docs/cloud/runbook.md` | Provides operational context for the GCP stack used in this repository. |

## Exercises on DataForge
Run these from the repository root in PowerShell.
```powershell
rg -n "OneLake|Fabric|BigQuery|Cloud Storage|Data Factory" docs/cloud/syllabus_mapping.md
.\.venv\Scripts\python.exe -m pytest tests/cloud/test_adapters.py -q
git log -1 --oneline -- docs/cloud/syllabus_mapping.md
```
Expected results: the mapping search returns the documented service comparisons, adapter contract tests pass, and Git reports the last change to the mapping. Use the mapping to explain a capability match and one operational difference.

## Explain-back
1. What does a certification page say the candidate should know?
2. Why is Cloud Storage not identical to ADLS Gen2?
3. Why are a project and a resource group different boundaries?
4. What part of the workflow is handled by orchestration?
5. What evidence would be needed before claiming Azure hands-on experience?

## Where DataForge goes deeper
M5 adds longer-running orchestration and SLO evidence. The mapping remains a learning aid; any Azure-specific implementation would need its own environment and evidence.
