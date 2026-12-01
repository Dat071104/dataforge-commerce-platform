---
name: dataforge-mentor-report
description: Produce the DataForge mentor package v2 (docx, pdf, xlsx, screenshots) from repo evidence - fill every syllabus row with a justified status, keep the v1 structure, label real vs rendered evidence and audit every claim before handoff.
---

# Mentor package v2

1. Inputs: v1 package `D:\DATA_ENGINEER\Submit Tong W1-W9 - Mentor\` (docx sections 1-9, xlsx with 11 sheets `00_TongQuan` … `10_HuongDan_ChayLai`, screenshots 01-43, `00_README.md`), plus repo `docs/SYLLABUS_COVERAGE.md`, `codex/runs/STATUS.md` and `docs/evidence/`.
2. Output goes to a NEW folder `D:\DATA_ENGINEER\Submit Tong W1-W9 v2 - Mentor\`. Never overwrite v1. Keep the same docx sections and sheet names; add sheet `11_Changelog_v1_v2` (ID, v1 status, v2 status, evidence, reason).
3. Language: Vietnamese, concise, technical terms in English, dates dd/mm/yyyy. Any internal code is explained on first use or removed.
4. Status vocabulary is unchanged: MET, PARTIAL, NOT_RUN, MENTOR_CONFIRMATION_PENDING, OUT_OF_SCOPE. Every row in docx §2 and sheet 02 has status, evidence (file, PR, CI run ID, screenshot) and remaining gap ("—" only when none). Rows that depend on a human stay pending until the human evidence exists; write the planned date or action instead. Learning rows are MET only after the owner confirms completion (one line or certificate); Codex-written study notes are supporting material, not proof; a progress screenshot is not completion.
4a. Fixed v2 changes: add row W8-05 (Confluent Kafka 101 / Schema Registry 101 / Flink 101, present in the syllabus but missing in v1); mark W10-W12 and Capstone rows `OUT_OF_SCOPE — delivered by METERPROOF (link)` without importing METERPROOF evidence as DataForge MET; reconcile docx §5 "W9-03 Data contract" with sheet 02 where W9-03 is catalog/lineage; GOAL-OBJ is MET only if the HR domain is built or the mentor accepts commerce, otherwise PARTIAL "HR extension ready, not built"; W9-04 is MET with the technical controls plus the cited A7 step labelled "engineer's reading, not legal advice". Record every change in `11_Changelog_v1_v2`.
5. Counts in the §1 summary table and in `00_TongQuan` are computed from sheet 02 by script, never typed by hand.
6. Tooling in a separate venv, outside the repo: `python -m venv D:\DATA_ENGINEER\_tools\reportenv`, then install `python-docx openpyxl lxml docx2pdf`. Load the v1 docx as the template and edit paragraphs and table cells to keep styles. Export PDF with Word (docx2pdf) or LibreOffice. Render each PDF page to PNG and look at every page before handoff.
7. Screenshots 1600x1200. Real captures are named `*_REAL`; images rendered from repo files are `*_RENDERED` with the source path in the title. Mask avatars, emails and project IDs where needed. Catalogue every image in sheet `09_DanhMuc_Anh`.
8. Section 4 ("Phần tự làm thêm") lists the middle-level additions with numbers and links: soak SLO, unit costs, benchmarks, pipeline-handling patterns P-1..P-25.
9. Before handoff, run the evidence auditor subagent: for every claim, the source exists, the number matches and the status is justified. Zero FAIL is required. Save `codex/runs/M9/evidence_audit.md`.
10. Package `00_README.md`: reading order, status table, what changed since v1, rerun commands, limits.
11. Run a secret scan over the package (gitleaks or equivalent) and record the result in the package.
