---
name: dataforge-playbook-runner
description: Execute the DataForge M-plan (D:\DATA_ENGINEER\DataForge\M_PLAN) one sub-phase at a time - step and substep checklists, self-review after each step, short logs, sub-phase reports, review chain, branch/PR rules, stop conditions and human-only tasks.
---

# Playbook runner (M-plan, r4)

1. **Inputs and context discipline.**
   - The plan folder is `D:\DATA_ENGINEER\DataForge\M_PLAN\`.
   - Read `00_INDEX.md`, then ONLY the current phase file `M<n>.md`, and in it only the current sub-phase block `M<n>.<k>`.
   - Open a `REF_*.md` file only when a step points to it. Never load `archive/`.
   - Copy the sub-phase block to `codex/phases/M<n>.<k>.md` (gitignored) so `dataforge-controller` can read it.

2. **One sub-phase at a time.**
   - Start only after the owner writes `GO M<n>.<k>` (M0.1 starts with the kickoff prompt).
   - While the soak is active, the daily soak check (`dataforge-soak-slo`) is the first task of every session.

3. **Git.**
   - `git fetch --prune`, then `git switch -c m<n>.<k>/<slug> origin/main`.
   - Never switch to or pull local `main` here: it is checked out, stale, in the `DataForge_w9_fx` worktree.
   - Never `git clean`, `reset --hard`, `checkout -- .` or force-push.
   - No branch, tag or worktree deletion without owner confirmation.

4. **Steps.**
   - `codex/runs/M<n>.<k>/checklist.md` mirrors the step and substep boxes.
   - Tick a box only with an evidence path. Otherwise write `UNVERIFIED (<reason>)`.
   - After every step, self-review your diff and evidence against that step's boxes, then append ONE line to `codex/runs/M<n>.<k>/log.md`: step, result, evidence path, cost if any.
   - Keep chat output short. Long outputs go to files, referenced by path.

5. **Evidence.**
   - Public evidence goes in `docs/evidence/m<n>/`, private notes in `codex/runs/M<n>.<k>/`.
   - A receipt records: command, timestamp (ICT), exit code, key output lines, git SHA. For cloud work, also project, region, labels and bytes billed.
   - Screenshot naming: `*_REAL.png` for UI captures, `*_RENDERED.png` for images rendered from files.

6. **Subagents.** Use only what the phase file names: workers with disjoint owned paths, an independent test author (who never reads the implementation), a cloud red-team (read-only), a benchmark verifier, the controller, and an evidence auditor. Subagents never write to the cloud. Wait for every worker before calling the controller, then call it once.

7. **Runtime and gates.**
   - Python: `.\.venv\Scripts\python.exe`, with dev extras installed via `-c requirements-py311.lock -e ".[dev,powerbi,gcp]"`.
   - dbt only from `D:\DATA_ENGINEER\_tools\dbtenv`. Spark only in Docker.
   - Gates before push:
     - `pre-commit run --all-files`;
     - mypy (from M1);
     - `pytest -q -p no:cacheprovider` plus the opt-in suites you touched;
     - dbt build on the phase target. Never use the `dev` target.

8. **PR.**
   - One PR per sub-phase, with a conventional title (`feat(m3.2): ...`).
   - Body: the checklist, evidence links, an `ID: old -> new` table, cost with its rationale, and decisions taken.
   - Update the touched `docs/SYLLABUS_COVERAGE.md` rows and `docs/finops/cost_ledger.md` inside the PR.
   - CI must be green on the exact head commit.
   - The owner merges. Codex never merges.

9. **Report and review.**
   - After each sub-phase, send the 15-line report template from `00_INDEX.md` and STOP.
   - Review chain (`REVIEW.md`): owner review → Claude Code review → you fix on the same branch and re-report → owner merges. Then update `codex/runs/STATUS.md`.
   - After a whole phase, send a roll-up of at most 25 lines.

10. **Decisions (D3).**
    - Decide open technical questions yourself. Log each in `codex/runs/DECISIONS.md` and promote it to `docs/adr/` in the PR.
    - Ask the owner only when one of these applies:
      - a Terraform plan destroys or replaces an existing resource;
      - IAM would widen;
      - retained data would be touched;
      - a test would need weakening;
      - a human task blocks the work. Give exact, copy-paste steps.

11. **Authorship (D2).**
    - Write all code, docs, study notes, ADRs and the conflict resolution in a plain engineering voice. No process boilerplate, DRAFT or review markers.
    - Never claim a human event that did not happen:
      - course rows become MET only after the owner confirms completion;
      - mentor checkpoints, test scores, inbox receipts and Power BI Desktop captures need human evidence.
