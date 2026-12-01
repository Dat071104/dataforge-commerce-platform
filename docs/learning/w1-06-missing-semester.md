# W1-06 — Command line and Git with the DataForge repository

## Resources
- [The Missing Semester of Your CS Education](https://missing.csail.mit.edu/) — accessed 2026-12-01.
- The syllabus names shell, Git, command-line tools, pipes, `grep`, `awk`, `sed`, `cron`, and SSH. This note maps those topics to the repository and does not claim course completion.

Completion: not confirmed by the owner

## What this week asks
Use the shell to inspect files, move data through small command pipelines, keep changes reviewable in Git, and understand where scheduled jobs and remote shells fit. Treat every command as a small interface: know its inputs, output, and failure signal.

## Concept → DataForge map
| Concept | DataForge path | How it connects |
|---|---|---|
| Repository navigation and review | `README.md` | Gives the local setup and the project entry points. |
| Reproducible command-line practice | `tests/learning/test_linux_cli_lab.py` | Exercises the Linux command-line lab in CI; this shell lab is skipped on Windows. |
| Input-to-output steps | `src/dataforge/ingestion.py` | Shows a Python ingestion path whose inputs and results can be inspected from the shell. |

## Exercises on DataForge
Run these from the repository root in PowerShell.
```powershell
git status --short --branch
rg --files tests
git log -1 --oneline
```
Expected results: the first command names the current branch and worktree status; the second lists tracked test paths; the third prints the current commit summary. For a change, rerun `git status` before staging and inspect the exact staged path list before committing.

## Explain-back
1. What does a pipeline pass from one command to the next?
2. Why should a search command be scoped to a repository directory?
3. What is the difference between an unstaged and staged change?
4. Why is an exit code useful in a scheduled command?
5. What information should be omitted from a shell history or committed script?

## Where DataForge goes deeper
M2 expands the generator and incremental workload. Later phases add orchestration and streaming; the same habit of making inputs, outputs, and retries visible carries through those systems.
