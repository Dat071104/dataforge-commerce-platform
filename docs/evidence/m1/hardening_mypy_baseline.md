# Mypy baseline before M1.3 hardening

- Recorded at: 2026-12-01 22:08:48 ICT
- Source head: `21a0bef933fc6b9a578326a4640521b5881c146d`
- Command: `.venv/Scripts/python.exe -m mypy --show-error-codes src/dataforge`
- Mypy: 1.20.2; Python: 3.11.9; exit code: 1
- Result: 42 errors across 12 modules (30 source files checked).

| Module | Baseline errors | M1.3 policy |
|---|---:|---|
| `dataforge.cloud.adapters` | 6 | Default-mode baseline; `ignore_errors = true` until separately hardened |
| `dataforge.database` | 1 | Default-mode baseline; `ignore_errors = true` until separately hardened |
| `dataforge.generator` | 1 | Default-mode baseline; `ignore_errors = true` until separately hardened |
| `dataforge.ingestion` | 2 | Default-mode baseline; `ignore_errors = true` until separately hardened |
| `dataforge.weather` | 11 | Default-mode baseline; `ignore_errors = true` until separately hardened |
| `dataforge.dq.gate` | 3 | Strict scope; first-party errors are being fixed |
| `dataforge.dq.observability` | 3 | Strict scope; first-party errors are being fixed |
| `dataforge.dq.wap` | 1 | Strict scope; first-party errors are being fixed |
| `dataforge.incremental.batch` | 2 | Strict scope; first-party errors are being fixed |
| `dataforge.incremental.bronze` | 2 | Strict scope; first-party errors are being fixed |
| `dataforge.incremental.oracle` | 7 | Strict scope; first-party errors are being fixed |
| `dataforge.incremental.source` | 3 | Strict scope; first-party errors are being fixed |

The baseline also reported missing stubs for pandas, PyArrow, and PyYAML. `types-PyYAML` and `types-requests` are included because strict DQ and HTTP-source checks need them. For installed but untyped pandas/PyArrow imports, the mypy config suppresses only `import-untyped` in the specific importing modules, alongside module-scoped `ignore_missing_imports`; first-party errors remain enabled. Mypy distinguishes missing modules from installed modules without stubs; see the [Mypy import handling guide](https://mypy.readthedocs.io/en/stable/running_mypy.html). Strict runs are a separate `mypy --strict` invocation over incremental, DQ, JSON log, and CDC reference modules. The HTTP source override is harmless on this branch and is cross-checked after the M1.3 commit on M1.2.
