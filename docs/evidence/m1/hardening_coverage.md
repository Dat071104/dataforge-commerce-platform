# M1.3 Offline Coverage Evidence

- Command: `RUN_POSTGRES_TESTS=0 .venv/Scripts/python.exe -m pytest -q tests dashboards/P5/tests --cov=dataforge --cov-branch --cov-report=term`
- Recorded at (ICT): 2026-12-01 23:10:16 +07:00
- Git SHA: `14b4527f870a000244839511e9783c47a644e94c`
- Exit code: 0
- Results: 304 passed, 17 skipped in 106.55s (1:46)
- Coverage source: `dataforge`; branch coverage enabled.
- Measured coverage: 59.6236381644107% (floor 59%).
- Initial `fail_under`: 57 (floor(measured) - 2).
- Cost: 0 USD; local offline suite, no cloud services or Postgres service.
