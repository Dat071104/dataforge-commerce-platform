# W2-06 — Python patterns for data engineering

## Resources
- [Python for Data Engineers playlist](https://www.youtube.com/watch?v=UsREmHmR8TE&list=PLtv_Kt-Ax2f2XXIVizAKXxnr_iD_Hyvmw) — accessed 2026-12-01. The syllabus identifies an 11-video playlist; this note does not describe individual videos.
- [The Python Tutorial](https://docs.python.org/3/tutorial/) — official language reference, accessed 2026-12-01.

Completion: not confirmed by the owner

## What this week asks
Connect Python language fundamentals to maintainable data work: separate configuration from logic, make I/O boundaries clear, expose useful errors, and test deterministic behavior. The playlist is the assigned resource; the examples below are repository mappings, not a claim about its chapter order.

## Concept → DataForge map
| Concept | DataForge path | How it connects |
|---|---|---|
| Runtime settings and validation | `src/dataforge/settings.py` | Centralizes configuration and validation rather than spreading environment reads through jobs. |
| Request and parsing boundaries | `src/dataforge/weather.py` | Separates fetching, response validation, and normalized records. |
| Testable behavior | `tests/test_weather.py` | Uses local responses and asserts behavior without a live service. |
| Package and test entry points | `pyproject.toml` | Defines the package, supported Python versions, dependencies, and pytest configuration. |

## Exercises on DataForge
Run these from the repository root in PowerShell.
```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_weather.py -q
.\.venv\Scripts\python.exe -m compileall -q src/dataforge
rg -n "def |class " src/dataforge/weather.py
```
Expected results: the weather unit tests pass, compileall exits without syntax errors, and the final command lists the module's function and class boundaries.

## Explain-back
1. Why keep settings parsing separate from the data transformation?
2. Which behavior belongs in a unit test rather than a live API check?
3. How does a typed record make a data boundary easier to review?
4. Why should retries distinguish transient errors from invalid input?
5. What should a deterministic function avoid reading implicitly?

## Where DataForge goes deeper
M1.3 adds stricter typing and structured logs; M2 and M3 deepen data generation and warehouse modeling. Those changes build on these same package, interface, and test boundaries.
