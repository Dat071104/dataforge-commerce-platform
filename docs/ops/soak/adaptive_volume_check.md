# M8 advisory adaptive volume check

## Rule

The check is advisory and is not deployed into the live M5 DAG or any gate. For each metric/domain it takes one qualifying scheduled observation per elapsed logical date from `m_soak_dq.run_metadata`. It excludes recovery, DRILL, OFF_SLO_DIAGNOSTIC, non-qualifying, failed, future, tested-day, and malformed rows. Duplicate qualifying rows for a date are resolved deterministically by highest attempt, latest valid `ended_at`, then lexicographically greatest `run_id`.

The default baseline is the 28 elapsed dates before the tested date. Missing days are listed and are not imputed as zero. At least seven valid, distinct prior dates are required; otherwise the result is `INSUFFICIENT_BASELINE`. The tested date is always excluded from its own baseline. Metrics are `commerce_orders` for commerce and `weather_rows` for weather.

Both baseline and tested-day selection use the same fixed, timezone-aware execution cutoff. A row whose completion time is after that cutoff is excluded before duplicate selection. Retrospective fixtures supply their own explicit cutoff.

For a sufficient baseline, the advisory band is `median ± 3.5 × max(MAD, 1.0)`, clipped at zero on the lower bound. MAD is the raw median absolute deviation. The scale floor handles constant or zero-MAD histories without division by zero. A tested value outside the band yields `OUTSIDE_RANGE`; it does not fail a run, page an operator, promote a gate, or change configuration.

## Pre-run expectation

Before the first live check, the expectation is that a stable daily series will produce a centered baseline and that an isolated large spike will fall outside the band. Constant histories should remain bounded by the explicit scale floor. Missing dates should reduce the observation count rather than depress the baseline, and fewer than seven valid prior days should produce no anomaly verdict. These are testable expectations, not observed soak outcomes.

## Live execution gate

The live script refuses to submit a BigQuery job before D7, 2026-12-17, and uses the M8 P3 guard. The first live run must be after the scheduled tested-day row exists and outside 08:55–10:15 ICT. It reads only the bounded `logical_date` range, labels the query `phase=m8`, applies the 5 GiB per-query and shared 50 GiB M8 ledger limits, and emits a private receipt. No B-R3 live query has run as of 2026-12-10. Missing D7 prerequisites keep the check pending; they are not manufactured with retrospective soak evidence.
