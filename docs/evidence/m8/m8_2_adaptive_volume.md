# M8.2 adaptive volume fixture evidence

The offline tests cover a spike, a constant series with zero MAD, duplicate attempts, recovery/drill exclusions, missing dates without zero imputation, the minimum-observation threshold, and the live D7/P3 guards.

The check remains advisory. No live `m_soak_dq.run_metadata` query has run; the earliest live date is D7, 2026-12-17, and a tested-day row must exist before evaluation. No M5 gate, schedule, or deployment was changed.
