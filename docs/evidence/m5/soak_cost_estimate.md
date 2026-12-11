# Soak cost estimate through D1

The pre-soak planning assumptions dated 2026-12-04 estimate USD 0.85-0.95 per scheduled day and USD 2-4 for setup. Applying those assumptions to two days gives an indicative USD 3.70-5.90 (2 x USD 0.85-0.95 + USD 2-4). This is a forecast-based estimate, not an invoice, measured spend or a reliable upper bound: setup and pre-start holding duration, actual VM time, NAT traffic, storage, weather usage, all job bytes, taxes and credits have not been reconciled. The project is shared; external workloads are excluded.

For scale only, the two persisted run metadata rows each report 262,144,000 billed bytes and USD 0.00149 estimated query cost. D1's materialized scorecard reports a different figure; resolve the underlying job ledger before using either as an actual total. Do not add both versions.

The scheduled forecast assumed three VM hours, 60 GiB persistent disk, NAT and an allowance for 20 GiB of billed queries per day. Reconcile own job IDs and actual usage against billing export when available. The full planned 14-day setup-plus-soak estimate was USD 15-20, not a spending cap.
