# HR generator extension interface

The HR domain is an interface stub. `dataforge generate --domain hr` raises `NotImplementedError` before creating an output directory. No HR rows or contracts are generated.

The future commerce-compatible profile uses these entities:

- `departments`
- `positions`
- `employees`
- `employee_changes` with effective dates
- `compensation`

It reuses the commerce seed and manifest structure so deterministic run identity and per-file checksums remain consistent. The contract must classify salary and national ID as PII before any HR data is generated.
