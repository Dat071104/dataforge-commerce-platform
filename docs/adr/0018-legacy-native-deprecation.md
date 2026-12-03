# Preserve legacy model identities while relocating SQL

Status: accepted.

Move only week-named model SQL beneath `models/legacy/`. Keep source definitions
and schema patches in their existing files. Move each model's exact project
configuration with its SQL; do not introduce folder-level schema/tag defaults.

The pinned dbt parser accepts native `deprecation_date` on an unversioned model.
Use `2027-01-02` without adding versioned model IDs or changing ref resolution.
Manifest comparison rejects differences in relation identities, dependency IDs,
materialization, partition/cluster settings, enabled state, source contracts and
raw SQL. Only relocated file paths, native deprecation dates and source-node
parser wall-clock timestamps are expected to differ.

This provides graph/configuration compatibility, not runtime data equality.
Runtime scratch comparisons remain required and never write retained relations.
