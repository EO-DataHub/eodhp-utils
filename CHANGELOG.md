# Changelog

# v0.1.16 (unreleased)

- Added `WorkspaceCreditStatusTransition`, the message the accounting service publishes when a
  workspace's credit status changes between `in_credit`, `in_allowance` and `overdrawn`, with
  `get_fake()` and `generate_workspacecreditstatustransition_schema()`.

# v0.1.12 (2025-06-10)

- Updated to use one Pulsar listener per-thread, without which multi-threading support
  was not used.

# v0.1.0 (2024-05-21)

- Added some pulsar support
