# Pangrova

## Start here

- Trace the real entry point to the owning module and its callers. Use that
  owner's API. Change both sides of a contract together. Remove replaced code,
  configuration and registrations. Preserve unrelated edits and user data.
- The Java Coordinator authorizes, plans and schedules SQL. Workers execute
  Substrait through JNI and Velox. MetaServer is the sole internal metadata
  authority. Use its typed API over OpenRaft and RocksDB. Keep external
  connectors independent. Do not add a second store or legacy fallback.
- Enforce tenant, identity, authorization and ownership at the decision point.
  Check write authority at commit. Commit state, indexes and receipts atomically.
  Resolve an uncertain effect by its original operation ID. Never resend on timeout.
- Target the current product. Remove obsolete implementations and upgrade-only
  fixtures. Preserve same-version recovery, retained data and published contracts.
- Implement the real path first. Batch related changes. Give concurrent writers
  separate files and build outputs. Preserve protocol field numbers and edit
  generated code only through its source. Keep credentials and local paths out
  of commits. See `SECURITY.md` for reporting.
- Use existing authorization. Confirm new dependencies, core upgrades,
  ownership transfers or CI policy changes outside that scope.

## Work and verification

Read the relevant rules once. Reload only on changes to scope or guidance.
Share setup and matching evidence. Keep raw logs outside the repository and
inspect the first failure before expanding context. During development use
focused checks to unblock implementation. Record success and refusal cases,
update affected public docs and tests, then run combined regression at integration.

Report what ran, failures, skips and remaining risks. Reserve CI for correctness,
test integrity and supported environments. Keep performance and style local.

| When needed | Source under `.pangrova/rules/` |
|---|---|
| Ownership, persistence, JNI and execution | `architecture.md` |
| Implementation and conventions | `code-standards.md` |
| Workflow and local diagnostics | `development.md` |
| Fixtures and test selection | `testing.md` |
| Toolchains and commands | `build-pipeline.md` |
| Automated checks and release evidence | `ci-gates.md` |
