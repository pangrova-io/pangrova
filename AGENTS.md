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
  Commit state, indexes and receipts atomically. Resolve unknown effects by
  original operation ID before attempting another write.
- Implement the real path first. Batch related changes. Give concurrent writers
  separate files and build outputs. Preserve protocol field numbers and edit
  generated code only through its source. Keep credentials and local paths out
  of commits. See `SECURITY.md` for reporting.
- Use existing authorization. Confirm new dependencies, core upgrades,
  ownership transfers or CI policy changes outside that scope.

## Work and verification

Read the relevant section below once as needed. Do not preload every file.
During development, run a focused check to resolve an actual uncertainty.
Record the expected success and refusal cases as you implement. Reuse builds
and evidence for matching inputs. A handoff or a commit does not start a new
test cycle. Update affected public docs and tests with the implementation.

On the assembled candidate, verify correctness, actual test execution and
supported environments. Report failures, skipped work and remaining risks
accurately. Keep performance experiments and review conventions outside CI.

| When needed | Source under `.pangrova/rules/` |
|---|---|
| Ownership, persistence, JNI and execution | `architecture.md` |
| Implementation and conventions | `code-standards.md` |
| Workflow and local diagnostics | `development.md` |
| Fixtures and test selection | `testing.md` |
| Toolchains and commands | `build-pipeline.md` |
| Automated checks and release evidence | `ci-gates.md` |
