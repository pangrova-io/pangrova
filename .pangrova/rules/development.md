# Development

Validation is proportional to a change's blast radius. Commands are in
`build-pipeline.md`; test policy is in `testing.md`; CI selection is in `ci-gates.md`.

## Before Editing

- Read the target, its nearest tests and the worktree state; preserve unrelated changes.
- Trace callers before changing a public API, SPI, configuration key, protobuf field
  or JNI signature, and check dependency direction in `architecture.md` for
  cross-module changes.
- Identify the cheapest check that could disprove the change.

## Implementation

- Stay within the requested ownership boundary and use established abstractions.
- Fix causes. Do not hide symptoms with silent fallback, broad exception handling,
  warning suppression, retries or longer timeouts.
- Change both sides of protobuf and JNI contracts together; never hand-edit generated
  sources.
- Add or update tests when observable behavior changes.

## Selecting Validation

### During development

1. Group related implementation, callers, tests and documentation across
   contributors into a local batch. Individual edits, local commits and subtask
   handoffs do not trigger a test cycle or push. Check sooner when a result
   would change the design or unblock another contributor.
2. Once the batch is testable, run the smallest relevant checks, such as a lint
   check, contract test or focused unit test. Compile alone when execution needs
   the assembled runtime. Record the remaining coverage for integration.
3. The primary agent combines overlapping test selections and assigns one owner
   per shared build or suite. Share verified outputs for identical inputs. Avoid
   competing builds in the same directory and duplicate copies of large caches.

### At integration

Before the final commit, freeze the combined candidate and run the selected
local checks, including required E2E. Select coverage from the whole diff,
including earlier batches. Run each required suite once per applicable platform,
configuration and artifact set. Use the broader run to cover included checks
when the environment and selection match.

- Cover the owning module and relevant repository gates. Include dependent modules
  or the full reactor for shared APIs, parent POMs, dependency management, protocol
  or cross-module changes. Tooling and documentation edits alone need only their
  own checks, even under a Native directory.
- JNI, protobuf, Native packaging and execution-boundary changes need Native build
  and tests, fresh packaging, Java consumers and affected E2E/smoke coverage.
  Native memory, ownership, JNI or concurrency changes also need ASan. Java-only
  concurrency uses stress/race tests. Repeat timing-sensitive tests after
  concurrency or flakiness fixes.
- Include E2E and smoke for changes affecting startup, planning/execution,
  transport, serialization, Native loading or deployment connectivity. Group
  these checks at integration across all affected paths.
- Full production regression remains required for runtime/build/test PRs before
  merge, protected-branch pushes and releases. Run it locally for broad execution
  changes or when focused checks cannot cover the affected boundaries. The full
  reactor includes E2E and activation smoke. Preserve the separate process and
  linked OSS selections in `build-pipeline.md`.

After a fix, retest the failure first. Changes to code, tests, fixtures, build
inputs or runtime configuration invalidate the affected results. Verify that
the final commit matches the tested inputs. When pushing, send the batch
together for full review validation. Require all selected gates on the final
revision before merge, even when local checks passed.

## Failure Triage

- Capture the concrete error and reproduce it with the smallest command.
- Separate change-caused failures from baseline or environment failures with
  evidence; fix only what blocks validation of the requested change.
- Retries must not turn an intermittent failure into a pass. Keep unaffected passing
  evidence and rerun the failed or newly affected scope after a relevant correction.
- Report a missing prerequisite such as Docker as a blocker. Never claim a check
  passed if it did not run.

## Completion

- Review the diff for scope creep, dead code, secrets, machine paths and generated
  files.
- For every new or changed feature, check the affected pages under `docs/` and add
  or update user workflows, SQL/API contracts, configuration, architecture and
  operational content in the same change. Undocumented behavior is incomplete.
- Run `.pangrova/scripts/clean-dev-artifacts.sh` and confirm
  `.pangrova/scripts/check-dev-artifacts.sh` passes.
- Report changed files, checks executed with results, and verified blockers, linking
  long logs.
