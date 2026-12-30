# CI boundary

Automate a check when failure demonstrates an incorrect result, invalid test
evidence or incompatibility in a supported environment. Put implementation
guidance in [AGENTS.md](../../AGENTS.md) and [local review](development.md).
Avoid a second job when the existing result answers the same question.

| CI verifies | Examples |
|---|---|
| Product behavior | SQL results, access control, rejected writes, replay, recovery, protocol and JNI compatibility |
| Test integrity | Expected tests ran, meaningful assertions, required jobs succeeded, artifacts match their producer and revision |
| Environment coverage | JDK 17/21, Python 3.10/3.12, Linux/macOS, x86-64/Arm64, sanitizers and independent processes where applicable |

Naming, source layout, formatting, complexity, ownership declarations, review
approvals and documentation conventions belong to the contributor and reviewer.
Run JMH, SQL latency thresholds and scale comparisons separately. CI may
validate a workload's data, result and transport contracts without timing it.

## Selection and evidence

- Draft PRs get fast script feedback. Readiness and subsequent updates use
  [the full merge-base diff](../scripts/ci_change_scope.py) for product CI.
  Count deletions and both sides of renames. Main, develop and release calls
  run the full product chain. [Validation result](../../.github/workflows/ci.yml)
  requires every selected job to succeed. Draft feedback cannot qualify a merge.
- [MetaServer checks](../../.github/workflows/metastore-qualification.yml)
  select storage, platform and dependency checks together at readiness and
  by changed inputs on updates. They report separately from product CI.
  For a fresh run, dispatch the required suite with the exact expected SHA.
- Record the actual checkout. PR product CI tests the merge revision and
  MetaServer checks test the head. Keep evidence tied to its revision, inputs
  and environment. A skipped job supplies no new evidence.
- Build the current production image once. Verify the artifact and source
  revision at consumption. Keep independently linked OSS coverage separate.
