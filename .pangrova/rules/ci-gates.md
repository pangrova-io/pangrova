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
  compare the head with the merge base at readiness and the prior head on
  updates. Storage and authority share one verified server and Java reactor.
  Platform and dependency checks follow their own inputs. Dispatch a fresh
  suite with its exact SHA if evidence is incomplete.
- Product CI tests the PR merge revision. Share its Linux MetaServer across
  both JDKs and process tests. Verify revision and digest before execution.
  Build the production image once. Keep linked OSS qualification separate.
  A skipped job or a different checkout supplies no evidence for this run.
- Prefer a test of behavior over matching command text. Give each failure
  one owner. Keep separate cases for distinct environments or failure modes.
