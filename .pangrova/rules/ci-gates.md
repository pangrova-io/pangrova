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

## When checks run

- Draft PRs get fast script feedback. **Draft checks** cannot qualify a merge.
- On readiness and subsequent updates, [scope selection](../scripts/ci_change_scope.py)
  uses the complete merge-base diff. Include removals and both sides of renames.
  Select affected tests, site builds, SDKs, Native platforms and production
  regression. Rules and local style settings alone need no product build.
- Main and develop pushes and release calls run the full product correctness
  chain. Keep independent authority qualification and release evidence separate.

[Validation result](../../.github/workflows/ci.yml) requires all selected jobs.
Missing, failed, cancelled or unexpectedly skipped checks block acceptance.
Run the assembled candidate once per distinct environment and input set.
