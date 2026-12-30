# Testing

Choose the smallest boundary that can reveal the defect. Combine selections
on the assembled revision. Keep independent processes where isolation matters.

| Change | Useful evidence |
|---|---|
| Rules, docs or tooling | Affected checks, including negative cases for gate changes |
| Local logic or contract | Focused examples, boundaries and error paths |
| Encoding, ordering or concurrency | Invariants, deterministic races, cleanup and replay |
| Cross-module behavior | Real caller through the assembled provider |
| SQL, protocol, deployment or JNI | Affected end-to-end and packaged runtime paths |

Use existing fixtures or small fakes for local behavior. Use real services
and Testcontainers with mapped endpoints for integration. Wait for observable
readiness or ordering. Control seeds, clocks and shared resources. Preserve
the first failure and distinguish missing prerequisites from success.

A distributed claim requires independent processes and endpoints. One endpoint
with multiple identities demonstrates routing only. Test the actual packaged
JNI revision and immutable model fixture when required.

Daily Java tests exclude `native-required`, `routing-integration`, `performance`
and `e2e`. Full CI covers their correctness cases. Run `worker-capability-capture`
once before the reactor and `native-runtime-owner` in isolated forks grouped by
runtime and backend. Keep `latency-baseline` manual. Check every requested class
and method against the current attempt's reports, including skips and failures.

Retire tests of removed implementation details. Combine duplicates while
preserving independent business behaviors, failure cases and qualification
coverage. When a documented behavior moves, update its test reference in
[the behavior manifest](../behaviour-contracts.json).
