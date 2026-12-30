# Development

Start with the repository [working agreement](../../AGENTS.md). Identify the
owner, intended behavior and the smallest example that distinguishes success
from failure. Check `.pangrova/modules.yaml` when crossing a module boundary.
Keep ordinary design choices in the owning code and review them in context.

## Local diagnostics

Choose a tool only when it answers a question raised by the change. These are
available under `.pangrova/scripts/`. They are not a checklist for each edit.

| Question | Tools |
|---|---|
| Ownership and API placement | `check-module-manifest.sh`, `check-spi-annotations.sh`, `check-native-boundaries.sh` |
| Naming or placeholder code | `check_domain_names.py`, `detect-dead-stubs.sh` |
| Documentation and test references | `check-doc-class-refs.sh`, `check-doc-behaviour-coverage.py`, `check-e2e-truthfulness.sh` |
| Local paths or generated artifacts | `check-environment-specific-info.sh`, `check-dev-artifacts.sh` |

Use [Checkstyle and SpotBugs](build-pipeline.md) for focused Java review.
Use `cargo fmt --all -- --check` and `cargo clippy --workspace --all-targets`
in the Rust workspace for formatting and lint diagnostics. Run
`bash .pangrova/setup.sh --check` when changing instruction discovery.

## Integration

Reuse setup through a private environment file. Record the revision, inputs,
toolchain, selected cases, exit status and log location once. Reuse results
when source, dependencies, configuration, environment and selection match.
Avoid polling CI. For a failed command keep its exit status and full log.
Start with `python3 -B .pangrova/scripts/ci_failure_summary.py "$log"`, then
inspect the relevant lines and rerun only the affected path after a fix.

Bind [final checks](ci-gates.md) to the accepted revision. Report business
cutover, removal of obsolete code and dependencies, and production acceptance separately. Verify
real callers and runtime dependencies before declaring a backend retired.

Use the publication manifest and sidebar for new public pages. Keep temporary
records outside `docs/`. Clean only artifacts you own after writers finish.
