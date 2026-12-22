# AGENTS.md

Repository guidance for coding agents. This file is the entry point;
`.pangrova/rules/` is the single source of architecture and development policy.
Explicit user instructions take precedence over this file.

## Project

Pangrova is a distributed SQL query engine for lakehouse architecture. A Java
Coordinator parses and plans SQL with Calcite; Workers execute Substrait plans in a
C++20 Velox runtime through JNI and exchange Arrow data over Flight.

| Path | Contents |
|---|---|
| `pangrova-*/` | Maven domain modules; contracts are published under `.api` packages |
| `pangrova-velox/` | C++20 native runtime (CMake), JNI bridge and GoogleTest suites |
| `pangrova-lance/` | Rust SDK and C ABI; produces one sealed static archive for Velox |
| `pangrova-filesystem/pangrova-filesystem-native/` | Format-neutral Native object transport and filesystem C header |
| `pangrova-protocol/` | Protobuf execution boundary shared by Java and C++ |
| `pangrova-testing/` | Test kit, integration/E2E/smoke suites and JMH benchmarks |
| `docs/`, `website/` | Formal published documentation and the Docusaurus site |
| `.pangrova/` | Canonical rules, module manifest and executable repository gates |

`.pangrova/modules.yaml` records each artifact's owner and allowed dependencies.

## Commands

Use JDK 17 for local product builds and tests, JDK 21 for Checkstyle, Maven 3.9+,
Python 3.11+ for repository tooling, Docker for container tests and CMake/Ninja
with a C++20 compiler for Native work. Check `python3 --version` on macOS.
Use `.pangrova/rules/build-pipeline.md` for Java, Native, packaging, sanitizer
and full regression commands. Select repository checks by scope in `ci-gates.md`.

```bash
python3 -B -m unittest discover -s .pangrova/scripts/tests -p 'test_*.py'  # gate tooling
bash .pangrova/scripts/check-module-manifest.sh   # module ownership baseline
```

Choose commands by stage in `development.md`. Batch related edits locally across
contributors and run focused checks. Before the final commit, the primary agent
coordinates the required Java/native chain, E2E and smoke on the assembled
candidate. When pushing, send the validated batch together and keep full review
and release requirements intact.

## Rules

Read each rule relevant to the task before editing; read it once, and reread only
if its content or the task scope changes.

| Rule | Read when |
|---|---|
| `development.md` | Every change: workflow, validation selection, failure triage |
| `architecture.md` | Cross-module, routing, wiring, or Java/native boundary changes |
| `code-standards.md` | Writing Java, C++, JNI, dependencies, logging, or commits |
| `testing.md` | Adding or changing tests and test infrastructure |
| `build-pipeline.md` | Java, Native, packaging, sanitizer or full-chain builds |
| `ci-gates.md` | Changing CI, gate scripts, or repository tooling |

SPIs may precede implementations. Before changing a contract, verify its callers,
implementation, wiring, and tests.

## Workflow

1. Inspect the target, callers, and nearest tests; preserve unrelated worktree changes.
2. Make the smallest root-cause change consistent with existing abstractions.
3. Add or update tests for changed behavior.
4. Report the tested revision, results, deferred checks and blockers. Keep the
   candidate open until all required checks pass on the final revision.
5. For every new or changed feature, check and update the affected documentation
   under `docs/` in the same change: user workflows, SQL/API contracts,
   configuration, architecture, and operations. Do not leave a feature
   undocumented. Admit each formal page explicitly through `website/docs-publication.json`
   (reader audience and purpose) and one owner in `website/sidebars.ts`; check content
   against code and real evidence. Run the website publication and link gates
   together on the assembled documentation. Keep temporary notes, drafts,
   internal evidence, and arbitrary auxiliary files outside
   `docs/`; only the existing declared recovery measurement tool is an exception.
   Update `.pangrova/rules/` only when architecture constraints or repository policy change.
6. Before ending a session, run `.pangrova/scripts/clean-dev-artifacts.sh` and
   confirm `.pangrova/scripts/check-dev-artifacts.sh` passes.

Prefer Conventional Commits with a module scope, for example
`fix(worker): release Arrow buffers on task cancel`. PRs use
`.github/PULL_REQUEST_TEMPLATE.md`.

## Multi-Agent Execution

- When sub-agents are available, proactively use them in parallel for complex
  tasks with independent parts. Keep simple or strictly sequential work with
  one agent. Choose the number of agents based on the work and available resources.
- The primary agent defines each assignment's goal, scope, expected output and
  checks. Give concurrent writers disjoint file sets and coordinate access to
  shared build outputs and other mutable resources.
- Each sub-agent follows the applicable repository rules, preserves others'
  changes and reports findings, edits, checks run and blockers. Reuse the same
  agent for follow-up work when practical.
- The primary agent continues independent work while others run, resolves
  dependencies, reviews and integrates results, and verifies the combined
  outcome. Run session cleanup once all agents have finished.

## Boundaries

- Always: keep both sides of protobuf and JNI contracts in one change; use
  TestContainers with mapped ports for external services.
- Ask first: adding dependencies or upgrading core libraries, changing module
  ownership in `.pangrova/modules.yaml`, or changing CI workflows.
- Never: hand-edit generated protocol sources or renumber existing protobuf
  fields; hide failures with fallback
  behavior, retries, or broad exception handling; disable or weaken tests; add
  mock frameworks; claim a check passed that did not run; revert user changes
  outside the task; commit secrets, personal paths, or machine-specific state;
  recreate the retired non-published `docs/internal/` directory.

Run `.pangrova/setup.sh --check` after changing this file or the rules layout.
Security reports follow `SECURITY.md`.
