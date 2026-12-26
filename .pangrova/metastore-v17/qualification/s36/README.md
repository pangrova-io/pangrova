# S36 bare-metal qualification runner

`run-s36-qualification.py` executes the real single-host MetaServer deployment
qualification at the current clean worktree commit:

```bash
# Toolchains: Rust 1.98.1 pinned by the workspace, cargo, protoc in PROTOC,
# openssl, ssh-keygen and Python 3.11+ (Python 3.9 compatible here).
PATH="$HOME/.rustup/toolchains/1.98.1-aarch64-apple-darwin/bin:$PATH" \
PROTOC="$HOME/.pangrova/native-deps/bin/protoc" \
python3 .pangrova/metastore-v17/qualification/s36/run-s36-qualification.py \
  --evidence-out /tmp/s36-qualification.json
```

The runner:

1. verifies the exact source commit/tree and builds the release `meta-server`;
2. packages the deterministic release archive three times with
   `deploy/release/package-meta-release.py assemble` and asserts identical bytes;
3. generates an ephemeral offline Ed25519 key with `ssh-keygen`, signs the archive,
   verifies it with `deploy/release/verify-meta-release.py` including the exact
   source tree, and asserts a tampered archive copy is rejected;
4. extracts the verified archive, stages the canonical bare-metal host layout with
   `/usr/local/bin/meta-server`, systemd unit/env and probe configuration through
   `deploy/bare-metal/pangrova-meta/provision.py` with explicit root probe epochs
   and revision, and validates the staged config, env and unit;
5. executes `bare_metal_process_qualification` and
   `remote_target_process_qualification` in `--release` mode with
   `PANGROVA_META_TEST_BINARY` pointing at the staged release-artifact binary and
   `PANGROVA_META_RELEASE_BINARY_SHA256` pinning its digest; both suites verify
   `--version`, binary SHA-256 and the running process executable identity.

The evidence JSON records the exact commit, binary/archive SHA-256, commands,
timings, test counts and measured RSS/disk lines. The ephemeral signing key,
fixture certificates and logs exist only in the temporary work directory (or
`--work-dir`) and are never committed. This runner proves single-host OS-process
and packaging behavior; cross-physical-host HA, long-run soak and a real
production deployment/cutover remain separate gates.
