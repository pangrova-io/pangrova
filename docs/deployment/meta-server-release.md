---
title: "MetaServer release verification"
description: "Build, package, sign, and verify an exact-SHA Rust MetaServer release artifact"
---

# MetaServer release verification

The Rust `meta-server` executable is the sole production MetaServer binary for
bare-metal, container, and Kubernetes deployments. Every supported packaging surface
installs or executes the same canonical path, `/usr/local/bin/meta-server`. A release
artifact binds that exact executable to one source commit, one target architecture,
its configuration schema and examples, licenses, and host deployment templates.

**Status:** The packaging, verification, and detached Ed25519 signature workflow is
implemented and tested. The current workspace version is `0.0.0`; a final production
release still requires an independently approved signed artifact built from the
integrated release commit. No private signing key is stored in this repository.

## Artifact contents

`deploy/release/package-meta-release.py assemble` creates a deterministic tar.gz
whose root is `pangrova-meta-<release-version>-<target>/`:

| Path | Purpose |
|---|---|
| `bin/meta-server` | Exact compiled release executable (mode `0755`) |
| `README.md` | MetaServer runtime, modes, and operator entry points |
| `LICENSE`, `NOTICE` | Repository license and notice |
| `config/operator-config.schema.json` | Exact JSON Schema for the bounded operator configuration |
| `config/operator-config.example.json` | Root-host operator configuration example |
| `config/operator-config.remote.example.json` | Remote-only placement host example |
| `config/README.md` | Configuration model and validation commands |
| `deploy/systemd/pangrova-meta@.service` | systemd template unit using `/usr/local/bin/meta-server` |
| `deploy/systemd/meta-server.env.example` | Per-voter environment example |
| `deploy/systemd/probe-ready.env.example` | Readiness probe environment example |
| `deploy/systemd/probe-ready.sh` | Strict probe wrapper for `probe-ready` / `probe-remote-ready` |
| `deploy/systemd/pangrova-meta.sysusers` | Service account definition |
| `deploy/systemd/pangrova-meta.tmpfiles` | Persistent storage and private input directories |
| `release-provenance.json` | Commit/tree, target, toolchain channel, version, binary and config digests |
| `SHA256SUMS` | SHA-256 manifest of every other file in the archive |

The archive stores fixed ownership (`0:0`), normalized modes, and the source commit
timestamp, and sorts entries deterministically. Rebuilding the archive with the same
binary and commit produces identical bytes. The command also writes a sidecar
descriptor JSON and an output `SHA256SUMS` covering the archive and descriptor.

## Build and package

Use the pinned Rust toolchain from the MetaServer workspace and a matching `PROTOC`:

```bash
python3 deploy/release/package-meta-release.py assemble \
  --project . \
  --source "$(git rev-parse HEAD)" \
  --output /tmp/pangrova-meta-release \
  --tag v0.0.0 --candidate
```

Without `--binary`, `assemble` runs the exact locked release build:

```bash
cargo build --release --locked \
  --manifest-path pangrova-metastore/pangrova-metastore-server/Cargo.toml \
  -p meta-server --bin meta-server --target <target>
```

`--binary` packages an already built executable from the same source commit; the
script still verifies the target executable format/architecture and exact
`meta-server <package-version>` output from `--version`. `--tag` is optional; an
untagged build is explicitly a candidate. Publishing requires a `v`-prefixed tag
matching the non-SNAPSHOT workspace package version unless `--candidate` is set.
Supported targets are `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`,
`x86_64-apple-darwin`, and `aarch64-apple-darwin`.

For Linux, keep the toolchain's normal executable settings. The packaging and
verification commands accept 64-bit little-endian ELF executables (`ET_EXEC`)
and position-independent executables (`ET_DYN` with `DF_1_PIE` in the mapped
dynamic table). The entry point must lie in the file-backed part of an
executable load segment. A shared library with an entry point still fails
the PIE check. Each program header table and dynamic table read is limited
to 64 KiB. Run both commands on a host that can execute the target binary
for its version check.

No private key or secret is read from or written to the repository during packaging.

## Signing key provisioning and rotation

Signing uses a real detached Ed25519 signature produced by OpenSSH `ssh-keygen`.
Provision the signing key offline on an approved signing host or in an operator secret
store/HSM-backed signing workflow:

```bash
# Offline operator host; store the private key only in the approved secret store.
ssh-keygen -t ed25519 -a 100 -C "pangrova-meta-release-2026" \
  -f /secure/operator/pangrova-meta-release-2026
chmod 600 /secure/operator/pangrova-meta-release-2026

# Publish this public line out-of-band in the operator allowed-signers file.
printf 'pangrova-meta-release-2026 %s\n' \
  "$(cat /secure/operator/pangrova-meta-release-2026.pub)" \
  > /secure/release/pangrova-meta-allowed-signers
```

Rules:

- Never commit private keys, passphrases, secret store exports, or generated
  signatures containing secrets. Do not reuse source-authorization, TLS, or backup
  provider keys for release signing.
- Distribute `allowed_signers` through an independent trusted channel and record its
  digest in the release approval record. Verification fails closed when the expected
  identity is absent, ambiguous, or not `ssh-ed25519`.
- Rotation: generate a new key with a new identity, add its public key line to
  `allowed_signers` alongside the previous key, sign new releases with the new key,
  and keep the previous public key until all releases signed within the retention
  window have been retired. Remove only the retired public key; never rewrite an
  existing release signature.
- A compromised key is removed from `allowed_signers` immediately and the incident
  record identifies all affected artifacts; rebuild and re-sign them from the exact
  source commit with the new key.

Sign a built archive with `deploy/release/package-meta-release.py sign`:

```bash
python3 deploy/release/package-meta-release.py sign \
  --archive /tmp/pangrova-meta-release/pangrova-meta-0.0.0-aarch64-apple-darwin.tar.gz \
  --key /secure/operator/pangrova-meta-release-2026
```

This runs the full structural/content verification (including the `SHA256SUMS`
manifest, exact file set, provenance, binary format/version digest and shipped
configuration examples) and writes a detached `<archive>.sig` using the namespace
`pangrova-meta-release`. It refuses invalid or tampered archives, group/world-readable
keys and existing signature files, and never prints key material.

## Operator verification

Verification is a real command with fail-closed checks for archive structure,
manifest integrity, provenance identity, binary format/version, configuration schema
and examples, canonical systemd binary path, and detached Ed25519 signature:

```bash
python3 deploy/release/verify-meta-release.py \
  /tmp/pangrova-meta-release/pangrova-meta-0.0.0-aarch64-apple-darwin.tar.gz \
  --source "$(git rev-parse HEAD)" \
  --source-tree "$(git rev-parse HEAD^{tree})" \
  --target aarch64-apple-darwin \
  --signature /tmp/pangrova-meta-release/pangrova-meta-0.0.0-aarch64-apple-darwin.tar.gz.sig \
  --allowed-signers /secure/release/pangrova-meta-allowed-signers \
  --signer-identity pangrova-meta-release-2026
```

A detached signature is required unless `--unsigned` is passed explicitly; `--unsigned`
is only for local candidate inspection and reports `signatureVerified: false`.
`--expected-sha256` additionally pins the archive digest, `--source-tree` pins the
exact source tree, and `--tag` pins a release tag. Verification rejects:

- tampered archive bytes (including truncated or trailing gzip data), tampered
  signature bytes, wrong signer key or identity, and missing signature arguments;
- unexpected archive roots/members, symlinks, traversal paths, wrong file set, mode
  drift, missing/unlisted files, or a mismatch between `SHA256SUMS` and content;
- provenance commit/tree/target/tag/version mismatch with expected identity;
- tampered binary bytes/size, wrong executable format/architecture, or wrong
  `meta-server --version` identity;
- legacy PostgreSQL, ZooKeeper, etcd, JDBC or recovery-daemon keys or service URIs in
  the shipped configuration examples, or schema/example drift;
- systemd unit or probe script not referencing `/usr/local/bin/meta-server`.

The release verification tests enforce positive and negative paths:

```bash
python3 -B -m unittest discover -s .pangrova/scripts/tests -p 'test_meta_release.py' -v
```

They cover deterministic repeated packaging, signed verification, tampered archive,
binary, manifest, provenance, trailing gzip data and malformed provenance rejection,
signing refusal for tampered archives, wrong executable version identity, wrong
expected source/tree/target/digest, missing/wrong signature, dirty tracked or
untracked source trees, and legacy configuration rejection with small synthetic
fixtures, not production binaries.

## Container image

Build the Meta container image from the extracted, verified release artifact so the
image uses the exact packaged executable at `/usr/local/bin/meta-server`:

```bash
tar -xzf pangrova-meta-0.0.0-aarch64-apple-darwin.tar.gz
# Build on the matching target architecture for the selected base image.
docker build -f deploy/docker/Dockerfile.meta \
  --build-arg SOURCE_COMMIT="<40-char-source-sha>" \
  -t registry.invalid/pangrova-meta:0.0.0 \
  pangrova-meta-0.0.0-aarch64-apple-darwin
```

`deploy/docker/Dockerfile.meta` rejects legacy service references in its contract test,
uses the same canonical binary path as bare metal and Helm, sets `STOPSIGNAL SIGTERM`,
runs as UID/GID `10001`, and ships the configuration schema/examples and probe wrapper.
The Helm chart requires an immutable image digest (`repository@sha256:<digest>`); do
not deploy a mutable tag. The current repository does not publish a signed container
image or a production release; that remains an operator/CI release gate.

## Related operations

- [Rust MetaServer on bare metal](meta-server-bare-metal.md)
- [Zero-PostgreSQL MetaServer on Kubernetes](meta-server-kubernetes.md)
- [MetaServer operations runbook](../operations/meta-server-runbook.md)
