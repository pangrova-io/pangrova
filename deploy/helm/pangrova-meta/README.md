# Pangrova Meta zero-PostgreSQL deployment candidate

This chart is the isolated zero-PostgreSQL deployment surface for the existing Rust
`meta-server` binary. It installs no PostgreSQL, ZooKeeper, etcd, JDBC, second Meta
backend, compatibility gateway or Java recovery daemon. The standard Pangrova product
chart (`deploy/helm/pangrova`) uses this exact chart as its local dependency and
separately deploys operator-issued Coordinator and Worker instances. Installing
this chart by itself does not deploy those roles. Neither chart authorizes a
production cutover.

The chart, bare-metal systemd unit and Meta container image all execute the same
production binary path: `/usr/local/bin/meta-server`. The container build contract is
`deploy/docker/Dockerfile.meta` over an extracted, verified release artifact.

## Operator inputs

- Kubernetes 1.32 or newer for retained StatefulSet PVC policy.
- An independently qualified immutable container image reference
  (`repository@sha256:<digest>`) built from a verified release artifact and containing
  the actual `/usr/local/bin/meta-server`, a POSIX shell, `cat`, `install` and `wc`.
- An explicit one-, three- or five-voter topology for one homogeneous host profile per
  release: `profile: root` (default) or `profile: remote`. One voter requires
  `allowSingleVoter: true` and is development/edge only. Three or five production
  voters require separate Kubernetes nodes, independent persistent storage and separated
  storage/failure domains. Pod names and labels are scheduling/routing details, **not**
  signed membership or process identity.
- One unique per-voter credentials Secret in the exact layout below. The operator
  provisions the issued identities, mTLS CA/certificate/key files and original operator
  config; no material is generated from Pod ordinals and no private value appears in
  Helm values or ConfigMaps.

| Profile | Required Secret keys (exact names) |
|---|---|
| `root` | `config.json`, `root-group.hex`, `process-incarnation.hex`, `peer-ca.pem`, `peer-cert.pem`, `peer-key.pem`, `user-ca.pem`, `user-cert.pem`, `user-key.pem`, `provider-ca.pem`, `provider-admin-cert.pem`, `provider-admin-key.pem`, `probe-cert.pem`, `probe-key.pem` |
| `remote` | `config.json`, `group-id.hex`, `process-incarnation.hex`, `peer-ca.pem`, `peer-cert.pem`, `peer-key.pem` |

- Root readiness requires real authenticated application reads. `probe-cert.pem` and
  `probe-key.pem` are a separate read-only actor (for example an enrolled
  `BackupProvider` with root-directory scope) used by `meta-server probe-ready`; they
  must not be administrator or provider-control credentials. Supply:
  - `probeReady.root`: `clusterHex`, `groupHex`, exact root directory `scopeIdHex`
    (`73797374656d2f726f6f742d6469726563746f72792f7631`), `ownerEpoch`,
    `directoryRevision`, `authorityEpoch`, exact staged paths
    `caPem=/pangrova-meta-input/user-ca.pem`,
    `clientCertificatePem=/pangrova-meta-input/probe-cert.pem`,
    `clientPrivateKeyPem=/pangrova-meta-input/probe-key.pem`, and
    `probeReady.timeoutMs` (`1..10000`, readiness timeout adds one second margin);
  - each root voter: `probeTlsServerName` and `probeServerLeafSha256Hex` (the exact
    user-listener leaf certificate SHA-256).
- Remote-profile readiness uses `meta-server probe-remote-ready` with the mounted
  config/group/process identity over the pinned root peer placement read. Pending,
  unqualified, revoked or foreign placements fail closed.
- Startup `fresh-root`/`resume-root` require separate bootstrap Secrets
  (`bootstrapManifestSecret` with `signed-manifest` + `raw-operator-key` and
  `bootstrapGenesisSecret` with `canonical-genesis`) plus the independently supplied
  `operatorSignerSha256Hex` pin. `fresh-target`/`resume-target` require a separate
  `bootstrapTargetSecret` with `signed-target-bootstrap`, `root-created-term`,
  `root-created-node` and `root-created-index`. Ordinary `serve`/`root-recover` reject
  bootstrap inputs. The chart never generates, signs or re-signs bootstrap inputs.
- Explicit provider host CIDRs (`/32` or `/128` only), provider port, DNS workload
  selector, provider-admin callback namespace/labels, and `clients` selectors for the
  root user listener (port 9403). Each client selector requires a namespace and
  non-empty Pod labels; wildcard CIDRs and generic client access are rejected.
  Remote-profile releases require explicit root-peer host CIDRs/pairs and reject
  provider/client selectors.
- Graceful termination time must cover configured Rust shutdown; both Kubernetes PVC
  retention rules are Retain. Do not scale voters or delete PVCs to change Raft
  membership; use the signed membership workflow.

The per-voter StatefulSet mounts only that voter's Secret into an owner-only tmpfs
copy; projected symlinks are never passed to Rust. Per-voter peer-only headless
Services publish not-ready peer addresses. A majority PDB, required pod anti-affinity
for multi-voter releases, manual `OnDelete` updates and NetworkPolicy isolate peer,
provider and client paths. Liveness/startup probes only observe the local peer
listener and never require consensus quorum, so a quorum loss cannot create a restart
storm; readiness remains an authenticated application read.

## Validation and offline acceptance

```bash
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py config \
  --config pangrova-metastore/pangrova-metastore-server/config/operator-config.example.json
HELM_BINARY=helm python3 deploy/helm/pangrova-meta/tests/test_render.py
```

The render tests cover positive 1/3/5-voter root and remote renders, real
`probe-ready`/`probe-remote-ready` probe commands, liveness/startup probes,
explicit client ingress, exact timestamp Secret layouts and rejected unsafe/legacy
inputs including PostgreSQL, ZooKeeper, etcd, JDBC and recovery-daemon settings.
The local test pin is official Helm v3.22.2 linux-amd64 SHA-256
`ceb5ab7ba9f8e973a79c23fe68b5932dbf4f943cb2de0679aaf54e68794a9ffd`
([official release](https://github.com/helm/helm/releases/tag/v3.22.2)).

An offline render does not substitute for a real same-source image/certificate
deployment with external persistent volumes, CNI enforcement, leader loss/partition
and production cutover approval.
