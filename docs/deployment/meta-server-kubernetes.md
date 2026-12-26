---
title: "Zero-PostgreSQL MetaServer on Kubernetes"
description: "Deploy the standalone Rust MetaServer with Helm using real readiness probes, mTLS inputs, and persistent voter storage"
---

# Zero-PostgreSQL MetaServer on Kubernetes

`deploy/helm/pangrova-meta` is the isolated zero-PostgreSQL Kubernetes deployment
surface for the standalone Rust `meta-server`. It installs no PostgreSQL, ZooKeeper,
etcd, JDBC, compatibility gateway or Java recovery daemon, and it does not switch the
existing Pangrova Coordinator/Worker release. The chart executes the same production
binary path as bare metal and the container image: `/usr/local/bin/meta-server`.

**Status:** The chart renders and validates 1-, 3- and 5-voter root releases and
remote-only placement releases, with real `probe-ready`/`probe-remote-ready` commands
and fail-closed input checks. An offline render is not a live cluster deployment or a
production cutover approval; the Pod resources intentionally require
`candidateOnly: true`.

## Topology and operator inputs

| Voters | `allowSingleVoter` | Use | Quorum |
|---:|---|---|---:|
| 1 | `true` | Development or explicitly non-HA edge installation | 1 |
| 3 | `false` | Default production HA topology | 2 |
| 5 | `false` | Production tolerating two independent voter failures | 3 |

Each voter runs in its own StatefulSet Pod with its own persistent volume claim,
unique credentials Secret, peer-only headless Service and explicit failure domain.
Pod names and labels are routing/scheduling details, not signed membership. For
three or five voters the chart requires pod anti-affinity by hostname, a majority
PodDisruptionBudget, `OnDelete` updates, and Retain PVC policy for deletion and scale.
Do not scale or delete PVCs to change Raft membership; use the signed membership flow.

Provide:

- `candidateOnly: true`.
- An immutable image digest `image: repository@sha256:<64-hex>` built from a verified
  release artifact containing `/usr/local/bin/meta-server`, a POSIX shell, `cat`,
  `install` and `wc`.
- `voters`: one-, three- or five-voter entries with unique `name`, per-voter
  `secretName`, homogeneous `profile` (`root` or `remote`) and explicit `mode`:
  - `root`: `serve`, `fresh-root`, `resume-root`, `root-recover`;
  - `remote`: `serve`, `fresh-target`, `resume-target`.
- For the `root` profile:
  - per-voter credential Secret keys (exact names): `config.json`,
    `root-group.hex`, `process-incarnation.hex`, `peer-ca.pem`, `peer-cert.pem`,
    `peer-key.pem`, `user-ca.pem`, `user-cert.pem`, `user-key.pem`, `provider-ca.pem`,
    `provider-admin-cert.pem`, `provider-admin-key.pem`, `probe-cert.pem`,
    `probe-key.pem`;
  - `probeReady.root`: `clusterHex`, `groupHex`, exact root directory `scopeIdHex`
    (`73797374656d2f726f6f742d6469726563746f72792f7631`), `ownerEpoch`,
    `directoryRevision`, `authorityEpoch`, and the exact staged probe paths
    `caPem=/pangrova-meta-input/user-ca.pem`,
    `clientCertificatePem=/pangrova-meta-input/probe-cert.pem`,
    `clientPrivateKeyPem=/pangrova-meta-input/probe-key.pem`, plus
    `probeReady.timeoutMs` (`1..10000`; the readiness probe timeout includes a one
    second margin);
  - per voter `probeTlsServerName` and `probeServerLeafSha256Hex` for the exact user
    listener certificate.
- For the `remote` profile: per-voter Secret keys `config.json`, `group-id.hex`,
  `process-incarnation.hex`, `peer-ca.pem`, `peer-cert.pem`, `peer-key.pem`; explicit
  `rootPeers.cidrs` (host `/32` or `/128` only) and `rootPeers.port`. The remote
  readiness probe uses `meta-server probe-remote-ready /pangrova-meta-input/config.json
  "$(cat .../group-id.hex)" "$(cat .../process-incarnation.hex)" <timeoutMs>` over
  the pinned root placement peer read and fails closed while pending or unqualified.
- Bootstrap inputs for explicit modes:
  - `fresh-root`/`resume-root`: separate `bootstrapManifestSecret` with
    `signed-manifest` + `raw-operator-key`, `bootstrapGenesisSecret` with
    `canonical-genesis`, and the independent `operatorSignerSha256Hex` public pin.
  - `fresh-target`/`resume-target`: separate `bootstrapTargetSecret` with
    `signed-target-bootstrap`, `root-created-term`, `root-created-node`,
    `root-created-index`.
  - `serve`/`root-recover` reject bootstrap inputs; the chart never generates, signs
    or re-signs bootstrap identities.
- Root network inputs: explicit provider host CIDRs (`/32` or `/128`), provider port,
  provider-admin callback namespace/labels, and optional `clients` selectors for the
  user listener port 9403. Each client entry requires `namespace` plus non-empty
  `podLabels`; wildcard CIDRs and generic client access are rejected. Remote releases
  reject provider and client selectors.
- Resource requests/limits (`resources.requests`/`limits`), persistent storage
  (`storage.size`, optional `storageClassName`), DNS selector, and
  `terminationGracePeriodSeconds` covering the configured Rust shutdown bound.

## Readiness, liveness, and shutdown

- **Readiness** is a genuine authenticated application read. For `root`,
  `probe-ready` sends a pinned-mTLS `RootDirectoryReadService.ResolveScopeRoute` call
  with an enrolled read-only probe certificate and checks the cluster, group, scope,
  epochs, revision, applied cut and observation deadline. For `remote`,
  `probe-remote-ready` performs a pinned-mTLS current placement read and verifies the
  qualified active placement for this exact certificate/process.
- **Liveness and startup** observe only the local peer listener (`tcpSocket` on
  `peer`/9402). They do not require consensus quorum, so quorum loss does not cause a
  kubelet restart storm. They do not establish readiness.
- **Graceful drain** is `SIGTERM` to the direct `meta-server` process (PID 1 inside the
  container); Kubernetes `terminationGracePeriodSeconds` bounds the configured
  `host.shutdown_ms` drain. `preStop` scripts or forced kills are not required and
  must not bypass the drain deadline.
- Containers run as UID/GID `10001`, drop all capabilities, disallow privilege
  escalation, use a read-only root filesystem, copy only exact per-voter input files
  from projected Secret symlinks into an owner-only memory tmpfs, and never mount
  another voter's credentials. NetworkPolicy isolates peer traffic, provider callback,
  explicit client selectors and DNS egress.

## Legacy and unsafe configuration rejection

`values.schema.json` uses `additionalProperties: false` at every object level and the
chart template guards legacy settings explicitly. PostgreSQL, ZooKeeper, etcd, JDBC
and recovery-daemon keys (`postgres`, `postgresql`, `zookeeper`, `zk`, `etcd`, `jdbc`,
`recoveryDaemon`, `recovery_daemon`, `legacyPg`, `recovery-daemon`) and malformed or
wildcard network/TLS/bootstrap inputs are rejected at render time instead of being
silently ignored. The operator configuration JSON is independently validated by
`deploy/bare-metal/pangrova-meta/validate-deployment.py config` and by the Rust
`OperatorConfig` parser, which denies unknown fields.

Run validation and render tests:

```bash
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py config \
  --config pangrova-metastore/pangrova-metastore-server/config/operator-config.example.json
HELM_BINARY=helm python3 deploy/helm/pangrova-meta/tests/test_render.py
```

The render tests cover positive 1/3/5-voter renders, explicit client ingress,
fresh/resume/target bootstrap modes, real probe commands, liveness/startup probes,
persistent storage, PDB/anti-affinity/NetworkPolicy, and negative missing mTLS/probe,
missing bootstrap, legacy service and unsafe input cases. They install nothing and do
not claim live cluster readiness.

For host provisioning and release verification, see
[Rust MetaServer on bare metal](meta-server-bare-metal.md) and
[MetaServer release verification](meta-server-release.md). A live production deployment
still requires external persistent volumes, real CNI enforcement, certificate/TLS
qualification, leader loss/partition scenarios and production cutover approval.
