# Pangrova Meta isolated deployment candidate

This chart is the first isolated deployment surface for the existing Rust
`meta-server` binary. It does not install PostgreSQL, ZooKeeper, etcd, a
second Meta backend, or a compatibility gateway. It does not update the
existing Pangrova Coordinator/Worker release. It is **not a production
qualification or cutover mechanism**.

## Operator inputs

- Kubernetes 1.32 or newer, because retained StatefulSet PVC policy is stable
  starting in that version.
- An independently qualified immutable Meta container image reference
  (`repository@sha256:<digest>`) containing the actual
  `/usr/local/bin/meta-server`, a POSIX shell, `install`, `cat`, and `wc`.
  The chart does not invent an image or build/sign a binary. Image construction,
  release attestation and actual host wiring remain separate acceptance work.
- An explicit one-, three-, or five-voter topology for one homogeneous host
  profile per release: `profile: root` (default) or `profile: remote`. One
  release may not mix profiles because its PDB and NetworkPolicy select one
  group. One voter requires `allowSingleVoter: true` and is
  development/edge only. Three or five voters require separate Kubernetes
  nodes, independent persistent storage, and appropriately separated
  storage/failure domains. Pod labels and names are routing/scheduling
  details, **not** signed membership or process identity.
- For `profile: remote` (standalone non-root target-group hosts), the voter
  credential Secret contains exactly `config.json`, `group-id.hex`,
  `process-incarnation.hex`, `peer-ca.pem`, `peer-cert.pem`, `peer-key.pem`.
  The leader's non-root target config already names `authority.kind: remote`,
  its pinned `root_seeds`, and `operator_signer_sha256_hex`; no root user,
  provider-admin or backup-provider credentials are mounted and no user
  listener port is exposed. Modes are `serve`, `fresh-target` and
  `resume-target`. `fresh-target` and `resume-target` additionally require
  `bootstrapTargetSecret` (a Secret separate from credentials) with keys
  `signed-target-bootstrap`, `root-created-term`, `root-created-node` and
  `root-created-index`; the chart passes the decimal term/node/index as the
  exact `meta-server` arguments and fails closed on malformed values. Because
  these hosts have no root voter in the release, `rootPeers.cidrs` (explicit
  host `/32` or `/128` only) and `rootPeers.port` are required and admit only
  the root peer host endpoints for both the activation witness ingress and
  root-seed egress. Root-profile releases reject `rootPeers` and remote-profile
  releases reject provider CIDRs/callback selectors; qualify the actual CNI
  source/destination addresses before use.
- One unique per-voter credentials Secret. The operator must prepare the
  exact existing Rust `OperatorConfig` JSON and original issued
  process-incarnation and peer/user/admin certificate/key files. Reference
  existing signed identity and provider scope; do not generate identities
  from ordinals, use Pod service-account credentials, or reuse private keys.
  Use the exact file names shown in the init template. No private value is
  embedded in Helm values or emitted into a ConfigMap.
- In the actual operator JSON, use the canonical real
  `/pangrova-meta-input/` paths, `/pangrova-meta-data` as the storage root,
  `0.0.0.0:9402` as the peer bind and `0.0.0.0:9403` as the user bind.
  Set exact actual peer DNS/cert SAN and provider configuration by the
  signed original owner. Files copied to the input tmpfs are regular
  owner-only files; projected Secret symlinks are never passed to Rust.
- An explicit startup mode for each voter:
  `serve` opens an already Ready enrolled root and fails when absent.
  `fresh-root` and `resume-root` require the actual immutable original
  signed manifest, canonical genesis, operator public key, and independently provisioned public signer
  hash in the immutable approved Helm input (never from the manifest Secret); the chart does not create or automatically re-sign them.
  Remote-profile `fresh-target`/`resume-target` use the separate
  `bootstrapTargetSecret` layout above and never mount root bootstrap inputs.
  `root-recover` is explicit recovery, never an automatic fallback.
  Fresh/resume inputs reside in separate named immutable bootstrap Secrets.
  The operator must switch to ordinary serve only after actual committed
  Ready and the exact original per-node storage/process identity are proven.
  A crash does not automatically select a different startup mode.
- Explicit provider host CIDRs (/32 or /128), provider port, DNS workload
  selector, and the dedicated provider-admin callback namespace and workload
  labels only. This policy grants no generic client or direct client Pod-IP
  ingress. TLS and application role authorization remain mandatory. The
  manifest does not expose an external load balancer or shared credentials.
  Actual CNI enforcement, absence of conflicting additive NetworkPolicies,
  peer DNS, provider retention, and TLS must be independently qualified.
- Graceful termination time must cover the actual configured Rust shutdown
  bound; adjust the chart value to the qualified operator config. Both
  Kubernetes PVC retention rules are Retain. Do not delete PVCs or scale
  the voter set to perform consensus membership changes: use the actual
  signed Raft membership workflow first.

The separate one-replica StatefulSet and per-voter Secret prevent every
Pod from receiving every voter's private key. Per-voter peer-only headless
Services publish not-ready peer addresses for bootstrap/recovery. They do
not publish a user endpoint or a TLS readiness claim. A majority PDB and
manual OnDelete updates avoid automatic rolling membership changes.
During candidate development, readiness is intentionally false. A real
authenticated selected-root/role readiness check and fully wired new
Coordinator/Worker ownership must be implemented and independently
qualified before replacing that fail-closed probe and publishing a user
service. A listening socket or `--version` is not cluster readiness.

## Offline acceptance

`HELM_BINARY=helm python3 tests/test_render.py` runs the actual offline
Helm 1/3/5 render checks (Python 3 and PyYAML). It does not install a chart
or contact a Kubernetes cluster. It tests exact role topology, unique
credential Secrets, independent PVCs, majority protection, peer-only
routing, strict explicit mode/qualification, the standalone remote-only
profile input/target secret layout and rejected unsafe inputs.
The local test pin is official Helm v3.22.2 linux-amd64 SHA-256
`ceb5ab7ba9f8e973a79c23fe68b5932dbf4f943cb2de0679aaf54e68794a9ffd`
([official release](https://github.com/helm/helm/releases/tag/v3.22.2)).
See [Kubernetes StatefulSet PVC retention](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#persistentvolumeclaim-retention).

Required next actual evidence: build and seal same-source OCI artifact,
real signed per-voter bootstrap and existing restart, true zero-PG
Coordinator/Worker configuration and listener readiness wiring, one and
three/five independent persistent nodes, actual mTLS and network isolation,
leader loss/partition, capacity/retention/backup restore, and independent
production switch approval. An offline render never substitutes for these.
