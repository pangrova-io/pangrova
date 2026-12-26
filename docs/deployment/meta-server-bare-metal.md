---
title: "Rust MetaServer on bare metal"
description: "Host requirements, zero-PostgreSQL installation, probes, and acceptance criteria for Rust MetaServer deployments"
---

# Rust MetaServer on bare metal

Deploy the standalone Rust `meta-server` executable directly with the repository's
systemd template and provisioning script. Docker, Kubernetes and Helm are not
prerequisites. Run one process per voter. Use one approved release on every host of
the same target architecture; a process supervisor may restart it, but must not select
a different startup mode or change its membership.

**Status:** Release packaging/verification, bare-metal staging, real readiness probes
and single-host OS-process qualification are implemented and recorded in
`.pangrova/metastore-v17/status.md`. This is a candidate deployment contract and
acceptance checklist, not a claim that a signed production release or a real production
cutover has passed. The Rust service has no PostgreSQL, ZooKeeper, etcd or Java
recovery-daemon runtime dependency or configuration path. That does not make the
existing Java Coordinator/Worker distribution PostgreSQL-free; qualify replacement of
application callers as a separate gate.

## Choose the topology

| Voters | Required for quorum | Appropriate use | What does not survive |
|---|---:|---|---|
| 1 | 1 | Development or explicitly non-HA edge installation | Loss of the only voter stops the service |
| 3 | 2 | Default HA acceptance; three independent failure domains in production | Loss of two voters stops quorum operations |
| 5 | 3 | Production when tolerating two independent voter failures justifies the additional cost | Loss of three voters stops quorum operations |

Three or five processes on one sufficiently provisioned machine are useful for
exercising independent process identity, transport and durable state. They share one
machine's power, kernel, storage controller and network; successfully stopping one
process is **not** evidence for surviving loss of that host. Do not raise a one-voter
cluster's fault-tolerance rating by simply starting more copies.

## Release artifact and binary identity

Use [MetaServer release verification](meta-server-release.md) to build, sign and verify
an exact-SHA release archive before installing any voter. The artifact ships
`bin/meta-server`, the bounded configuration schema and examples, licenses, a README,
and the systemd/probe deployment templates. Install the verified executable at the
canonical path used by bare metal, containers and Kubernetes:

```text
/usr/local/bin/meta-server
```

Record the archive digest, binary SHA-256, source commit and signer identity for every
voter. Do not run a test binary, cached object, source compilation, image tag or a
copied binary from another worktree in place of the approved release artifact.
`meta-server --version` alone is not proof of the executable digest; verify both.

## What the operator provisions

1. **An approved release artifact.** Verify archive provenance, SHA-256 manifest,
   executable format/architecture, version identity and detached Ed25519 signature as
   described in [MetaServer release verification](meta-server-release.md). On
   heterogeneous hosts verify each platform artifact against the same source revision
   and approval record.
2. **An issued identity per process.** Provide the real cluster, group, voter and
   process identities and the approved operator configuration
   (`config/operator-config.schema.json`). Each voter owns its own credentials. A
   hostname, PID, slot number or installation directory is not an enrolled identity.
   Protect private keys with OS file permissions (`0600`). Do not put key material in
   process arguments, logs or acceptance reports. Unknown configuration fields are
   rejected by the Rust parser; legacy PostgreSQL, ZooKeeper, etcd, JDBC and
   recovery-daemon keys or service URIs are rejected by both the Rust parser and
   `validate-deployment.py`.
3. **A canonical non-overlapping host layout.** Per voter instance `<instance>`:
   - executable: `/usr/local/bin/meta-server`;
   - private input directory: `/etc/pangrova-meta/<instance>/` containing
     `config.json`, referenced CA/certificate/private-key PEM files, optional
     bootstrap inputs, `probe-cert.pem`/`probe-key.pem` for root readiness,
     `meta-server.env` and `probe-ready.env`;
   - persistent durable storage: `/var/lib/pangrova-meta/<instance>`;
   - service definition: `/etc/systemd/system/pangrova-meta@.service`;
   - service account and directory setup: `/etc/sysusers.d/pangrova-meta.conf` and
     `/etc/tmpfiles.d/pangrova-meta.conf`.

   The `storage_root` must equal `/var/lib/pangrova-meta/<instance>` and every
   configured TLS path must be a direct child of `/etc/pangrova-meta/<instance>/`.
   On one machine sockets, storage roots and input directories must be distinct even
   though voters share the installed executable. Do not share one live database
   directory among processes. Ensure addresses in issued configs are reachable and
   match the identities approved for those endpoints.
4. **Capacity, network policy and resources.** Reserve memory per voter for configured
   caches, RPC concurrency and outstanding reads, and disk for live data, WAL growth,
   compaction high-water use and a safety margin. File descriptors, disk sync latency,
   bandwidth, ports and failure domains are separate constraints. The systemd template
   uses the same default resource bounds as the Helm candidate values (`MemoryMax=2G`,
   `CPUQuota=200%`, `LimitNOFILE=65536`); tune approved drop-ins for the real workload.
   Restrict peer, operator and client traffic separately; remote object storage is a
   separate dependency, not a substitute for local writable voter disks.
5. **An explicit service lifecycle.** Start only from the authorized state for that
   installation:
   - Generate canonical unsigned genesis and manifest-body bytes offline with
     `meta-server prepare-genesis <spec.json> <genesis-out> <manifest-body-out>`, sign
     `<manifest-body-out>` externally with the operator Ed25519 key, and initialize
     fresh voters with `fresh-root`. The optional `max_scopes` genesis spec field bounds
     the directory scope roster (default `1` when omitted; set it to the complete
     number of provisioned scopes including the root directory).
   - Ordinary `serve` expects an already admitted store and must not create one on
     error. Preserve the original directories and identities across a restart. The
     supervisor must allow the configured shutdown window to complete. Deployment or
     restart must not automatically change voter membership.
   - After `fresh-root`, only the enrolled root Administrator over pinned mTLS may call
     `RootRecoveryControlService` through the typed Java client
     (`MetaClient.rootRecoveryAuthority`): `readAdministrator` returns the exact applied
     enrollment revision, `enroll`/`revoke` manage actor identities, and
     `provisionScope` creates new scope routes pending recovery qualification. Scope
     policies are immutable once committed. A different operation ID for an
     existing scope conflicts. Correct invalid, overflowing or locally
     unrepresentable budgets before submitting another request. Before root
     retention release, only the BackupProvider role may be enrolled. Other roles
     require their scope route to be provisioned and recovery-qualified first.
   - For source bootstrap, prepare each page with `SourceBootstrapCodec`
     before signing. The limit is 1,310,720 bytes including the signing domain,
     32-byte signer key and 64-byte detached signature. The encoded page
     omits the domain. Readback evidence is limited to 8192 encoded bytes
     and the catalog-config acceptance body to 4096 bytes. The client rejects
     all-zero keys and signatures. MetaServer verifies the signature and
     the signer against the committed policy.
     Before submitting a mutation or looking up its status, the client
     checks the signed pending record, policy, initial authority and signer
     key against the request. Page imports also bind the exact ordinal.
     Evidence must cover the creation log ID, including its term and node.
   - If a reply is lost, keep the exact original operation ID, administrator
     enrollment, route, action and mutation deadline. Use the corresponding
     read-only method on the same authenticated client. Root operations support
     `resolveEnroll`, `resolveRevoke`, `resolveAcquireAnchor` and
     `resolveProvisionScope`. For source bootstrap, preserve the original signed
     bytes and use `MetaClient.sourceBootstrapAuthority` with
     `resolveCatalogConfigQualification`, `resolveImportPage` or
     `resolveVerifyComplete`. Supply a live status deadline within the remaining
     read budget, even if the original mutation deadline has passed. A receipt
     records the original result and grants no new lease. A missing receipt
     establishes absence only at the reported applied revision. A timeout or
     unavailable response leaves the outcome unknown. Do not resubmit the
     mutation to determine whether it committed.
   - Enroll a separate read-only probe actor (for example BackupProvider role with
     root-directory scope) before enabling root readiness; do not use administrator or
     provider-control credentials for `probe-ready`.
6. **Task windows and scope authority.** The production user listener also mounts the
   typed `TaskWindowService` (`MutateTaskWindow`, `ResolveTaskWindow`,
   `ReadTaskWindow`) with the same pinned mTLS authentication, per-method pre-decode
   message limits and configured `task_window_requests` admission limit. Task windows
   require an active execution-owner scope and a live Coordinator-owned
   ExecutionAnchor; provisioning that scope requires the qualified journal provider
   role. A cancelled superseded dispatched attempt requires proven drain, preserves
   the replacement attempt, and releases its quota/slot occupancy only after that
   drain is committed; expiry, maximum counts or restart never release held custody.
   Do not expose `TaskWindowService` or the backup provider service on peer or
   provider-only listeners. After a clean restart, verify an authorized
   `ReadTaskWindow`/`ResolveTaskWindow` returns the same committed coverage,
   frontier and receipt rather than repeating a mutation, and that exhausted
   scope and registry quotas remain exhausted.
7. **Non-root group placement hosts.** A non-root group voter uses
   `authority.kind=remote` with pinned `root_seeds` and the original
   `operator_signer_sha256_hex`. That host owns no root directory group, user
   listener, or backup provider configuration; it resolves only its own placement
   through the production typed mTLS peer service and never uses plaintext or HTTP
   discovery. Ordinary `serve` requires an already qualified active placement in the
   current root directory and fails closed for pending, denied, unavailable, or
   foreign placements. To create a newly provisioned target group, the root
   Administrator first commits the operator-signed group manifest through
   `RootGroupProvisionService`, then each target voter starts explicitly with
   `meta-server fresh-target <config.json> <group-id-hex> <process-incarnation-hex>
   <signed-group-bootstrap-file> <root-created-term> <root-created-node>
   <root-created-index>` (or `resume-target` after an interrupted initialization).
   The target opens the real Raft owner with the exact original signed marker,
   commits only the original `TargetBootstrap` command, and stays on its peer
   listener while the root host's authenticated all-voter collector reads every
   target voter's durable bootstrap witness. The root directory then atomically
   replaces the pending witness with the qualified descriptor and activates the
   group; both target startup and later ordinary `serve` fail closed unless that
   qualified authority matches the local certificate, process incarnation,
   membership, and immutable target marker.

## Provision and operate with systemd

Prepare a voter bundle directory containing `config.json`, every CA/certificate/key
file referenced by the config with the exact installed basename, `probe-cert.pem` and
`probe-key.pem` for root hosts, and the mode-specific bootstrap inputs. Then run the
production provisioning script against the verified release binary:

```bash
# Example root voter, ordinary serve (omit bootstrap arguments).
python3 deploy/bare-metal/pangrova-meta/provision.py stage \
  --source-dir /path/to/root-voter-bundle --instance root --mode serve \
  --group-hex 726f6f74 --process-hex 726f6f742d70726f632d30 \
  --host-root / --release-binary /path/to/verified/pangrova-meta/bin/meta-server \
  --probe-tls-server-name meta-0.example.invalid \
  --probe-server-leaf-sha256-hex <64-hex-user-listener-leaf-sha256> \
  --probe-directory-revision <committed-genesis-directory-revision> \
  --probe-owner-epoch <committed-owner-epoch> \
  --probe-authority-epoch <committed-authority-epoch>
```

For `fresh-root`/`resume-root`, the bundle also contains `signed-manifest`,
`canonical-genesis` and `operator-public-key`, and the command adds
`--operator-signer-sha256-hex <64-hex-public-key-sha256>`. For `fresh-target`/
`resume-target`, the remote bundle contains `signed-target-bootstrap`, and the command
adds `--root-created-term`, `--root-created-node` and `--root-created-index` from the
original root commit. Root readiness probe epochs, directory revision, TLS server name
and exact leaf pin are explicit flags with no implicit defaults; remote deployments
reject root probe flags instead of ignoring them. `provision.py` rejects legacy
config, mismatched profile/mode, missing or malformed TLS/PEM files, non-owner-only
private keys, wrong storage root, missing bootstrap/probe inputs, validates the whole
bundle before writing and rolls back on failure, so validation failures write no
partial host layout.

The staged service uses:

```ini
ExecStart=/usr/local/bin/meta-server $META_MODE $META_CONFIG $META_GROUP_HEX $META_PROCESS_HEX $META_EXTRA_ARGS
KillSignal=SIGTERM
TimeoutStopSec=180
Restart=on-failure
ReadWritePaths=/var/lib/pangrova-meta
```

`meta-server.env` carries `META_MODE`, `META_CONFIG`, `META_GROUP_HEX`,
`META_PROCESS_HEX` and mode-specific `META_EXTRA_ARGS`. Enable and start one instance
per voter after validation:

```bash
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py config \
  --config /etc/pangrova-meta/root/config.json --expect-authority root --check-files
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py env \
  --env /etc/pangrova-meta/root/meta-server.env --expect-authority root
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py unit \
  --unit /etc/systemd/system/pangrova-meta@.service
systemctl daemon-reload
systemctl enable --now pangrova-meta@root.service
```

The systemd template runs as `pangrova-meta`, uses `ProtectSystem=strict` with only
`/var/lib/pangrova-meta` writable and `/etc/pangrova-meta` read-only, drops privileges,
and applies `SIGTERM` with a bounded stop timeout. Do not substitute `SIGKILL` or a
different startup mode to recover from a failed admission; follow the recovery mode
explicitly.

### Readiness and liveness

Root readiness is a real authenticated read-only application call:

```bash
sh deploy/bare-metal/pangrova-meta/probe-ready.sh root
```

The wrapper strictly parses `/etc/pangrova-meta/<instance>/meta-server.env` and
`probe-ready.env` without sourcing or shell evaluation, rejects unknown/legacy keys,
malformed values, server keys placed in `probe-ready.env`, probe keys placed in
`meta-server.env`, duplicate keys across either file, and inconsistent mode/probe
kind, then executes the canonical binary:

```text
/usr/local/bin/meta-server probe-ready <https-endpoint> <tls-server-name> \
  <server-leaf-sha256-hex> <ca.pem> <client.pem> <client.key> \
  <cluster-hex> <group-hex> <scope-id-hex> <owner-epoch> <directory-rev> \
  <authority-epoch> <timeout-ms>
```

It verifies cluster/group/scope identity, epochs, revision, committed applied cut and
observation deadline over pinned mTLS `RootDirectoryReadService.ResolveScopeRoute`. A
live PID, open port, TCP/TLS handshake or leader election alone is insufficient. A
read-only deployment role must not need administrator credentials.

Remote-only hosts use the authenticated peer placement read:

```text
/usr/local/bin/meta-server probe-remote-ready <config.json> <group-id-hex> \
  <process-incarnation-hex> <timeout-ms>
```

It succeeds only when the current root quorum placement for this exact certificate and
process incarnation is qualified and active; pending, denied, unavailable, revoked or
foreign placements fail closed.

Operational liveness may observe only the local peer listener (for example a local TCP
check on port 9402). It must not require quorum and must not be used as readiness.
The Helm chart implements the same readiness commands and peer-listener liveness/startup
probes; see [Zero-PostgreSQL MetaServer on Kubernetes](meta-server-kubernetes.md).
Its `remote` host profile ships the exact non-root `group-id.hex`/peer-TLS secret
layout, `fresh-target`/`resume-target` signed-target bootstrap input layout and explicit
root-peer network allowlist, while keeping root and remote profiles in separate
releases.

The existing [server workspace](https://github.com/pangrova-io/pangrova/blob/c526a83260391657905b23d580c587c66599c7b6/pangrova-metastore/pangrova-metastore-server/Cargo.toml)
defines the release target. The [operator configuration model](https://github.com/pangrova-io/pangrova/blob/c526a83260391657905b23d580c587c66599c7b6/pangrova-metastore/pangrova-metastore-server/crates/meta-server/src/config_model.rs)
defines the accepted fields.

## Decide whether the requested profile fits

Choose the required profile first; never silently replace three or five voters with
one. For each host, reserve capacity for the operating system and other services.
Within what remains, the upper bound for co-located voters is the smallest of:

- allocatable CPU divided by the per-voter peak CPU budget;
- available memory divided by the per-voter peak memory budget;
- available **persistent** storage divided by the per-voter disk budget.

Round each quotient down. Count WAL growth, live data, compaction high-water space and
a safety margin in the disk budget. Count configured cache and RPC in-flight budgets
plus the **measured** process overhead in the memory budget. Do not double count host
reserves. Do not count RAM-backed temporary storage as persistent capacity. File
descriptors, disk synchronization latency, bandwidth, available ports and required
failure domains are separate constraints; passing the arithmetic does not establish
readiness.

For a reproducible **candidate** planning example only, the repository's Helm values
request 1 CPU and 1 GiB per voter, limit each voter to 2 CPU and 2 GiB, and allocate
20 GiB persistent storage per voter. Using those limits as a provisional fit check
gives:

| Requested voters | Sum of per-voter CPU budgets | Sum of per-voter memory budgets | Dedicated durable space |
|---:|---:|---:|---:|
| 1 | 2 CPU | 2 GiB | 20 GiB |
| 3 | 6 CPU | 6 GiB | 60 GiB |
| 5 | 10 CPU | 10 GiB | 100 GiB |

These are neither measured production requirements nor a promise of throughput. For
production, verify the per-voter budget and distinct failure domain on each chosen
host; totals across hosts cannot compensate for one undersized host. Missing release
provenance, an unknown budget, insufficient capacity, duplicate identities/directories/ports,
or no genuine readiness checks leave the profile **not qualified**. Report which
prerequisite is missing; do not change the profile or advertise the service as ready.

## Storage exhaustion, stalled I/O and clock behavior

- **Storage exhaustion fails closed.** A synchronous RocksDB/WAL write that fails
  because the filesystem or an OS allocation limit is exhausted returns no committed
  receipt. The live group handle is quarantined: later reads and writes on the same
  process fail until the supervisor restarts it, and readiness probes fail closed. When
  a failed synchronous write left only a partial WAL tail, the store restores that WAL
  to its exact pre-write length before returning the error, so previously committed
  state remains readable after space is restored. An operation whose log entry was
  already committed before its state apply failed may resolve as the exact original
  receipt after restart; never assume a timeout or error means the operation is absent.
  Resolve the original operation with its original bytes and ID.
- **Missing WAL at restart.** The service validates the selected manifest and
  identity before writable recovery. It requires a regular, canonically named
  WAL with a number greater than any synced, closed WAL recorded by the pinned
  RocksDB manifest. On a missing WAL error, preserve the entire directory and
  recover from a verified replica. Never create an empty replacement file.
  This check cannot detect every missing tail when no closed WAL is recorded,
  or a live WAL truncated at a complete record boundary.
- **Stalled or slow storage does not extend deadlines.** Ordinary reads and writes are
  bounded by the request deadline and a bounded local monotonic execution cap. A
  request that the server observes only after its deadline expired is rejected, and a
  client timeout or cancellation is never evidence that a submitted mutation was
  rejected or committed. Use the original operation ID to observe the durable result
  once storage is responsive. Snapshot selection and log purging recheck their
  admission deadline after measuring WAL sizes for rollback and before writing.
  The store rejects regressing votes, inconsistent commit identities and attempts
  to truncate committed entries awaiting application.
- **Wall-clock regression fails closed.** The production `SystemReadClock` rejects
  backward wall-time movement; while the clock regresses, time-bounded reads and writes
  report unavailable instead of accepting stale authority. Persisted scope clock floors
  also reject a restarted process whose clock is behind already committed state.
  Forward skew can only shorten deadlines and cannot extend an issued root-recovery
  lease. Keep voter hosts synchronized to their approved time source; do not restart
  with a rolled-back clock to regain liveness.
- **Lifecycle diagnostics on stderr** use structured JSON events: `startup_begin`,
  `listener_ready`, `bootstrap_ready`, `shutdown_begin` and `shutdown_complete`. Every
  returned startup error after `startup_begin` and before `listener_ready` emits
  `startup_failed` with an `error_class` (`capacity_exhausted`, `permission_denied`,
  `deadline_exceeded`, `invalid_input`, `unavailable`, `network_bind` or
  `runtime_error`). A failed startup never emits `listener_ready`.

## Acceptance: record each gate separately

| Gate | Required observation |
|---|---|
| Per-voter process | The expected executable, release identity, process identity, addresses and durable directory all match. Every voter is a separate OS process. |
| Genuine readiness | Obtain a fresh, successful authorized application read on the expected current route using the real `meta-server probe-ready` command described above (or `probe-remote-ready` for a non-root placement host); check cluster/group identity, committed revision and observation deadline. A live PID, open port, TCP/TLS handshake or leader election alone is insufficient. A read-only deployment role must not need administrator credentials. |
| Single-node durability | Use an already authorized ordinary operation and read its exact original outcome through the real public service transport. After a clean SIGTERM and ordinary `serve` restart, read that same outcome. Never substitute a repeated mutation for evidence that the original result survived. |
| Three/five-voter consistency | Record the voters, the starting applied revision and an ordinary committed outcome. With quorum intact after loss of the selected node, obtain a fresh authorized read including that outcome. Without quorum, operations requiring it must not return successful current results. Rejoin existing members through the supported lifecycle and check convergence. |
| Isolation and host deployment | With multiple processes on a single host, verify that stopping one does not stop siblings or redirect one process into another's directory. Verify the canonical `/usr/local/bin/meta-server` layout, systemd unit/env/probe contract, graceful SIGTERM drain and measured RSS/disk. Repeat on independent hosts before claiming machine-level HA. |

Retain the source revision, executable digest, topology, actual operation/result
identifiers, applied revisions and pass/fail for each gate. Redact keys and credential
material. Report unrun cases as unrun, including unavailable release artifacts, missing
operator-provisioned inputs and insufficient physical resources.

The repository runner executes the current single-host gate evidence in one command;
see `.pangrova/metastore-v17/qualification/s36/README.md`. It packages and verifies
the release artifact, stages the host layout with the extracted binary, and runs the
compiled OS-process qualification suites against that staged binary. Record its output
without converting single-host evidence into cross-host HA or production deployment
claims.

The isolated Helm candidate in `deploy/helm/pangrova-meta/` is an alternative
packaging surface, not a dependency or proof of live readiness; see
[Zero-PostgreSQL MetaServer on Kubernetes](meta-server-kubernetes.md).
