---
title: "Rust MetaServer on bare metal"
description: "Host requirements and acceptance criteria for single- and multi-process Rust MetaServer deployments"
---

# Rust MetaServer on bare metal

Deploy the standalone Rust `meta-server` executable directly. Docker, Kubernetes and
Helm are not prerequisites. Run one process per voter. Use one approved release on
every host of the same target architecture; a process supervisor may restart it, but
must not select a different startup mode or change its membership.

**Status:** This is a deployment contract and acceptance checklist, not an installer
or a claim that the current release has passed it. The Rust service does not require
a PostgreSQL service. That does not make the current Java Coordinator/Worker
distribution PostgreSQL-free. Qualify the service first, then qualify replacement of
the application callers as a separate gate.

## Choose the topology

| Voters | Required for quorum | Appropriate use | What does not survive |
|---|---:|---|---|
| 1 | 1 | Development or explicitly non-HA edge installation | Loss of the only voter stops the service |
| 3 | 2 | Default HA acceptance; three independent failure domains in production | Loss of two voters stops quorum operations |
| 5 | 3 | Production when tolerating two independent voter failures justifies the additional cost | Loss of three voters stops quorum operations |

Three or five processes on one sufficiently provisioned machine are useful for
exercising independent process identity, transport and durable state. They share
one machine's power, kernel, storage controller and network; successfully stopping
one process is **not** evidence for surviving loss of that host. Do not raise a
one-voter cluster's fault-tolerance rating by simply starting more copies.

## What the operator provisions

1. **A release artifact.** Verify binary identity, target ABI, runtime dependencies
   and release provenance against an independently approved release. Record its
   digest for every voter. A test executable, cached object, source compilation,
   image tag or `--version` output is not a running service. On heterogeneous hosts,
   verify each platform artifact against the same release and source revision.
2. **An issued identity per process.** Provide the real cluster, group, voter and
   process identities and the approved operator configuration. Each voter owns its
   own credentials. A hostname, PID, slot number or installation directory is not
   an enrolled identity. Protect private keys with OS file permissions. Do not put
   key material in process arguments, logs or acceptance reports.
3. **Non-overlapping local resources.** For each voter set a distinct canonical,
   persistent `storage_root`, and explicitly assigned peer and user-listener
   bind addresses. On one machine the sockets and paths must be distinct even
   though the nodes share an installation of the executable. Ensure the addresses
   in the issued configuration can be reached and match the identities approved
   for those endpoints. Do not share one live database directory among processes.
4. **Capacity and network policy.** Reserve memory per voter for its configured
   caches, RPC concurrency and outstanding reads; add the OS and co-located
   services when sizing the host. Reserve disk for the live store, maintenance
   high-water use and a measured safety margin. Set file descriptor/process limits
   and measure disk sync latency under the intended parallel load. Restrict peer
   and operator traffic separately from authorized client traffic. Treat a remote
   object store as a separate dependency when configured, not a replacement for
   the local writable disks of consensus voters.
5. **An explicit service lifecycle.** Start only from the authorized state for
   that installation. Generate canonical unsigned genesis and manifest-body bytes
   offline with `meta-server prepare-genesis <spec.json> <genesis-out> <manifest-body-out>`,
   sign `<manifest-body-out>` externally with the operator Ed25519 key, and
   initialize fresh voters with `fresh-root`. The optional `max_scopes` genesis spec
   field bounds the directory scope roster (default `1` when omitted; set it to the
   complete number of provisioned scopes including the root directory). Ordinary `serve` expects an already
   admitted store and must not create one on error. Preserve the original
   directories and identities across a restart. The supervisor must allow the
   configured shutdown window to complete. Deployment or restart must not
   automatically change voter membership. After `fresh-root`, only the enrolled
   root Administrator over pinned mTLS may call `RootRecoveryControlService`
   through the typed Java client (`MetaClient.rootRecoveryAuthority`):
   `readAdministrator` returns the exact applied enrollment revision,
   `enroll`/`revoke` manage actor identities, and `provisionScope` creates new
   scope routes pending recovery qualification. Scope policies are immutable
   once committed: retrying the same operation ID returns the exact original
   receipt, while a different operation ID for an existing scope conflicts. An
   invalid, overflowing or locally unrepresentable budget is rejected as a
   typed capacity/authority outcome and must not be retried as a different
   scope policy until corrected. Before root retention release,
   only the BackupProvider role may be enrolled; other roles require their
   scope route to be provisioned and recovery-qualified first. Keep the original
   operation ID and deadline when retrying an operator mutation so MetaServer
   returns the exact committed receipt.

   The production user listener also mounts the typed `TaskWindowService`
   (`MutateTaskWindow`, `ResolveTaskWindow`, `ReadTaskWindow`) with the same
   pinned mTLS authentication, per-method pre-decode message limits and
   configured `task_window_requests` admission limit. Task windows require an
   active execution-owner scope and a live Coordinator-owned ExecutionAnchor;
   provisioning that scope requires the qualified journal provider role. A
   cancelled superseded dispatched attempt requires proven drain, preserves the
   replacement attempt, and releases its quota/slot occupancy only after that
   drain is committed; expiry, maximum counts or restart never release held
   custody. Do not expose `TaskWindowService` or the backup provider service on
   peer or provider-only listeners. After a clean restart, verify an authorized
   `ReadTaskWindow`/`ResolveTaskWindow` returns the same committed coverage,
   frontier and receipt rather than repeating a mutation, and that exhausted
   scope and registry quotas remain exhausted.
6. **Non-root group placement hosts.** A non-root group voter uses
   `authority.kind=remote` with pinned `root_seeds` and the original
   `operator_signer_sha256_hex`. That host owns no root directory group, user
   listener, or backup provider configuration; it resolves only its own
   placement through the production typed mTLS peer service and never uses
   plaintext or HTTP discovery. Ordinary `serve` requires an already qualified
   active placement in the current root directory and fails closed for pending,
   denied, unavailable, or foreign placements. To create a newly provisioned
   target group, the root Administrator first commits the operator-signed
   group manifest through `RootGroupProvisionService`, then each target voter
   starts explicitly with
   `meta-server fresh-target <config.json> <group-id-hex> <process-incarnation-hex> <signed-group-bootstrap-file> <root-created-term> <root-created-node> <root-created-index>`
   (or `resume-target` after an interrupted initialization). The target opens
   the real Raft owner with the exact original signed marker, commits only the
   original `TargetBootstrap` command, and stays on its peer listener while the
   root host's authenticated all-voter collector reads every target voter's
   durable bootstrap witness. The root directory then atomically replaces the
   pending witness with the qualified descriptor and activates the group; both
   target startup and later ordinary `serve` fail closed unless that qualified
   authority matches the local certificate, process incarnation, membership,
   and immutable target marker.

The existing [server workspace](https://github.com/pangrova-io/pangrova/blob/c526a83260391657905b23d580c587c66599c7b6/pangrova-metastore/pangrova-metastore-server/Cargo.toml)
defines the release target. The [operator configuration model](https://github.com/pangrova-io/pangrova/blob/c526a83260391657905b23d580c587c66599c7b6/pangrova-metastore/pangrova-metastore-server/crates/meta-server/src/config_model.rs)
defines the accepted fields. Containers use the same executable and authority
contract; the [isolated Helm candidate](https://github.com/pangrova-io/pangrova/blob/c526a83260391657905b23d580c587c66599c7b6/deploy/helm/pangrova-meta/README.md)
is an alternative packaging surface, not a dependency or proof of readiness.
Its `remote` host profile ships the exact non-root `group-id.hex`/peer-TLS
secret layout, `fresh-target`/`resume-target` signed-target bootstrap input
layout and explicit root-peer network allowlist, while keeping root and
remote profiles in separate releases.


## Decide whether the requested profile fits

Choose the required profile first; never silently replace three or five voters
with one. For each host, reserve capacity for the operating system and other
services. Within what remains, the upper bound for co-located voters is the
smallest of:

- allocatable CPU divided by the per-voter peak CPU budget;
- available memory divided by the per-voter peak memory budget;
- available **persistent** storage divided by the per-voter disk budget.

Round each quotient down. Count WAL growth, live data, compaction high-water
space and a safety margin in the disk budget. Count configured cache and RPC
in-flight budgets plus the **measured** process overhead in the memory budget.
Do not double count host reserves. Do not count RAM-backed temporary storage as
persistent capacity. File descriptors, disk synchronization latency, bandwidth,
available ports and required failure domains are separate constraints; passing
the arithmetic does not establish readiness.

For a reproducible **candidate** planning example only, the repository's Helm
values request 1 CPU and 1 GiB per voter, limit each voter to 2 CPU and 2 GiB,
and allocate 20 GiB persistent storage per voter. Using those limits as a
provisional fit check gives:

| Requested voters | Sum of per-voter CPU budgets | Sum of per-voter memory budgets | Dedicated durable space |
|---:|---:|---:|---:|
| 1 | 2 CPU | 2 GiB | 20 GiB |
| 3 | 6 CPU | 6 GiB | 60 GiB |
| 5 | 10 CPU | 10 GiB | 100 GiB |

These are neither measured production requirements nor a promise of throughput.
For production, verify the per-voter budget and distinct failure domain on each
chosen host; totals across hosts cannot compensate for one undersized host.
Missing release provenance, an unknown budget, insufficient capacity, duplicate
identities/directories/ports, or no genuine readiness checks leave the profile
**not qualified**. Report which prerequisite is missing; do not change the
profile or advertise the service as ready.

## Storage exhaustion, stalled I/O and clock behavior

- **Storage exhaustion fails closed.** A synchronous RocksDB/WAL write that
  fails because the filesystem or an OS allocation limit is exhausted returns
  no committed receipt. The live group handle is quarantined: later reads and
  writes on the same process fail until the supervisor restarts it, and
  readiness probes fail closed. When a failed synchronous write left only a
  partial WAL tail, the store restores that WAL to its exact pre-write length
  before returning the error, so previously committed state remains readable
  after space is restored. An operation whose log entry was already committed
  before its state apply failed may resolve as the exact original receipt
  after restart; never assume a timeout or error means the operation is
  absent. Resolve the original operation with its original bytes and ID.
- **Stalled or slow storage does not extend deadlines.** Ordinary reads and
  writes are bounded by the request deadline and a bounded local monotonic
  execution cap. A request that the server observes only after its deadline
  expired is rejected, and a client timeout or cancellation is never evidence
  that a submitted mutation was rejected or committed. Use the original
  operation ID to observe the durable result once storage is responsive.
- **Wall-clock regression fails closed.** The production `SystemReadClock`
  rejects backward wall-time movement; while the clock regresses, time-bounded
  reads and writes report unavailable instead of accepting stale authority.
  Persisted scope clock floors also reject a restarted process whose clock is
  behind already committed state. Forward skew can only shorten deadlines and
  cannot extend an issued root-recovery lease. Keep voter hosts synchronized
  to their approved time source; do not restart with a rolled-back clock to
  regain liveness.
- **Lifecycle diagnostics on stderr** use structured JSON events:
  `startup_begin`, `listener_ready`, `shutdown_begin` and `shutdown_complete`.
  Every returned startup error after `startup_begin` and before
  `listener_ready` emits `startup_failed` with an `error_class`
  (`capacity_exhausted`, `permission_denied`, `deadline_exceeded`,
  `invalid_input`, `unavailable`, `network_bind` or `runtime_error`). A failed
  startup never emits `listener_ready`.

## Acceptance: record each gate separately

| Gate | Required observation |
|---|---|
| Per-voter process | The expected executable, release identity, process identity, addresses and durable directory all match. Every voter is a separate OS process. |
| Genuine readiness | Obtain a fresh, successful authorized application read on the expected current route using `meta-server probe-ready <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <client.pem> <client.key> <cluster-hex> <group-hex> <scope-id-hex> <owner-epoch> <directory-rev> <authority-epoch> <timeout-ms>`; check cluster/group identity, committed revision and observation deadline. A live PID, open port, TCP/TLS handshake or leader election alone is insufficient. A read-only deployment role must not need administrator credentials. |
| Single-node durability | Use an already authorized ordinary operation and read its exact original outcome through the real public service transport. After a clean restart, read that same outcome. Never substitute a repeated mutation for evidence that the original result survived. |
| Three/five-voter consistency | Record the voters, the starting applied revision and an ordinary committed outcome. With quorum intact after loss of the selected node, obtain a fresh authorized read including that outcome. Without quorum, operations requiring it must not return successful current results. Rejoin existing members through the supported lifecycle and check convergence. |
| Isolation | With multiple processes on a single host, verify that stopping one does not stop siblings or redirect one process into another's directory. Repeat on independent hosts before claiming machine-level HA. |
| Client cutover (later) | From the real Coordinator and Worker entry points, qualify registration, a query, dispatch, completion and the exact original result with no PostgreSQL fallback. A server RPC implementation that is not registered on the production listener is not covered. |

Retain the source revision, executable digest, topology, actual operation/result
identifiers, applied revisions and pass/fail for each gate. Redact keys and
credential material. Report unrun cases as unrun, including unavailable release
artifacts, missing operator-provisioned inputs and insufficient physical resources.
