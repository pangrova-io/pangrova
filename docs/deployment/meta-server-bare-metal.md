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

**Release status.** Use this candidate deployment contract to qualify a specific
build. Record signed release verification, host staging, readiness and process
qualification separately for the exact commit being installed. The Rust service has no PostgreSQL, ZooKeeper, etcd or Java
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
     fresh voters with `fresh-root`. Use two distinct, new absolute output paths in
     canonical directories. Check both files and the returned digest before signing.
     The optional fields `max_groups`, `max_scopes` and `max_transfers` each default to
     `1`. Specify positive limits for the planned group and scope rosters, including
     the root, and the required transfer capacity. The directory records and receipt
     budget must fit within `max_group_records`. The sum of `max_directory_bytes`
     and `max_receipt_bytes` must fit within `max_group_bytes`. Set
     `max_receipt_count` to at most 65,536 so a snapshot can prove all hot receipts.
     Each voter also checks its local storage, snapshot and recovery limits.
   - The signed root roster becomes usable for Raft traffic only after the host
     binds its physical root group and verifies the durable bootstrap marker.
     A pending marker requires a current signature and the exact enrolled
     process. After commitment, the same host resolves peers exclusively from
     its local committed root directory. Reusing an already bound root authority
     on another startup fails, including after its physical group has stopped.
   - Ordinary `serve` expects an already admitted store and must not create one on
     error. The group ID must match a configured local placement, including on a
     remote-only host. Only a root host accepts `root-recover`, `fresh-root` or
     `resume-root`. Only a remote-only host accepts `fresh-target` or `resume-target`.
     Preserve the original directories and identities across a restart. The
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
   - To import an accepted Lance publication, include its complete history in
     one source page. Include the current and immutable catalog records,
     tenant ACL and membership, tenant session roster, original ordinary
     query admission, accepted head and reservation, write journal, task plan,
     partition records, issued tasks, verified request and winner frames,
     stage input, transfer, observed stage and seal. Preserve the original
     physical keys and delivery revision 1. The client checks linked identities,
     object versions and digests before signing. A missing dependency, pending
     transfer or mismatched task blocks import. MetaServer independently
     validates the signed import and native evidence. Importing historical
     evidence does not qualify a release or enroll a Worker.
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
   role. Task window reads and receipt resolution check the request deadline and
   live Coordinator lease again before returning a result, including an absence.
   A cancelled superseded dispatched attempt requires proven drain, preserves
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
production provisioning script against the verified release binary. On the actual
systemd host, run the following as root. Initialize the service account and parent
directories first; staging assigns the private voter inputs and writable state to
the same non-root account used by the unit, without widening file permissions.

```bash
systemd-sysusers "$PWD/deploy/bare-metal/pangrova-meta/pangrova-meta.sysusers"
systemd-tmpfiles --create "$PWD/deploy/bare-metal/pangrova-meta/pangrova-meta.tmpfiles"

# Example first installation of a root voter; use its issued bootstrap inputs.
python3 deploy/bare-metal/pangrova-meta/provision.py stage \
  --source-dir /path/to/root-voter-bundle --instance root --mode fresh-root \
  --group-hex 726f6f74 --process-hex 726f6f742d70726f632d30 \
  --host-root / --release-binary /path/to/verified/pangrova-meta/bin/meta-server \
  --operator-signer-sha256-hex <64-hex-public-key-sha256> \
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
partial host layout. After successful bootstrap, retain the installed layout and
change the environment to `META_MODE=serve` with an empty `META_EXTRA_ARGS` for
ordinary restarts. Do not stage over an existing voter or start `serve` on a new
empty store.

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

Pass the instance name and optionally a nonempty configuration directory.
The default directory is `/etc/pangrova-meta`. Instance names contain 1 to
32 lowercase ASCII letters, digits or hyphens and start and end with a
letter or digit. Extra arguments are rejected. Positive decimal settings
must have no leading zeros. Double quotes can enclose a value but cannot
escape embedded quotes, backslashes, dollar signs or backticks.

For a remote instance, `probe-ready.env` accepts only `META_PROBE_KIND=remote`
and `META_PROBE_TIMEOUT_MS`. Omit every root probe key, including empty
assignments. The server file supplies the config path, group and process.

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

The JSON result includes the applied term, node ID and index, the full
`group_membership` log ID and both timestamps as epoch seconds with separate
nanosecond fields. The applied log must cover the membership and requested directory
revision. The probe rejects an observation dated in the future, expired on receipt or
valid beyond the request deadline. A directory refusal carries a typed
`WorkerUnavailable.Reason` enum value; the probe maps `PERMISSION_DENIED`,
`STALE_ROUTE`, `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `NO_QUORUM` and `CAPACITY` to its
bounded failure classes. Check enrollment and the current route before changing
credentials.

The peer and user listeners share the same transport code. Each listener
enforces its own socket limit before TLS decoding. A verified certificate
identifies the caller for the service, which checks the relevant role,
scope and operation independently.

The private peer endpoint serves Raft replication, snapshot transfers, placement
reads and recovery. Each outbound recovery call resolves the current voter,
checks the target generation and certificate, then verifies the assignment
again before accepting the response. A change of placement or membership
invalidates that response. Connection setup and the reply share the same
operation deadline.

Remote-only hosts use the authenticated peer placement read:

```text
/usr/local/bin/meta-server probe-remote-ready <config.json> <group-id-hex> \
  <process-incarnation-hex> <timeout-ms>
```

Root discovery tries pinned seeds in configuration order, dividing the
remaining time among the remaining seeds. Each attempt is also capped by
`peer_rpc_ms`. A stalled connection cannot use the entire budget while
another seed remains. Concurrent lookups can share an in-progress TLS
handshake to the same seed. Each lookup keeps its own deadline. If the
caller opening the connection is cancelled, a waiting caller can open
a connection within its own remaining time. A failed dial is never cached.
The next lookup still checks the first seed even if a later seed has an
open connection. A certificate rejection or authenticated permission
denial terminates discovery immediately.

Remote hosts keep at most one reusable mTLS channel per configured root
seed for the lifetime of a client configuration. Active placement and
pending bootstrap reads may share the transport. Each read still checks
both certificate chains, sends a new request to the root and validates the
entire response against its own deadline. No permission or placement grant
is cached. A rejected peer certificate, explicit denial or invalid response
ends discovery. An interrupted request is never replayed on the same seed.
The host retires failed channels and closes idle channels after the shorter
of five seconds and the per-seed timeout. Replacing the client when
credentials, trust roots, process identity or configured seeds change
also discards its TLS sessions.

The Rust root host keeps separate mTLS connections for administrator and
voter calls to the configured backup provider. Each role can retain one
idle connection after a successful read. The idle limit is the shorter of
five seconds and the configured connect timeout. Each call checks the
provider enrollment and process, the pinned provider certificate and the
local client chain. Include the issuing CA for each local client chain in
`backup_provider.ca_pem` for the administrator and `tls.ca_pem` for the voter.
The Java provider uses its existing Meta
channel for fresh reverse authorization. Connection reuse does not cache
those decisions.

When verifying a root backup, the host reads up to 1 MiB at a time from
the selected immutable content version. The snapshot decoder consumes
record headers, keys and values from those ranges. Each range requires
fresh authorization. The host checks the physical byte count, digest
and complete snapshot before committing coverage. Shutdown allows an
in-flight verification to drain within the original deadline.

A failed or cancelled call discards its checked-out connection. A PUT or
retention extension also releases the connection after its single attempt.
The root records a valid original acknowledgement without another network
call. An unknown result never triggers a second mutation.

When reopening an existing non-root group, the host checks local placement
before opening storage, after opening it and after recovery. Each observation
uses the process incarnation, certificate and physical storage generation.
A colocated host reads its own root quorum. A remote host consults the
authenticated root directory. The two observations around the durable open
must agree on the complete descriptor and qualification witness, and the
applied root position cannot regress. The host also checks the recovered
membership against the current directory. Resolving a peer endpoint or
accepting an inbound Raft connection cannot authorize a local open.

During explicit target bootstrap, inbound and outbound Raft traffic use
only the current, independently verified pending witness. A separate root
query observes activation. After the host verifies the qualified placement,
local committed membership and bootstrap marker, it uses only current
qualified placement reads. An authorization error never switches the
request to the other role. Draining or failing the target closes both paths.

The probe resolves the qualified placement through a root quorum read, then
connects directly to the configured local peer listener over pinned mTLS.
`MetaPeerService.ReadLocalGroupReadiness` accepts the local peer identity only.
The running host independently checks the root placement and its local applied
state, membership and bootstrap marker in a single storage view. A stopped,
pending, draining or revoked host cannot satisfy the probe. The `applied_*`
fields refer to the root log. Compare `local_applied` with `bootstrap_committed`
and `group_membership` on the target log. A follower can report its own applied
position. This observation grants no authority for a business read.

Deploy the probe from the same release as the server. An older probe
can succeed based on the root directory alone. A current probe fails if
the target returns `UNIMPLEMENTED`. It never falls back to the directory
result. The probe limits both local request and response to 4 KiB. The
shared peer listener retains its separate pre-decode limit.

Operational liveness may observe only the local peer listener (for example a local TCP
check on port 9402). It must not require quorum and must not be used as readiness.
The Helm chart implements the same readiness commands and peer-listener liveness/startup
probes; see [Zero-PostgreSQL MetaServer on Kubernetes](meta-server-kubernetes.md).
Its `remote` host profile ships the exact non-root `group-id.hex`/peer-TLS secret
layout, `fresh-target`/`resume-target` signed-target bootstrap input layout and explicit
root-peer network allowlist, while keeping root and remote profiles in separate
releases.

Use the `pangrova-metastore/pangrova-metastore-server` workspace in the
source revision of your release. Its `Cargo.toml` declares the workspace
members. The operator input model in `crates/meta-server/src/config/input.rs`
defines the accepted fields.

### Inspect a running voter

The rate-limited `read_index_failure` event identifies the failed read
stage, voter, term, leader, quorum acknowledgement age and available log
positions. Compare the barrier with the applied index on the same voter.
Missing samples cannot establish availability.


After the process has installed its signal handlers, send `SIGUSR1` to the
specific voter PID. On Unix, use `kill -USR1 "$META_SERVER_PID"` after
verifying the PID against the running executable. Look for the
`host_metrics` JSON record on standard error. Keep the supervisor's log
reader running. A bounded queue coalesces outstanding samples and can drop
diagnostics under sustained backpressure. After serving stops the process
allows up to 250 ms to flush diagnostics.
Root maintenance and pending group activation report a continuing hold
once per error class. If the queue is full, the next scheduled check
can report the same hold once space becomes available.

- `group` reports the selected local group's node, role, term, leader,
  last log, local and cluster commit indexes, applied index, snapshot and
  purge index. A missing observation is null. A cluster commit can lead the
  local commit. Compare the latter to the applied index to spot an apply lag.
  On a leader, `quorum_ack_age_ms` measures elapsed milliseconds since the
  latest send timestamp acknowledged by a quorum. A single voter can keep
  its initial timestamp. On a follower, `leader_contact_age_ms` measures
  elapsed milliseconds since the last accepted contact from the current
  leader, even when the log entries conflicted. Neither age proves readiness.
- `group.activity` reports independent local OpenRaft counters for the
  selected group since its recorder was installed. Restarting resets them.
  The `leader_write_*` counters track proposals assigned log positions.
  The `storage_append_*` counters track appends submitted to storage, which
  may still fail. The `apply_batches_total` and `applied_entries_total`
  counters cover completed state machine apply calls. Batch counts measure
  calls and entry counts measure log entries. These include Raft activity
  beyond business writes. Verify a specific operation through its receipt.
  The `vote_requests_total` and `append_requests_total` counters count
  inbound requests including rejected ones. Vote counts exclude pre-vote
  requests. The `heartbeat_rounds_total`
  counter tracks rounds triggered by the leader, regardless of how many
  peers acknowledged them.
- `groups` reports the number of configured local owners, running owners,
  leaders and owners without a known leader. These fields come from local
  OpenRaft observations. Use the authenticated readiness probe to verify
  current authority.
- `peer` and `user` report connection limits, active and peak sockets,
  accepted sockets, accept errors, received and sent bytes, capacity wait
  counts and completed wait time in microseconds. These approximate counters
  start at process launch and include TLS traffic. They do not count
  successful operations. Remote-only hosts have no user listener.
- `diagnostics.queue_dropped_total` counts events and samples rejected
  by the process output queue since startup. `diagnostics.coalesced_samples_total`
  counts sample requests skipped while another sample was outstanding.
  These counters exclude OS signal coalescing and errors after enqueueing.

### Provision or refresh a non-root group

Use the current root administrator's private mTLS identity. Keep the
original binary intent until you have reconciled the operation and its
receipt. Construct it with `RootGroupIntent::canonical()` in `meta-protocol`.
It binds the operation ID, original administrator leaf digest and enrollment
revision, absolute deadline and either the signed bootstrap manifest or the
signed refresh with its group ID. Sign the manifest or refresh's
`canonical_bytes()` with the configured operator key outside the server.
The file differs from the signed bootstrap file passed to `fresh-target`.

```text
meta-server submit-root-group  <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <admin.pem> <admin.key> <original-intent.bin> <timeout-ms>
meta-server resolve-root-group <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <admin.pem> <admin.key> <original-intent.bin> <timeout-ms>
meta-server read-root-group    <https-endpoint> <tls-server-name> <server-leaf-sha256-hex> <ca.pem> <admin.pem> <admin.key> <original-intent.bin> <timeout-ms>
```

Each invocation makes one call to the selected endpoint. Give it 1 to
5,000 milliseconds including the handshake and receipt checks. Submission
also requires an open signature window and an unexpired original deadline.
Only the internal all-voter collector can activate the group.

- A successful submission and its exact resolution print the same lowercase
  hexadecimal receipt. Decode the bytes with `RootGroupReceipt::decode` and
  a 512-byte payload limit. If submission or delivery of its output is
  uncertain, use `resolve-root-group` with the unchanged file and an
  independent timeout. Keep the original identity and route. A missing
  result at a particular applied position does not rule out a later commit.
  Never automatically repeat a mutation.
- `read-root-group` selects the group and root route from the file. Its JSON
  reports `group_id`, `applied_index` and `state` (`absent`, `pending` or
  `qualified`). For an existing group, verify `manifest_sha256` and the
  `created_term`, `created_node` and `created_index` against the original
  provisioning receipt before starting voters. Current status cannot
  establish the outcome of a particular operation.
- A pending group also reports `authorization_sha256`, `expires_at_epoch_second`
  and `expires_at_nano`. Expired authorization leaves the group pending.
  Refresh against that authorization, the same original manifest and creation
  position, and the current root route, membership and descriptor. Use a
  separately signed later expiry. A refresh preserves the original group
  and requires its own operation ID and receipt.

### Recovery command deadlines

During shutdown the host closes background task registration and waits for
the original task owners within the existing stop deadline. New tasks and a
second drain cannot claim completion on behalf of running tasks. An expired
stop deadline leaves the shutdown outcome unconfirmed.

Archive verification still proves every hot operation absent from its selected
archive. A committed empty tree has an explicit local Merkle proof. It needs
no provider reads. The verifier checks the scope before and after the scan
and again before publishing the selector. For a nonempty archive, it also
checks the current grant for each provider path. Missing pages and revoked
authorization prevent publication.

`root-recover` holds an in-progress recovery task through the shutdown window so
that the host can finish its outstanding provider acknowledgements. Wait for the
committed recovery release before proceeding. For emergency administrator
recovery, `submit-root-emergency` uses the earlier of the signed intent expiry
and the local timeout of 1 to 5,000 milliseconds. The same budget covers connection,
submission and receipt validation. If the outcome is unknown, use
`resolve-root-emergency` with the exact original signed intent and a fresh
read timeout. This lookup remains possible after the original intent expires.
Do not automatically resubmit the mutation.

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
- **Live WAL custody.** Before admitting a write, the group checks the newest
  regular RocksDB WAL. A missing file, a lower log number, a shorter previously
  observed prefix of the same log or a changed Unix file identity at the same
  number quarantines the group. A new log after rotation can be empty.
  This check compares pre-write observations. It cannot detect every loss
  between samples, including a truncation back to the last sampled length.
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
  `runtime_error`). A failed startup never emits `listener_ready`. Unexpected
  termination of a listener, recovery maintenance task or group activation task
  triggers `runtime_failed`. Inspect the event for the failing task. The process
  rejects new business requests, drains within the configured shutdown window and
  exits with an error.

### Verify each voter after a restart

The bare-metal qualification runner records minority writes separately
from acknowledged writes. After quorum returns it resolves each uncertain
operation by its original ID and bytes. A late commit must match the
original intent. The runner then terminates every voter abruptly and uses
ordinary `serve` to reopen the same directories. It verifies the receipts
over mTLS and inspects each stopped replica's active generation, including
actor records, process indexes and receipts.

The default post-restart read phase lasts one second. To observe a longer
interval, use `--voter-soak-seconds` on the S36 qualification runner or
select `--three-voter-soak-seconds` and `--five-voter-soak-seconds`
separately. Durations range from 1 to 604800 seconds per topology. Compare
the actual duration, acknowledged operations, latency percentiles, peak
resident memory and disk usage across replicas. Record the physical host
layout separately. A local process run cannot establish failure-domain
independence.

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
