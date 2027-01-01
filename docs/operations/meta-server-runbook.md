---
title: "MetaServer operations runbook"
description: "Day-2 procedures for zero-PostgreSQL Rust MetaServer release, start, drain, recovery, and incident handling"
---

# MetaServer operations runbook

This runbook covers the standalone Rust `meta-server` metadata authority. It assumes
the release artifact and host layout described in
[Rust MetaServer on bare metal](../deployment/meta-server-bare-metal.md), the
signed artifact workflow in
[MetaServer release verification](../deployment/meta-server-release.md), and the
zero-PostgreSQL Kubernetes chart in
[Zero-PostgreSQL MetaServer on Kubernetes](../deployment/meta-server-kubernetes.md).

**Status:** Procedures and validation commands are implemented for the candidate
zero-PostgreSQL MetaServer deployment. Production cutover and replacement of the
existing Java Coordinator/Worker metadata authority remain a separately authorized
gate; do not start a second write authority alongside PostgreSQL.

## Daily health checks

Use genuine application readiness, never a PID or open port alone:

```bash
sh deploy/bare-metal/pangrova-meta/probe-ready.sh <instance>
```

- For root hosts the wrapper executes `meta-server probe-ready` with the issued
  read-only certificate over pinned mTLS `RootDirectoryReadService.ResolveScopeRoute`.
- For remote placement hosts it executes `meta-server probe-remote-ready <config.json>
  <group-id-hex> <process-incarnation-hex> <timeout-ms>` and succeeds only for a
  qualified active placement.
- Confirm `cluster_hex`, `group_hex`, `scope_id_hex`, epochs and directory revision in
  `probe-ready.env` still match the current committed route; a stale route fails
  closed.
- Liveness monitoring should check only the local peer listener/process. A quorum
  outage makes readiness fail; it must not trigger kubelet/systemd restart storms or
  automatic membership changes.

Structured lifecycle events on stderr are bounded JSON records with `event`,
`component`, `version`, `mode`, `group_id_hex` and `result`:
`startup_begin`, `listener_ready`, `bootstrap_ready`, `shutdown_begin`,
`shutdown_complete`, `startup_failed` and `runtime_failed` (with `error_class`).
`runtime_failed` reports an unexpected listener, recovery-maintenance or group
activation task exit; inspect the failing task, then drain and restart rather than
continuing with a partially active host. Do not log or paste private keys or
certificate key material into incident notes.

## Validate configuration before every change

```bash
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py config \
  --config /etc/pangrova-meta/<instance>/config.json --expect-authority root --check-files
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py env \
  --env /etc/pangrova-meta/<instance>/meta-server.env --expect-authority root
python3 deploy/bare-metal/pangrova-meta/validate-deployment.py unit \
  --unit /etc/systemd/system/pangrova-meta@.service
```

Validation fails closed for unknown fields, legacy PostgreSQL/ZooKeeper/etcd/JDBC or
recovery-daemon keys or service URIs, missing or non-owner-only private keys, PEM
mismatches, non-canonical/outside-instance paths, wrong storage root, missing bootstrap
or readiness inputs and mode/profile mismatches. Never "work around" a rejection by
adding a fallback backend or editing the schema; correct the issued configuration.

## Release upgrade and key rotation

1. Build or obtain the exact-SHA release archive for the target architecture from the
   integrated release commit; verify its detached Ed25519 signature against the
   independently distributed `allowed_signers` file with `verify-meta-release.py`.
2. Record archive digest, binary SHA-256, source commit and signer identity in the
   change record. Keep the previous verified artifact available for rollback of the
   executable only when the durable data format is compatible.
3. Stage the new binary and templates with `provision.py stage` into a clean host root
   or follow the chart's immutable image digest update. The binary path remains
   `/usr/local/bin/meta-server`.
4. Rotate release signing keys by adding the new public key line to
   `allowed_signers`, signing new releases with the new identity, verifying with the
   new identity, and removing the retired public key only after the retention window.
   Never commit or place private signing keys on MetaServer voters.
5. Restart through the authorized lifecycle. Do not change `META_MODE`, group id,
   process incarnation, membership or bootstrap inputs unless that exact transition is
   the approved operation.

## Graceful stop, restart, and drain

- Send `SIGTERM` once to the `meta-server` process or run
  `systemctl stop pangrova-meta@<instance>.service` /
  `kubectl delete pod` with the configured grace period. The binary emits
  `shutdown_begin`, drains requests/storage owners within `host.shutdown_ms`, emits
  `shutdown_complete`, and exits. The systemd unit uses `KillSignal=SIGTERM`,
  `KillMode=mixed`, `TimeoutStopSec=180`; Kubernetes sets
  `terminationGracePeriodSeconds` above the configured shutdown bound.
- Do not use `SIGKILL`, delete PVCs, scale voter sets or start a new mode
  automatically after a failed admission. A crash is not evidence that a fresh
  bootstrap is allowed; ordinary restart of an already admitted voter uses `serve`
  with the exact original storage and process identity.
- An interrupted fresh/resume initialization is resumed only with the original
  `resume-root`/`resume-target` inputs, never by inventing new identities or
  re-signing over an existing durable marker.

## Quorum loss, rejoin, and failover

- With 3 voters, two losses stop quorum; with 5 voters, three losses stop quorum.
  Remaining minority voters fail readiness closed and must not return successful
  current results. Do not lower quorum thresholds or promote a lone copy.
- Rejoin a stopped existing member by restoring its original durable storage and
  starting ordinary `serve` with its original certificate, process identity and config.
  Verify committed receipts and applied revisions converge after rejoin; never repeat
  a mutation merely to manufacture evidence that the original result survived.
- Leader loss is handled by Raft election among the remaining quorum. Record voter
  identities, starting/ending applied revisions and the exact operation/receipt IDs.
- A pending non-root target group is activated only by the root host's authenticated
  all-voter witness collector after the signed root group manifest and original target
  bootstrap commit; pending targets keep readiness closed until activation.

## Non-root group provisioning and status

Root-group administration uses the selected root endpoint and the current root
administrator certificate through `meta-server submit-root-group`,
`resolve-root-group` and `read-root-group`. These modes take the unchanged canonical
`RootGroupIntent` file; exact arguments and intent construction are documented in
[Provision or refresh a non-root group](../deployment/meta-server-bare-metal.md#provision-or-refresh-a-non-root-group).
`read-root-group` reports current `absent`, `pending` or `qualified` state and never
proves the outcome of a particular operation. If submission or receipt delivery is
uncertain, call `resolve-root-group` with the original intent bytes and a fresh status
timeout; never resubmit under a new operation ID.

## Storage exhaustion, stalled I/O and clock alerts

- On `capacity_exhausted` or filesystem ENOSPC/EFBIG, stop new writes, restore or
  extend the bounded volume, restart the quarantined process, then resolve the
  original operation with its exact original bytes/operation ID. An error, timeout or
  cancellation does not prove the mutation was absent.
- On stalled/slow storage, requests fail by deadline rather than extending leases.
  Never retry with a new operation ID; resolve the original operation ID first.
- On wall-clock regression (`ClockRegressed` / unavailable), restore the approved time
  source. A restarted process whose clock is behind persisted scope floors fails
  closed; do not roll the clock back to regain liveness.

## Release and deployment qualification checks

For the current exact worktree commit, the single-host qualification runner exercises
packaging, signing, verification, host layout staging and compiled OS-process gates:

```bash
python3 .pangrova/metastore-v17/qualification/s36/run-s36-qualification.py \
  --evidence-out /tmp/s36-qualification.json
```

Record its source commit, binary/archive digest, commands, timings, test counts and
measured RSS/disk. Run focused repository checks when changing release or deployment
assets:

```bash
python3 -B -m unittest discover -s .pangrova/scripts/tests -p 'test_meta_release.py' -v
python3 -B -m unittest discover -s .pangrova/scripts/tests -p 'test_meta_deployment.py' -v
HELM_BINARY=helm python3 deploy/helm/pangrova-meta/tests/test_render.py
```

Report unrun or blocked gates honestly. Single-host process evidence is not
cross-physical-host HA, long-run soak, cloud/provider qualification or production
cutover approval.
