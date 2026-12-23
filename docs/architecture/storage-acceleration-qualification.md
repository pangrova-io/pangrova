---
title: "Storage Acceleration Qualification"
description: "Original authorization, exact byte range caching, and optional accelerator qualification boundaries"
---

# Storage acceleration: original authorization and exact range qualification

For the existing metadata and native caches, see [Caching Target Architecture](caching.md).

## Decision and ownership

The architecture separates a trusted data/authorization owner from a
replaceable byte store. Storage acceleration is not a new Connector,
metastore, Dataset authority or training-framework integration. A cache must
never decide who may read an object or which source version is current.

The first exact path available for a local reference backend is retained
external **Dataset media**, within the original Coordinator
`DatasetExternalMediaProofs` / `DatasetMediaRangeCache` owner. It already
validates the complete Dataset and member window, acquires a fresh signed
`FileSpaceAccessService.stageRetentionWindow` grant, checks the original
Stage/profile, and rechecks Dataset and Stage authority after retrieving
bytes. Its in-process cache has a 4 MiB total budget, 512 KiB per tenant
(including entry accounting), 64 KiB maximum window and 30-second TTL.
The exact cache key includes the original tenant, principal, Dataset
manifest, media root, Stage/profile revision, member ID, immutable object
revision, whole-object challenge and window.

The reference local backing is package-private and injected only for
qualification. The default remains the existing in-memory backend. There
is no new public endpoint, signing trust root, production configuration,
credential, object deletion authority, PostgreSQL table, or second
authorization owner. The same trusted key/index and independently observed
window digest remain in Coordinator memory and are never recovered from disk.

A store is admitted only after an authenticated original Worker returns
`JoinedWindow` and its exact bytes have been verified. Write into a private
new local directory with an owned temporary file, fsync, verify the entire
admitted interval, then atomically expose the backing handle. A warm lookup
still uses the existing fresh authority/grant path, checks the original
shorter signed Worker IO deadline using the same original clock before
return and before indexing a completed backing store, and compares the
independent in-memory digest and original challenge/range. Underlying
bytes, file lengths or storage metadata cannot replace that proof. Failed
or corrupted backing reads evict and use the original exact Worker miss
path under its current authorization; a revoked request returns no new
handle or bytes. A failed removal disables further reference writes instead
of allowing uncontrolled accumulation. The directory's private permissions
and stable identity are checked; no unknown files are removed. Restart
creates a fresh private directory with a cold index; no orphaned replica is
implicitly trusted. Completed local eviction is not secure deletion and
cannot revoke bytes previously delivered to clients.

The reference backend assumes a trusted single process/local POSIX filesystem.
It is deliberately not enabled for a remote or shared mount: atomic rename,
private permissions, stable file identities, bounded I/O/deadlines, cleanup
and actual concurrency must be qualified first.

## Public API exclusions: no detached warm-read admission

| Path | Current trusted evidence | Cache consequence |
| --- | --- | --- |
| Ordinary FILE | `FileVersion` is an observed current object identity, not a grant; `FileClient.stat` uses the distinct head operation. `iter_verified_ranges` obtains a fresh read grant and exact conditional GET and checks an independently supplied range SHA-256. | Metadata or whole-object/ETag equality cannot authorize cached ranges; each independent read still fetches the exact original range. |
| Retained external media SDK | Manifest/root/member/intended extent and whole-object SHA; single and batch window responses include an exact window digest **with** the bytes. | No public metadata-only receipt that authorizes the exact local slice. Keep public request path; server cache may avoid the Worker fetch within the original authorization owner. |
| Retained Blob REST/Flight | Trusted response has Dataset/source manifest, size, NULL state and bytes, but no independent per-window cryptographic digest. | No detached Blob cache qualification; size or source identity does not prove arbitrary slice bytes. |
| SDK tenant/subject | Client session properties and bearer credentials are not an exported, independently verified subject/tenant/policy epoch/retention receipt. | Do not derive a shared local cache partition or receipt from user-supplied names, tokens, URLs or paths. |

An optional future detached cache must not turn a token into authority.
First consume an exact original authorized GET and independently record
the complete selected byte digest. An original server owner would have to
sign a canonical receipt that binds the deployment's trusted identity,
tenant and authenticated subject, current policy/credential/lease fence,
source and exact immutable object or Dataset/root/member revision, scope,
half-open range, byte count, verified slice digest, expiry and nonce.
The existing internal HMAC is **not** a publicly verifiable signature and
must never be exposed or repurposed as an SDK key. Do not activate this
contract before a verified signing identity and original receipt issuer exist.

On every future hit, the original authorized owner must independently
reauthorize under current tenant/subject/policy/hold/retention/lease and
verify the exact receipt plus a fresh challenge. If any proof is unavailable,
wrong scope/version/range/subject/epoch, retired, corrupt, expired, canceled
or revoked, refuse local delivery and follow the existing authorized
original route only when that route permits it. The receipt is not a
bearer access token, and no file/object identity is a permission grant.

## JuiceFS and Alluxio placement

JuiceFS CE may eventually host an explicitly configured controlled replica
behind the same byte-backend owner. It is not the original object authority
and its metadata filesystem is not Pangrova's Dataset/catalog metastore.
Only independently verified exact bytes may enter the replica. Shared
mount access, symlink/rename, atomic visibility, durability, remote I/O
and interruption and eviction failures, tenant isolation, source expiry
and restart require explicit production qualification; the local reference
above does not prove the behavior of JuiceFS.

Alluxio is a potential read-only storage-acceleration adapter below the
same original owner. The original versioned provider/Worker exact source
route remains the miss authority. An independently verified exact-range
capability must precede any warm use, and the adapter cannot substitute
current-version or unversioned bytes for the original selection. Do not
globally replace the S3 endpoint, redirect public clients or conflate
cache eviction with source object deletion. A provider lacking exact
object version, immutable retention or required identity semantics cannot
be admitted to that route.

## Qualification and performance boundaries

The exact B5 baseline was inspected at PR #207 commit `2d6c3536`:
`files.py` blob `10a8d9ea`, `dataset_external_media.py` `e0399a58`,
`dataset_blob.py` `9b4ff9bd`, `DatasetMediaRangeCache.java` `aec83ad9`,
`DatasetExternalMediaProofs.java` `632b37ed` and
`FileSpaceAccessService.java` `a5f2881f`. Qualification uses the original
SDK HTTP transport and existing Worker HTTP test fixture. The explicitly
isolated in-memory authority used by the reference test is **not**
the real PostgreSQL tenant authority test, which remains unchanged.

The focused tests exercise:

- cold/warm identical original range and bytes, fresh Stage and Dataset
  authorization and independently counted Worker requests;
- wrong tenant/principal/source revision/Stage scope/range, expiration,
  strict per-tenant and total eviction, corruption with same length,
  storage read/write/removal error, cold restart and canceled/late work, including a backing read/write crossing the original
  shorter signed grant deadline (no late data or late indexed replica);
- original FILE conditional GET with independent SHA, head permitted while
  read revoked, same-client and new-client denial, and changed version;
- original metadata still permitted while exact media window revoked,
  wrong window digest; Blob same manifest/size without independent digest.

The controlled loopback test demonstrates the mechanism: server cache
cold/warm Worker requests 1/0 for a three-byte covered interval; the SDK
public FILE baseline still performs two full 64 KiB exact reads (1/1
provider requests), and the media SDK still performs both HTTP window
requests (1/1). These are small reproducible mechanism checks, not
throughput or cross-node performance claims. No actual JuiceFS or Alluxio
cluster, real cloud object backend, full PostgreSQL/native deployment,
capacity tier, longevity or production failover has been exercised here.

Before production configuration, use the same exact pinned source,
authorized scope, client/provider/platform/version, concurrency, range
distribution, cache budget and hardware. Compare cold and warm identical
queries against the unaccelerated original path; report full authorized
success/failure/digest equivalence first, then provider requests/bytes,
end-to-end and first-byte latency p50/p95/p99, CPU, memory, copy count,
backing occupancy/evictions, fsync and network overhead. Test repeated
mixed-size/skewed workloads, hot working-set thrash, cancellation,
delayed/faulty storage, partial writes, cache key or data tampering,
identity/scope changes, permission revocation, provider overwrite,
Coordinator restart and 24/72-hour steady workloads before admitting a
production accelerator. Failure must not silently choose another source
version or bypass original authorization to achieve a performance number.

### Opt-in synthetic mount preflight (Linux)

The upstream [JuiceFS CE mount options](https://juicefs.com/docs/community/command_reference/)
and [cache behavior](https://juicefs.com/docs/community/guide/cache/) support
read-only serving, but writeback durability and blocked I/O are distinct
concerns. The upstream [Alluxio POSIX API](https://documentation.alluxio.io/os-en/api/posix-api)
and [S3 under-storage contract](https://documentation.alluxio.io/os-en/ufs/s3)
likewise distinguish cache/namespace behavior from authoritative source
semantics. For example, the Alluxio S3 mount has bucket-level ACL
limitations and a separately configured read-only option. None of these
provides Pangrova's authenticated exact-version range receipt by itself.

The separately authorized, **already mounted** read-only private synthetic
replica can be probed from the intended dedicated non-root process namespace.
Use a fresh disposable fixture volume (no application records or credentials);
the operator, not this script, prepares the directory and the known public
4 KiB fixture before exporting it read-only. The mount and fixture must
report the dedicated UID and no group/other permissions. The fixture's fixed
name is `pangrova-acceleration-preflight-v1.bin`, and its content is
`bytes(range(256)) * 16`, independent of provider metadata. No user
training data should be mounted for this check. Never seed into the original
application bucket or route its credentials through this preflight.

After an operator confirms the private test deployment and permits exactly
these two synthetic reads, run from the repository root:

```sh
timeout --kill-after=2s 20s python3 \
  pangrova-client/pangrova-client-python/acceptance/storage_acceleration_mount_preflight.py \
  --provider juicefs-ce --mount /absolute/private/synthetic-mount \
  --confirm-synthetic-read-only
# Use --provider alluxio for a dedicated Alluxio reference mount.
```

The probe deliberately demands an exact kernel read-only mount; a provider
application's internal read-only flag alone is insufficient. Older or
differently configured implementations may report a generic/writable FUSE
mount or require allow-other access. They remain outside this narrow
qualification; do not change the safety predicate to make a check pass.
No filesystem writes, mount/unmount, credentials, directory enumeration,
cache purge or source probes occur. The script verifies mount identity from
kernel mountinfo/fdinfo, private stat metadata, no symlink traversal, a
bounded exact fixture, and unchanged file/mount identity between two reads.
Generic FUSE type names are rejected instead of guessed. The current
supported type names are intentionally strict; verify the installed
provider release's actual mount type before extending them. Linux kernel
uninterruptible I/O can survive a process timeout; this command is only a
probe, not a guarantee of bounded live provider I/O. Treat a stalled probe
as a failed qualification and let the authorized deployment owner recover
the disposable mount.

The JSON result is a mount-only observation, not a production receipt.
It explicitly reports `production_qualified=false`. Initial/repeated
latency is not evidence of physical cold/warm cache state. Run the existing
`acceptance/multimodal_file_read_benchmark.py`,
`compare_multimodal_file_benchmarks.py` and
`multimodal_file_campaign.py` on the separately authorized original endpoint
for exact FILE receipt/reference measurements; these still traverse the
original authorization and current-version Worker. They cannot establish
a detached cache hit or replace the original server media-cache tests.
Do not use the mount observation to add a production-readable storage
route, even if the fixture matches. Genuine acceleration qualification
requires actual provider-specific immutable source identity, same-authority
exact readback and original server revocation/fault/restart tests described
above, in addition to stable workload measurements.
