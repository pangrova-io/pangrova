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

The Coordinator index now pins each immutable handle under its short
bookkeeping lock and reads, verifies the digest, stores and discards outside
that lock. A retiring handle is no longer eligible; a read crossing retirement
or the original TTL is a miss. The last pinned read owns disposal. Tenant and
total capacity stay charged until physical disposal succeeds, including
retired handles, in-flight store reservations and uncertain backing outcomes.
An unknown physical outcome cannot create a new eligible entry or silently
release its capacity. This conservative in-process accounting may reduce
available cache capacity after a backing failure.

A new store reserves the exact window with its accounting overhead in the
same index before any backing write. Same-key in-flight duplicates do not wait
or issue a second store; a competing completed replica with the same verified
digest can also be reused. A different eligible window is never substituted.
The reservation TTL starts before backing I/O, not after it. Index publication
requires the original current authority and still-live grant and TTL; an
expired replica is discarded, and the caller receives only the original
verified source result under the current original authority. Eviction makes
only bounded attempts: a pending, retired or physically unresolved replica
may prevent new admission rather than overcommit capacity.

These are per-process cache invariants, not a distributed lease, persistent
quarantine ledger, physical heap bound or remote provider timeout guarantee.
The local reference backend still serializes its own filesystem operations.
Concurrent backing implementations must independently guarantee immutable
handles and safe lifecycle, bounded interruption and verified disposal. A
process restart does not prove physical cleanup at a remote mount; no shared
replica or persistent cached authority is re-admitted by this change.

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

### Controlled preseeded read-only replicas

The package-private `ReadOnlyReplicaMediaRangeBackend` implements the existing
`DatasetMediaRangeCache.Backend` contract. The default remains in-memory. An explicit deployment can configure
`coordinator.training-dataset.media-cache.mode` as `JUICEFS` or `ALLUXIO`
and `coordinator.training-dataset.media-cache.private-root` as the absolute
normalized private replica root. The existing JVM qualification switch
`pangrova.dataset.external-stage-media-qualification` must already be enabled
and the original authenticated tenant-aware durable query owner available.
Invalid settings, missing owner or unqualified mount fail startup instead of
silently changing modes. The JuiceFS and Alluxio profiles require a declared kernel read-only FUSE filesystem type and
private, stable POSIX directory/file identities. A generic or writable mount
is not accepted. The local reference profile exists for ordinary fixture
tests, not for qualification of either provider.

A separate authorized deployment may prepare a private disposable replica
containing a file named `<verified-window-sha256>.bytes` for an exact interval
of at most 64 KiB. The complete file must be exactly that independently known
interval. The owning Coordinator first obtains the original Worker
`JoinedWindow`; the replica may then enroll a non-owning handle only if the
original independently verified window digest matches its complete content.
Every later read checks the same bounded extent, mount/path identity and
independent digest. The original Dataset/Stage grant, authority, deadline,
cache key, TTL, accounting, pin and drain remain unchanged. The replica
never authorizes an object, accepts a new version or reuses a prior
Coordinator index. Restart is cold. Absent, corrupt or changed bytes are
a miss; only the original current authorized Worker route can supply them.

The implementation never writes, unlinks, purges, remounts or writes back to
a source or replica. Discard only releases its enrolled non-owning handle.
The existing per-process cache budget limits eligible handle/window charges,
not the independently preseeded volume's physical capacity. That volume and
its lifecycle remain the explicitly authorized deployment owner's
responsibility. No automatic population, shared cross-Coordinator cache
authority or detached SDK read is introduced.

The local contract and original Worker route test exercise this same byte
backend. They are not real JuiceFS/Alluxio, distributed cache, production
credential or uninterruptible-I/O evidence. A separately qualified deployment
must still run the strict mount preflight, original exact source/permission
tests, provider-specific bounded failure and replacement/restart cases,
independent origin-traffic comparisons and long-run capacity/drain checks.
Do not enable a live remote mount merely because the local test passes.

### SDK read-only mount replicas and authorized read hooks

The Python SDK exposes the same read-only replica boundary as optional
`pangrova.integrations.cache` providers for authorized FILE and Blob windows.
`create_cache("JUICEFS")` and `create_cache("ALLUXIO")` remain unavailable
unless the deployment injects a verified
`pangrova.integrations.cache.MountQualification` (exact provider, pinned
provider version, canonical private mount, kernel read-only flag, filesystem
type and mount id) and a live `pangrova.integrations.cache.MountProbe`.
Replica entries are pre-seeded externally by `ExactFileIdentity.cache_key`.
Every replica read re-observes the mount, rejects symlinks and unstable or
non-private POSIX identities, and verifies bounded exact length and SHA-256
using only `O_RDONLY` opens. It never creates, writes, repairs or removes
mount content. Any mount mismatch, unmount or tamper falls back to the
original authorized loader.

An explicit `pangrova.integrations.cache.VerifiedMediaRead` hook binds a cache
provider to caller-owned exact identity coordinates (tenant, store
incarnation, schema, ACL generation and retention generation) and a per-read
authorization check. Misses, cache hits and every verified handle read
recheck that authorization; a stale ACL generation uses a distinct exact key
and is refused by the authorization check, never served from an obsolete
entry. The hook is opt-in for `FileClient.iter_verified_ranges`, retained Blob
REST/Flight windows and retained external media windows; calling the read APIs
without it keeps the original NONE/authorization unchanged.

The local unit tests use temporary directories with a simulated mount
qualification and probe. They do not exercise real JuiceFS CE or Alluxio
FUSE mounts, kernel mountinfo probes, Kubernetes deployments, provider
metrics, cold/warm performance or cross-host behavior; those remain external
validation. Enterprise JuiceFS import, Alluxio DORA/shared caches and
server-side SPI decorators are not implemented.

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

The unchanged default reads the whole known fixture twice. Append
`--probe exact-range` only to this same approved command to issue two
fixed non-aligned positional reads, offset 251 and length 1,031 bytes.
Short reads must advance within that exact window; truncation, unexpected
bytes, changed file identity or mount mismatch fails. The report separates
the declared fixture SHA-256 from the independently checked window digest,
position, length and two observed times. Reading this window neither
verifies the rest of the fixture nor proves original provider immutable
versions, a cache hit, production throughput, cross-tenant permission,
failure recovery, or production activation. No new paths, write access or
mount setup are admitted.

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
original authorization and current-version Worker. Receipts now carry
provider/placement labels, fresh pre/post authorized source-version digest
observations and cold-fill timing, and the comparator can require a matched
provider `NONE` baseline against one configured provider receipt while failing
closed on mismatch. The harness executes only `NONE` and the SDK's loopback
`LOCAL` reference provider; `JUICEFS` and `ALLUXIO` fail closed until a
qualified backend adapter is supplied, and no receipt can establish a detached
remote cache hit or replace the original server media-cache tests. Do not use
the mount observation to add a production-readable storage route, even if the
fixture matches. Genuine acceleration qualification requires actual
provider-specific immutable source identity, same-authority exact readback and
original server revocation/fault/restart tests described above, in addition to
stable workload measurements.

### Provider-level diagnostic protocol (not an activation gate)

Use provider metrics to explain where already-authorized reads were served,
not to decide which bytes can be returned. The existing mount preflight's
4 KiB fixed synthetic fixture is not a block-boundary benchmark. The
following separate experiment requires a disposable, independently approved
test namespace and original authenticated immutable-object read owner, plus
the provider observer permissions. If either exact authorization/version
or verified source bytes are unavailable, stop; do not use a FUSE path or
current-key proxy as an alternate source.

**Independent workload and controls.** Establish the actual configured
provider block size `B` and relevant physical boundary in the controlled
fixture inventory; for JuiceFS a file-offset boundary is not automatically
an underlying storage-object boundary after compaction or writes. Use a
new immutable deterministic high-entropy synthetic file with at least
`3*B+W` bytes. Choose even `W <= min(64 KiB, B/2)`, and compare the
equal-length half-open windows `[W, 2*W)` (wholly within a block) and
`[B-W/2, B+W/2)` (crossing the known boundary). Validate the two layouts
against the actual provider mapping, or label the experiment
"logical-boundary only". Expected hashes are generated independently
from the exact synthetic source, not from mount data. Do not repeat the
same range across differently sized objects and call them equal.

For each layout, independently matched cohorts should retain the exact
same authorized tenant, subject, original source version, receipt/object
and selected range, SHA-256, window size, concurrency, hardware class,
server/SDK/provider build, cache and I/O configuration. Only placement
and cache state deliberately vary. Keep the independent manifest and use
the normal receipt verification as in the original FILE campaign, plus
actual original-owner request/byte observations for media, when eligible.

| Cohort | Controlled placement and observation |
| --- | --- |
| Unaccelerated | Original versioned Worker/provider route without optional accelerator; independently observed original-owner authorizations and lower-store GETs. |
| Isolated initial | New dedicated cache instance and private mount/client namespace with the same object version, verified absence of prior reads or prewarm. No global eviction. |
| Same-client repeat | Repeat identical ordered windows on the same client and same instance after the settlement window; distinguish kernel cache from provider cache. |
| Fresh-host repeat | Same exact immutable source and controlled accelerator worker/cache pool, new client on another equivalent host; verify client-local cache was not preseeded. If a shared pool is not available, identify whether this is an independent local-cache cold run instead. |

Use separate disposable instances for initially observing each range layout
so one layout cannot warm the other. Retain the same build and workload
in all phases, randomize or ABBA-order independent trials, and keep prior
measured caches intact. No host-wide page-cache drop, shared cache purge,
provider object deletion, or destructive cache reset. Record explicit
observation bounds and count failures; incomplete instrumentation or
contaminating concurrent traffic makes the affected cohort unqualified.

**Metric semantics.** In [JuiceFS troubleshooting guidance](https://juicefs.com/docs/community/fault_diagnosis_and_analysis/)
and [metric reference](https://juicefs.com/docs/community/reference/p8s_metrics/),
kernel page-cache reads do not show up as client block-cache read traffic.
Collect the per-instance/volume FUSE read observations, block-cache hits,
misses and bytes (notably `juicefs_blockcache_hit_bytes` and
`juicefs_blockcache_miss_bytes`), and lower-store request histogram count
and data byte counter for `method=GET` (use the installed release's
exposed names and units, e.g.
`juicefs_object_request_durations_histogram_seconds_count` and
`juicefs_object_request_data_bytes`). Include request errors, expiry and
eviction. Absence of a block-cache hit delta is not proof of a miss or
absence of any local cache activity. Read amplification from prefetch
may exceed the selected byte count, particularly on boundary-crossing
windows; see [JuiceFS cache behavior](https://juicefs.com/docs/community/guide/cache/).
The lower-store block objects may differ from the authoritative original
Pangrova object key. Measure those separately from the original
exact-version Worker/provider requests; do not add counters from
different layers or equate internal block identities with source versions.

In [Alluxio's metrics list](https://documentation.alluxio.io/os-en/reference/metrics-list),
`Cluster.BytesReadLocal` describes short-circuit client reads,
`Cluster.BytesReadRemote` client reads through network RPC, while
`Cluster.BytesReadUfsAll` and `Cluster.BytesReadPerUfs` describe lower
storage traffic. Remote reads can be fulfilled from a worker or its UFS;
they are not themselves UFS misses. Capture local/domain/direct counters
when supported, plus UFS GET bytes, request counts and errors from the
independent lower-storage observer. Cluster metrics are heartbeat-aggregated:
isolate the test volume, clients and workers or use scoped per-process
observations; do not infer a single workload from unrelated cluster totals.
Avoid double-counting per-UFS and all-UFS aggregates. The
[Alluxio architecture](https://documentation.alluxio.io/os-en/overview-1/architecture)
is an acceleration layer, not independent authoritative persistence.

**Measurement procedures and evidence.** Capture cumulative counter
samples before original authorized reads, at application completion and
after a bounded background-fill/metrics settlement period. Predeclare
sampling interval, maximum elapsed settlement time (for example at most
30 seconds with two consecutive stable, heartbeat-complete samples), metric
sources, process/host IDs, observed timestamps, and allowable background
noise before testing. Observe asynchronous fills and request errors; a
stable sample shorter than a configured provider heartbeat is insufficient.
If pending operations or unaccounted deltas remain when the bound expires,
mark the attribution unresolved rather than hiding delayed misses. Never
silently extend the budget until a favorable result is obtained. Any
counter reset/decrease, instance rollover, missing/ambiguous origin log,
unit mismatch, unknown metric label, or concurrent unrelated work rejects
the attribution for that trial.

Obtain read-only independent lower-store logs/audit counters over the same
bounded interval and exact dedicated fixture scope (GET, response bytes,
status and retry, not credentials or body); reconcile with provider
low-level counters and count metadata requests separately. In addition,
record original Pangrova authorization/receipt, original exact
version/interval/hash, and Worker request/byte evidence. Counter deltas
characterize observed bytes only when scopes and units match. Calculate
`lower_store_GET_response_bytes / verified_logical_bytes` and
`lower_store_GET_requests / verified_range_count` separately for both
layouts. Use verified completed samples only for throughput and report
failed/canceled operations and their origin costs separately. Compare
p50/p95/p99 and origin traffic under the same configuration; do not claim
a cache hit percentage from client RPC metrics or elapsed time alone.

A warm cohort with bytes matching but failed current authorization,
changed provider version, missing independent origin evidence, or
unsettled fill cannot qualify. Revoke authorization mid-read and mid-store
while the old grant is still live in the original server test; future
authorized restoration must re-enter the original owner and never
release stale cached bytes. Repeat with corrupted same-length replica,
changed version, deadlines, restart and fault recovery. This need not
expose or remove actual business data. No production mode is enabled by
this diagnostic report; real provider, scale and long-run qualification
and the original authorization owner remain required.

A slow external backing miss rechecks the same original grant and current
Stage/Dataset authority before the original Worker fetch; a cold/no-I/O miss
does not add redundant authority checks. Final authorization remains mandatory.

The local reference backend also binds each owned private pathname to its
original stable file identity. A missing or replaced inode is an unknown
physical outcome: refuse the cache read or deletion rather than removing
an unrelated file, disable further fills, and keep any unresolved charge.
This is the original private single-process filesystem profile, not a
guarantee against a concurrent same-UID adversary or a remote filesystem.
