# Qualifying a fresh managed-native S3 allocation

The fresh qualification stages are for a **new, independently provisioned** allocation. It does not
sign a release, enroll a process, initialize a bucket, change IAM, repair an
existing allocation, or grant a SQL write. Formal qualification applies only
to fresh AWS allocations. The isolated MinIO procedure below supplies local
development evidence.

Use the packaged coordinator classpath and its own release artifact. Invoke one
stage at a time, explicitly, using the configuration for the indicated actor:

```sh
java -cp "$COORDINATOR_CLASSPATH" org.pangrova.server.coordinator.bootstrap.NativeFreshQualificationMain \
  --config "$ABSOLUTE_ROLE_YAML" --native-fresh-request "$ABSOLUTE_REQUEST_JSON"
```

| Stage | Acting process | Required previous result |
|---|---|---|
| `RESERVE` | Already enrolled administrator | Original dual-signed policy and origin artifacts |
| `WITNESS_PHYSICAL` | Separately enrolled observer | `reservedAt` from this original reservation |
| `WITNESS_ALLOCATION` | Same original observer | Same `reservedAt` plus `physicalAt` returned by the previous stage |
| `INSTALL` | Original administrator | The exact fresh allocation must already have both committed witnesses |

The output `<STEP> revision=<n>` refers only to this stage. Keep all four outputs
with the source, exact pre-provisioned object versions, and role deployment
evidence. Never interpret a missing/uncertain result, a newer key version, or an
observation on a different allocation as success. Preserve the original request
and deadline for resolution; do not create a new reservation to retry an unknown
outcome. Installing the policy still does not publish any table or make an SDK
write test pass.

For the native S3 proof writer/reader and independently provisioned observer
data routes, set `route-mode: aws-regional` **inside each selected storage
prefix**, declare the actual AWS region and 12-digit expected bucket owner,
and omit `endpoint`. This selects the native AWS SDK route; an explicit endpoint
(including a local S3-compatible endpoint), anonymous credentials or an assumed
bucket policy is not evidence of a qualified AWS allocation. The current policy,
original versions and independent role checks still apply. Other private Meta
roles retain their existing explicit HTTPS endpoint requirement.

## Isolated MinIO development runs

Build a separate local MetaServer from `pangrova-metastore/pangrova-metastore-server`
using `cargo build --locked -p meta-server --features minio-qualification`.
Keep its binary separate from the default server. Only this opt-in debug
build accepts a MinIO owner roster, including during snapshot restore.
Default builds and release builds reject it. Use a fresh test root and
independently enrolled roles for each run. Never transfer test state into
an AWS deployment.

MinIO uses owner roster tag 2, a separate provider commitment, and
`minio:user:` identities. The ordinary AWS encoding remains tag 1.
Both the proof and data routes in a roster must belong to the same domain.
The test storage route uses `route-mode: minio-qualification`, a loopback
HTTPS endpoint with an explicit port, and path-style addressing. Omit
AWS owner and encryption assertions. The observer still has to reconcile
actual role policies, immutable versions, exact content and incomplete uploads.
The original catalog deployment, independent signatures, receipt lookup
and commit conditions remain mandatory. This run provides development
evidence only. Use the AWS process below for formal qualification.

Use a dedicated MinIO instance in `us-east-1` with a trusted TLS certificate
for `127.0.0.1` or `localhost`. Keep administrator credentials in the fixture
provisioner. Provision two distinct versioned buckets with no other user or
group entitled to either namespace. Use `MinioQualificationGrants.policies`
to install the following individual IAM users, each bound only to the policy
of the same name. The roster carries public names prefixed by `minio:user:`.

| IAM user | Access |
|---|---|
| `pvnativeproofwrite` | Read and upload in the proof bucket under `native-proof/` |
| `pvnativeproofread` | Read proof objects and their versions |
| `pvnativeadminread` | Read proof objects and their versions for the enrolled administrator |
| `pvnativedatawrite` | Read and upload in the data bucket under `warehouse/` |
| `pvnativedataread` | Read data objects and their versions |
| `pvnativeobserve` | Read both roots, list versions and pending uploads, inspect bucket controls and read IAM bindings and policies |

For local Shuffle, the data reader lists all versions under `warehouse/`
before the first write. After publication it reads each authorized Iceberg
metadata object by key and immutable version. It checks the length and SHA-256
against the retained receipt and reselects the same table head before the
original authorization expires.

The provisioner computes `MinioQualificationGrants.guard(proofBucket,
dataBucket, proof)` separately for each root before signing. The observer
uses its own long-term credentials. It reads all six user bindings and
their installed policies using signed MinIO `user-info` and
`info-canned-policy` requests before and after checking each root.
Only the observer may use `admin:GetUser` and `admin:GetPolicy` in this
roster. None of these six users may change IAM or bucket configuration.
Anonymous bucket policies, lifecycle configurations, replication, group
grants and session credentials invalidate this check. The proof prefix must
contain exactly the five signed versions. The data prefix must be empty.
Both prefixes must be free of delete markers and incomplete uploads.
The observer checks these named policies and objects. The provisioner
remains responsible for excluding any other identities from the buckets.

## Independent process fixtures on AWS

The single-table remote Shuffle and materialization fixtures accept separate
role configuration files via `-Dpangrova.e2e.iceberg.native-proof-reader-config`
and `-Dpangrova.e2e.iceberg.native-proof-writer-config`. Keep both files
outside the source tree. The reader supplies `meta.native-proof-reader.storage`.
The writer supplies `meta.native-proof-writer.storage`, sets
`meta.native-slot-peer.role` to `writer`, and points
`meta.native-slot-peer.observer-url` at the enrolled observer's HTTPS endpoint
on its explicit private port at `/v1/task/managed-native-slot/verify`.
Use separate credentials for the same signed proof archive. Only the
issuing Coordinator receives the writer configuration.

These inputs configure the archive roles. The observer must run independently
with its own identity and access to the signed data allocation. The fixture's
local stage bucket cannot serve as that allocation. Confirm the catalog data
root, issuer identity, observer trust and signed receipts before treating a
process run as qualification evidence.

## Request and role inputs

The input is a strict JSON object (maximum 16 KiB, no extra/repeated fields):

| Field | Value |
|---|---|
| `version`, `step`, `deadline` | `1`, a stage from the table, and an absolute UTC instant at microsecond precision |
| `localCertificateSha256` | Current mTLS leaf on this process (distinct from the administrator for observer stages) |
| `administratorCertificateSha256`, `administratorEnrollmentRevision` | Exact original enrollment, not the observer's identity |
| `policySha256`, `exclusiveNamespaceSha256` | Digests of the originally qualified policy and exclusive allocation |
| `policy`, `origin` | Each contains **all** of `file`, `scope`, `key`, `version`, `length`, `sha256`: the absolute local non-symlink original signed file, its real storage scope, object key, immutable S3 version, byte length, and SHA-256. Signed wire limits are 8 KiB and 64 KiB respectively. |
| `reservedAt`, `physicalAt` | Original committed cuts as above; use `0` for a cut not consumed by this stage. Install rechecks both authoritative witnesses server-side. |
| `bytes`, `dataAliases` | Administrator: `0`, `[]`. Observer: maximum total bytes for the signed evidence objects (1–134217728) and the 1–8 distinct pre-provisioned data-route aliases. |

For each **observer** invocation, provide the existing independent release
arguments for both roles: `--iceberg-write-trust-key`, `--iceberg-write-release`,
`--iceberg-write-drafts`, and the corresponding `--paimon-write-*` arguments,
each followed by its actual absolute path. The coordinator running artifact and
the deployed worker recorded in its release evidence must match. This command
does not create trust anchors or attest to a worker on the operator's behalf.

Use the ordinary private Meta mTLS settings in each role's YAML. On the
observer only, configure its own `meta.native-proof-reader.storage.*` for the
proof root and one `meta.native-fresh-observer.data.<alias>.storage.*` for each
signed data root. Use the normal explicit S3 private route settings, including
the canonical scope name, root URI, HTTPS endpoint, region, expected bucket
owner, path style, exact encryption settings, and the observer's own credentials.
**Do not copy the producer's credential into an observer route.** The observer
checks the actual AWS controls and immutable versions before attesting; arbitrary
prefixes or an S3-compatible server are not substitutes.

## Refresh an installed writer

Use the enrolled administrator's own mTLS configuration and the original
dual-signed replacement policy for the same exclusive allocation. Stop admitting
writer work and let all in-flight operations settle before requesting the
refresh. Keep both currently authorized commitments in the change record.
MetaServer rechecks the old policy, global custody and active work at commit.

First read the two commitments together. Provide a strict JSON object containing
only `version` (1), `deadline` (absolute UTC with at most microsecond precision),
`administratorCertificateSha256` (the enrolled local leaf) and
`expectedPolicySha256` (the installed policy commitment).

```sh
java -cp "$COORDINATOR_CLASSPATH" org.pangrova.server.coordinator.bootstrap.NativeFreshQualificationMain \
  --config "$ABSOLUTE_ADMIN_YAML" --native-refresh-observation "$ABSOLUTE_OBSERVATION_JSON"
```

Keep the returned JSON pair together. This read grants no authority and creates
no operation. If the policy or custody changes before submission, review the
new state before preparing another request. If submission was attempted and its
outcome is unknown, use only the original request with `RESOLVE_REFRESH`.

Submit the replacement with the observed commitments.

```sh
java -cp "$COORDINATOR_CLASSPATH" org.pangrova.server.coordinator.bootstrap.NativeFreshQualificationMain \
  --config "$ABSOLUTE_ADMIN_YAML" --native-refresh-request "$ABSOLUTE_REFRESH_JSON"
```

The refresh file uses the same strict JSON and signed-file limits. Supply only
the following fields. Do not combine request or observation flags or supply observer
arguments.

| Field | Value |
|---|---|
| `version`, `step` | `1`, `REFRESH` |
| `deadline`, `statusDeadline` | The same absolute UTC instant at microsecond precision for the initial submission |
| `localCertificateSha256`, `administratorCertificateSha256`, `administratorEnrollmentRevision` | Both leaf digests must equal the current enrolled administrator's certificate. Supply its exact enrollment revision. |
| `policy`, `policySha256` | The replacement policy artifact with all six fields specified above, and its new signed policy commitment |
| `exclusiveNamespaceSha256` | Existing exclusive namespace commitment |
| `expectedPolicySha256`, `expectedGlobalCustodySha256` | Current policy commitment and the global custody digest from the same authorized MetaServer observation. A published object root cannot substitute for the global digest. |

If the response is lost, keep the original inputs, exact policy file, object
version and `deadline`. Change only `step` to `RESOLVE_REFRESH` and
`statusDeadline` to a fresh bounded read deadline. Invoke the same command.
This reads the original operation even after the previous policy has been
superseded. Only a confirmed qualification receipt prints a revision. An
unavailable or missing result remains unresolved. Never resubmit a refresh
to discover its outcome.

## Runtime roles for Native SDK slot verification

Configure these only after the original signed qualification has been installed.
The writer and observer must be different enrolled Coordinator processes with
the original, separately qualified identities. Both use the existing private
mTLS transport, CA and service authentication. The observer must have its
private file-control listener and signed roster configured at startup.

* **Writer:** set `meta.native-slot-peer.role=writer`, provide its explicitly
  authorized `meta.native-proof-writer.storage.*` route, and set
  `meta.native-slot-peer.observer-url` to the single fixed
  `https://<observer-host>:<private-port>/v1/task/managed-native-slot/verify`.
  Do not put data-read aliases or observer credentials on this role.
* **Observer:** set `meta.native-slot-peer.role=observer`, provide the original
  read-only `meta.native-proof-reader.storage.*`, and list the 1–8 qualified
  data-route aliases in `meta.native-slot-peer.data-aliases` (comma-separated).
  Use the same independently authorized `meta.native-fresh-observer.data.<alias>.storage.*`
  routes described above. Do not configure a writer route or observer URL here.

This endpoint is a notification, not an authorization service. No credential,
provider reply or caller-selected URL is carried in its body. The publisher
rereads Meta for the exact independently verified immutable object. A lost HTTP
response never authorizes a second PUT. Leaving runtime roles unconfigured
does not enable native publication or register an observer.
