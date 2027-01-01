# Qualifying a fresh managed-native S3 allocation

This command is for a **new, independently provisioned** allocation. It does not
sign a release, enroll a process, initialize a bucket, change IAM, repair an
existing allocation, or grant a SQL write. It does not qualify MinIO, OSS, or a
previously used data namespace.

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

## Independent process fixtures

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
