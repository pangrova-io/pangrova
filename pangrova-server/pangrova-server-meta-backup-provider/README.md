# Dedicated Meta backup provider

This independent Java role uses the existing exact S3/OSS SDK accessor. It is
not a FILE Worker, SQL server, or second receipt store. Its local spool is
bounded and temporary. The current Rust root group remains the sole authority
for external backup reservations, the exclusive provider-admission transition,
original acknowledgement persistence and subsequent publication.

Build the dedicated Maven leaf and its normal runtime dependencies:

    mvn -pl pangrova-server/pangrova-server-meta-backup-provider -am package

From the module's directory, launch in a separate process:

    java -cp "target/pangrova-server-meta-backup-provider-0.1.0-SNAPSHOT.jar:$(cat target/runtime-classpath.txt)" \
      org.pangrova.server.meta.backup.PangrovaMetaBackupProviderMain --config /secure/meta-backup-provider.yml

Use a private owner-controlled configuration and private TLS key (no group or
other permissions). The local process-state directory, its private `spool`
child and separate enrollment-readiness directory must already exist. Unknown
leftover spool files stop startup; do not delete them while an original
provider process is still running.

Required explicit configuration fields, expressed as YAML dotted keys:

- `meta.client.host`, `port`, `tls-server-name`, `cluster-incarnation`, `group-id`, `scope-id`,
  `owner-epoch`, `directory-revision`, `authority-epoch`, `root-ca`,
  `certificate-chain`, `private-key`, `peer-certificate-sha256`. The initial
  route must name the exact current root group and canonical
  `system/root-directory/v1` scope (opaque IDs encoded as lowercase hex).
- `meta.backup-provider.id`, `process-state`, `enrollment-ready-directory`,
  `staging-directory`, `bind-host`, `port`, `max-operations`,
  `max-object-bytes`, `max-captured-witness-bytes`, `max-original-intent-bytes`,
  `max-spool-bytes`, `max-call-ms`.
  Set `max-captured-witness-bytes` to the full canonical bound **269485865**;
  smaller and larger values are rejected. The original maximum object size is
  separate and need not increase to serve a deep proof. The shared spool quota
  must be at least `max-operations × max(max-object-bytes, max-captured-witness-bytes + max-original-intent-bytes)`.
  Set `max-original-intent-bytes` to **4227072**, the full canonical Worker
  mutation intent bound; smaller and larger configurations are rejected. Each
  cold receipt admission supplies a separately hashed, purpose-bounded original
  intent before the witness, in ordered 64 KiB chunks. Earlier captured paths
  reject the extra section. The current root voter peer identifies the forwarding
  process, not the original user: the independently selected reverse root proof
  authorizes the exact original user, intent, scope and receipt before and after
  immutable provider read I/O. No new write permission or retry is granted.
  Capacity is not preallocated; each accepted stream uses only its declared
  bounded bytes and shares the same operation permit until actual I/O joins.
  Provision actual filesystem space for the declared aggregate spool bound.
- Under `meta.backup-provider.storage`: `provider` (S3 or OSS), `scope-name`,
  `root-uri`, `endpoint` (HTTPS), `region`, `path-style-access` (true/false),
  `sse-type`, optional `sse-kms-key-id`, required S3 `expected-owner`,
  explicit local `access-key-id` and `secret-access-key`, optional
  `session-token`, and the original `scope-sha256`.
  These credentials never appear in the backup wire protocol.
- `meta.backup-provider.captured-scopes`: a required comma-separated bounded
  list of unique lowercase aliases (empty string explicitly declares no extra
  routes). Each alias selects the same fields under
  `meta.backup-provider.captured.<alias>.storage`, including its exact
  `scope-sha256`. These are read-only, distinct exact private provider/scope
  routes. Do not duplicate the primary route; the primary may serve an exact
  captured reference only when its provider and scope digest match. No request
  can select an arbitrary URI or borrow another route's credentials.
- Coverage extension is separately disabled by default on every configured exact route.
  Explicitly set `meta.backup-provider.coverage-retention-extension=true` for the
  primary or `meta.backup-provider.captured.<alias>.coverage-retention-extension=true`
  for one additional exact scope only when its original version-specific COMPLIANCE
  retention role is independently authorized. These opt-ins neither authorize any
  operation nor grant content-write, bucket-WORM, delete or governance-bypass
  permission; the current root must still approve each dedicated one-use extension.

The same main with `--print-storage-scope` prints the original non-secret
canonical storage scope SHA-256 without opening any SDK client or serving
requests. Use this exact digest and prefix in the independently authorized
root provisioning step, then set the same digest in the runtime profile. The diagnostic also prints
the exact digest for each explicitly declared captured alias, without credentials.

The process first durably publishes its actual local incarnation. After the
operator independently enrolls this exact logical process and TLS leaf in
the live root as `BackupProvider`, place an empty owner-controlled marker
named `<ownership-domain-uuid>.<incarnation-uuid>.<leaf-sha256>.ready` in the
configured readiness directory. The marker only synchronizes startup: the
root's actual current actor enrollment and exact process identity are checked
through the provider's own mutual TLS channel on every operation, including
the direct exclusive admission response. No marker grants authority.

Original PUT acknowledgement is returned before any verification. A lost
admission or provider acknowledgement is unknown, never permission to retry
the original key. A later current execution owner may verify a previously
persisted exact acknowledgement without changing the original START,
admission, object key or provider version. Verify checks the original
encryption, whole SHA-256 and provider-confirmed fixed COMPLIANCE retention.
Direct restore uses the primary route and at most a 1 MiB exact version range.
Captured archive reads require a separate current root-authorized original
witness or exact custody. The witness is streamed in ordered data chunks no
larger than 64 KiB, checked through exact EOF and whole SHA-256 in the private
spool, and streamed unchanged to the root before and after original provider
I/O. Captured range reads use the selected exact immutable version and configured
object bound; retention-only reads return provider-confirmed COMPLIANCE without
fetching payload bytes. Current coverage collection uses the same streamed proof
bound but the exact live coverage cursor and current owner, never a prior snapshot
manifest. No captured route permits a content PUT or new content acknowledgement.

An exact coverage extension requires the original current scope, immutable
version, prior fixed horizon, signed current owner and a single new root admission.
The original SDK can only advance that version's active COMPLIANCE retention; it
does not change the stored bytes. An already-covered horizon is read-only. A lost
root admission cannot start provider I/O; a lost retention PUT acknowledgement is
unknown and never triggers a second PUT. The distinct read-only reconciliation
requires the current root and the original admitted claim, and verifies the whole
original version SHA-256, encryption and fixed retention again. It does not
manufacture an original write acknowledgement.
Neither bucket defaults nor latest HEAD stand in for these proofs.

Local mutual TLS and real SDK tests use isolated synthetic provider stores.
They are not cloud IAM, multi-node Raft, production retention or deployment
qualification.

The dedicated primary backup writer also requires an explicit
`meta.backup-provider.max-initial-retention-days` (positive, at most 36500).
The authenticated read-only preflight verifies enabled versioning and the
current fixed object-level COMPLIANCE default. Before original exclusive
admission it checks again. The single retained object PUT explicitly requests
no less than both the frozen root minimum and the maximum default duration
through the bounded latest possible creation, rounded upward to a second.
A larger horizon than the configured maximum rejects before admission; no
bucket policy change, implicit fallback, unknown re-PUT or existing-version
mutation is permitted. The original ACK is persisted before exact version
content and COMPLIANCE readback. This is distinct from per-scope optional
coverage retention extension. The operator must keep the independently
qualified versioned bucket default stable while a backup admission is active;
SDKs do not atomically bind a bucket-policy read to a later object PUT.
A provider response never establishes a root retention release without the
original exact post-ACK version verification. Required provider read permissions include
`s3:GetBucketObjectLockConfiguration` or `oss:GetBucketObjectWormConfiguration`.

### Explicit ordinary receipt/index archive owner

The existing primary route and each declared captured alias deny ordinary receipt/index
content writes unless separately enabled with
`meta.backup-provider.receipt-index-write=true` or
`meta.backup-provider.captured.<alias>.receipt-index-write=true`, respectively.
This is a local deployment restriction, not a grant: the current root independently
verifies the exact scoped receipt/index operation, original immutable target, actor,
frozen retention obligation and one-use START admission before the same retained PUT.
Known immutable ACK verification remains read-only on the exact configured scope;
revoking local write opt-in does not authorize another PUT. Captured index path reads
use the bounded original streamed evidence, exact full page and current root
verification before and after I/O. No route or credential fallback exists.
