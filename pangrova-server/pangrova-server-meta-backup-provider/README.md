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

- `meta.client.host`, `port`, `cluster-incarnation`, `group-id`, `scope-id`,
  `owner-epoch`, `directory-revision`, `authority-epoch`, `root-ca`,
  `certificate-chain`, `private-key`, `peer-certificate-sha256`. The initial
  route must name the exact current root group and canonical
  `system/root-directory/v1` scope (opaque IDs encoded as lowercase hex).
- `meta.backup-provider.id`, `process-state`, `enrollment-ready-directory`,
  `staging-directory`, `bind-host`, `port`, `max-operations`,
  `max-object-bytes`, `max-spool-bytes`, `max-call-ms`.
- Under `meta.backup-provider.storage`: `provider` (S3 or OSS), `scope-name`,
  `root-uri`, `endpoint` (HTTPS), `region`, `path-style-access` (true/false),
  `sse-type`, optional `sse-kms-key-id`, required S3 `expected-owner`,
  explicit local `access-key-id` and `secret-access-key`, optional
  `session-token`, and the original `scope-sha256`.
  These credentials never appear in the backup wire protocol.

The same main with `--print-storage-scope` prints the original non-secret
canonical storage scope SHA-256 without opening any SDK client or serving
requests. Use this exact digest and prefix in the independently authorized
root provisioning step, then set the same digest in the runtime profile.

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
Read restores only the root-authorized exact version and bounded byte range.
Neither bucket defaults nor latest HEAD stand in for these proofs.

Local mutual TLS and real SDK tests use isolated synthetic provider stores.
They are not cloud IAM, multi-node Raft, production retention or deployment
qualification.
