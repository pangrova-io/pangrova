---
title: "Security Configuration"
description: "Authentication and internal authentication secret configuration"
---

# Security

The security configuration surface consists of a feature flag, the
authenticator type, and the shared internal authentication secret. All keys
below are verified against `CoordinatorOptions`, `WorkerOptions`, and the
coordinator `SecurityBootstrap`.

## Enabling Security

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `security.enabled` | bool | `false` | Enable the security module. When `true`, `security.auth.type` must be configured or the coordinator fails startup |
| `security.auth.type` | string | — | ID of an installed authenticator factory. The distribution includes `OAUTH2`, `LDAP`, and the development-only `NOOP` |

### Startup behavior

- `security.enabled=true` without `security.auth.type` → startup fails with
  `CONFIG_INVALID_VALUE`.
- `security.auth.type=NOOP` accepts anonymous client requests and logs a
  `CRITICAL` security alarm. Tenant isolation and privilege administration require
  an authenticated deployment. Internal control endpoints verify their own secret.
- `security.enabled=false` → the startup banner prints a
  `SECURITY DISABLED` warning.

The Coordinator resolves `security.auth.type` through Java service discovery on
its process classpath. A provider registers its
`org.pangrova.security.api.authentication.AuthenticatorFactory` in
`META-INF/services`, declares a unique uppercase ID, API version and accepted
YAML properties, and creates a fresh authenticator on startup. Duplicate IDs,
incompatible factories, missing providers and unknown provider properties fail
configuration. Only the reserved `NOOP` ID can enable authentication bypass.
The Coordinator closes the selected authenticator on shutdown or initialization
failure.

## Stable row-policy ownership

Production row-policy reads and saves resolve the current controlled table ID.
`row_policy.table_id` is the owner; catalog, schema and table names are diagnostic.
A table rename keeps its policies without rewriting them. A different table created
under the old name starts with a different identity and does not inherit them.
Updates use `(table_id, policy_name)` and retain the database-issued policy ID;
deleting a captured policy ID cannot delete another table's policy.

V100 preserves historical name-only rows with a NULL table ID. These rows are not
automatically adopted from a current name: enabled unbound policies reject reads
until an administrator verifies their intended owner and explicitly rebinds or
retires them. An unproven binding must not be repaired by assigning every old row
the ID currently found at its name. The same fail-closed identity projection runs
inside the existing authorization transaction for background artifact publication.
Catalog replacement and pending rename also reject reads.

## Internal Authentication (Coordinator ↔ Worker)

Coordinator-to-worker control calls carry an `X-Internal-Auth` header verified
against a shared secret on each worker.
Workers authenticate task reports with the internal Bearer token.
Registration and renewal require the enrolled Worker certificate on the
MetaServer mTLS channel. The internal secret grants neither membership
nor client SQL privileges.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `coordinator.internal-auth-secret` | string | — | Shared internal secret; the production Coordinator requires a nonblank value of at least 32 UTF-8 bytes even when client authentication is disabled |
| `worker.internal-auth-secret` | string | — | Shared secret for the `X-Internal-Auth` header. Must be identical on all nodes |

The production Coordinator and Worker YAML templates bind the environment variable
`PANGROVA_INTERNAL_AUTH_SECRET` through an explicit placeholder. The generic
underscore-to-dot override mapping does not map this variable to either hyphenated
secret key. Generate a strong secret, for example:

```bash
openssl rand -base64 48
```

## Example

Configure the real issuer, reachable metadata database and provisioned authority. These placeholders are not credentials or a production-ready deployment; review the [Coordinator configuration](coordinator.md).

```yaml
# coordinator.yml
coordinator:
  internal-auth-secret: "${PANGROVA_INTERNAL_AUTH_SECRET}"
metadata:
  enabled: true
  jdbc-url: "${PANGROVA_METADATA_JDBC_URL}"
  jdbc-username: "${PANGROVA_DB_USERNAME}"
  jdbc-password: "${PANGROVA_DB_PASSWORD}"
security:
  enabled: true
  auth:
    type: OAUTH2
    properties:
      issuer-uri: "${PANGROVA_OIDC_ISSUER}"
      audience: "pangrova"
```

```yaml
# worker.yml
worker:
  internal-auth-secret: "${PANGROVA_INTERNAL_AUTH_SECRET}"
```

## Private Native file receipts

The optional task receipt channel is separate from SQL, task status and heartbeat traffic.
It does not grant access to storage, enable OSS writes, or enroll a Worker by itself. Leave both
options unset for deployments that do not use the original-task receipt route.

- **Coordinator:** set `coordinator.task.file-custody.peer-roster` to the absolute path of an
  operator-controlled local JSON file. Its version-1 fields are `version`, `port` (a distinct
  internal TCP port) and `peers`. Each `peers` key is the lowercase SHA-256 of the complete DER
  leaf certificate. Its value contains the exact `workerId`, `admissionDomainId` and `incarnationId`
  from the existing Worker registration. The Coordinator requires its configured TLS identity, CA,
  internal authentication and durable membership registry. Stale or replaced registrations cannot
  authorize receipts.
- **Worker:** set `worker.task.file-custody.coordinator-tls-port` to that port (default `0`, off).
  The endpoint uses the configured Coordinator hostname, not a URL provided by a task. Existing
  Worker certificate, private key, trusted CA and internal authentication are reused. The server
  certificate must cover that hostname. The listener accepts only the registered private receipt operations.
- Keep the roster writable only by deployment administrators. On certificate or Worker incarnation
  rotation, deployment tooling can read the last checksummed identity from the locally owned admission
  directory with `ProcessIncarnationStore.readPublishedIdentity` and match both UUIDs against live
  registration. An incomplete ledger cannot supply a pin. Re-enroll the new pair and restart the Coordinator to load it. Do not copy enrollment
  from a task request. A receipt requires a live registration **and** an already-issued task;
  neither an enrollment nor a successful TLS handshake substitutes for those authorities.

When the private FILE listener uses MetaServer membership, the Worker must present its
Meta-enrolled leaf on that listener. For each file receipt, publication proof or completion,
the Coordinator checks the roster pin and the exact live registration, then calls
`VerifyWorkerPrivatePeer` with purpose `EXISTING_FILE_CUSTODY`. A revoked leaf, changed process,
expired lease or unavailable authority blocks the operation. The original task and publication
checks still apply. This check does not enable the listener or provision its durable owners.

### Verified multipart training exports

To select verified multipart for an ordered training export, configure the destination catalog
with the exact `pangrova.artifact.storage-profile.name`, `pangrova.artifact.storage-profile.incarnation-id`
and `pangrova.artifact.storage-profile.revision`. The profile must cover the destination directory
on the same provider, bucket, endpoint, region and addressing mode. Set the profile option
`artifact-write-mode` to `verified-multipart-v1`. Use `sse-type=AES256` without a key, or the
provider's explicit KMS mode with `sse-kms-key-id`. S3 requires a 12-digit `expected-bucket-owner`,
TLS, and a region-matching key ARN for `aws:kms`. OSS uses `KMS` and remains restricted to
independently qualified deployments.

Enroll the Worker on the private receipt channel before dispatch. The Coordinator freezes the
transfer settings in the terminal stage. The Worker requires its own credentials and a live
registered process for the original attempt. The private `POST /v1/task/generation-multipart`
operation carries bounded control messages. Payload bytes stay on the Worker and storage path.
If the response to recording a provider receipt is lost, the Worker can confirm that receipt
from the original task journal. It compares the committed upload, part, completion or readback
with the evidence it sent. Missing or conflicting records stop the transfer. The Worker never
repeats the provider write or a journal mutation to resolve a lost response.

If PostgreSQL loses the commit reply for a receipt, the Coordinator reopens the original
attempt under its current authorization and unexpired lease. The full recorded state must
match. For each part it also checks the original part number, length and ETag. This includes
receipts for confirmed aborts. An upload, part or completion whose provider response never
arrived stays unresolved until the original evidence is available.

Chunks larger than 8 MiB use the journal and an independent read of the completed version.
For S3 the Worker submits each acknowledged ETag and CRC32 in part order. After a restart it
recomputes the CRC32 from the original spool and validates the full digest before completion.
Grant access to HEAD the original version. The Worker checks the expected owner, version,
ETag, length and requested encryption (including the exact KMS key when configured) before
the independent byte read. A missing encryption acknowledgement on this HEAD blocks adoption.
Smaller chunks and chunks of exactly 8 MiB use the existing single-object write. The multipart
settings apply only to multipart transfers. A missing acknowledgement, missing verification or
mismatched digest prevents page adoption. Preserve the original transfer records for investigation
if completion is uncertain. Never retry an uncertain upload as a new write.

For a private OSS managed Blob definition, the Coordinator binds the execution ID, tenant and
qualified table name to the live query. The Lance connector checks that scope before asking
Native to inspect the input schema or persisting the definition.

**See Also:** [Coordinator](coordinator.md), [Worker](worker.md),
[Configuration model](index.md)
