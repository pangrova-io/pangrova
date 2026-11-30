---
title: "Live Python SDK acceptance"
description: "Qualify an installed Python wheel against a same-revision distributed deployment"
---

# Live Python SDK acceptance

This is the opt-in P1 acceptance procedure, separate from the Python SDK and
Dataset range contract-fixture tests in the source repository. It requires a real
Pangrova Coordinator, at least two independent Worker processes, native
execution and durable Training Dataset lifecycle storage. It does not create or
start infrastructure or substitute a loopback Flight server for Pangrova.

## Prepare a dedicated acceptance deployment

Use a committed, clean checkout and deploy the role artifacts and Native
runtime from that exact revision using the documented deployment procedure.
Use an isolated catalog/schema and authorized test principal, never production
user data. Configure the published Flight endpoints so they are reachable
from the acceptance process and verify transport certificates. Worker IDs
alone do not establish process isolation.

Record the independently verified deployed image digest, exact source revision,
Coordinator origin and actual distinct Worker process endpoints in a local
JSON file, for example:

```json
{
  "gitRevision": "<full git commit SHA>",
  "imageDigest": "sha256:<64 lowercase hexadecimal digits>",
  "coordinator": "https://coordinator.example.com:8080",
  "workers": [
    {"id": "<actual worker 1 ID>", "endpoint": "<actual worker 1 endpoint>"},
    {"id": "<actual worker 2 ID>", "endpoint": "<actual worker 2 endpoint>"}
  ]
}
```

Replace all placeholders with actual deployment evidence. The script checks
the revision and origin against the checkout/configuration, validates distinct
Worker IDs/endpoints and checks executed source-query task attempts against
those Worker IDs. The evidence file is operator-provided provenance; the script
does not independently prove that containers occupy different hosts, nor
require that this tiny source query executes on both Workers.

Provision a fresh Iceberg source table in the dedicated catalog/schema. Use
the following exact nine-row fixture (replace the fully qualified name):

```sql
CREATE TABLE acceptance_catalog.acceptance_schema.sdk_source (id BIGINT, label VARCHAR);
INSERT INTO acceptance_catalog.acceptance_schema.sdk_source VALUES
  (1, 'label-1'), (2, 'label-2'), (3, 'label-3'),
  (4, 'label-4'), (5, 'label-5'), (6, 'label-6'),
  (7, 'label-7'), (8, 'label-8'), (9, 'label-9');
SHOW SNAPSHOTS FROM acceptance_catalog.acceptance_schema.sdk_source;
```

Record the decimal snapshot ID of the successful insert. Do not change or
remove the source during the test. The test validates source rows and checks
the supplied opaque token is present in the actual snapshot metadata.

Prepare a local SQL file containing one authorized, bounded read-only test
query on dedicated fixture data that stays active long enough for an immediate
cancel request. Size it according to the deployment's resource limits; do not
generate artificial unbounded loads. If the query finishes before cancel, the
acceptance test fails rather than counting a no-op as evidence of cancellation.

## Run

Using trusted local credential configuration, export `PANGROVA_URL` and either
`PANGROVA_TOKEN` or both `PANGROVA_USERNAME` and `PANGROVA_PASSWORD`. Configure
`PANGROVA_REST_CA`, `PANGROVA_FLIGHT_CA` and (for mTLS) paired
`PANGROVA_FLIGHT_CERT`/`PANGROVA_FLIGHT_KEY` paths as needed. An explicitly
authorized plaintext development deployment requires
`PANGROVA_ALLOW_INSECURE=1`; production TLS must remain enabled. The harness
does not persist credentials or print route tickets. The default query
observation timeout is 180 seconds, configurable with
`PANGROVA_QUERY_TIMEOUT`. Retention defaults to 24 hours.

From the clean repository root:

```bash
./pangrova-client/pangrova-client-python/acceptance/run.sh \
  --catalog acceptance_catalog --schema acceptance_schema \
  --source-table sdk_source --snapshot-token '<actual snapshot ID>' \
  --cancel-query-file /path/to/authorized-read-query.sql \
  --deployment-evidence /path/to/deployment-evidence.json
```

The launcher builds a wheel, creates an isolated virtual environment, installs
the wheel's declared Arrow dependencies, verifies dependency consistency
and uses Python isolated mode to prevent importing a source-tree SDK instead of
the installed package. Use an approved package mirror or pre-provisioned wheel
directory if the acceptance host has no public package access. It requires the
same revision on the server and client; an unavailable cluster, missing
prerequisite, protocol exception or failed assertion returns nonzero.

The driver uses the actual authenticated SQL and Flight entry points to verify:

- Typed SQL values, acceptance receipt resume, Arrow EOF, successful terminal
  state and physical drain.
- Catalog/schema/table/column discovery and actual Native task attempt telemetry.
- Active query cancellation and eventual physically drained CANCELLED status.
- Asynchronous Training Dataset publication through SQL and independently
  authorized manifest and range reads; exact row count, row order and projection.
- A second immutable published version with a different row subset, without
  changing or losing the first version.
- Caller-owned ordinal resume across independently authenticated bounded ranges,
  with exact duplicate-free coverage.
- A third logical retained snapshot read, ordinary query terminal success,
  retirement and rejection of further snapshot reads; no ordinal guarantee.
- Retirement of the two materialized versions and rejection of further range reads.

Only `LIVE P1 ACCEPTANCE PASSED` with a successful process exit constitutes
a complete harness pass; dependency installation or fixture tests alone do not.

## Cleanup and limitations

The driver logs a uniquely generated Training Dataset name before creating it.
On success it retires only those three generated versions. If any phase fails,
record the failing phase, inspect the logged name with
`DESCRIBE TRAINING DATASET <name> VERSION <version>`, and retire the versions
that were actually created. A failure must not be hidden by cleanup retries.

Retirement denies new reads but does not prove physical release, object
deletion, or pin cleanup. Do not drop the source table or remove export objects
until the deployment has verified retention expiry, physical read drain and
pin release. Cross-host placement, provider object lifecycle, representative
data scale, recovery, upgrade/rollback and GC qualification remain separate
P0/P1 production gates.
