---
title: "Quickstart"
description: "Build Pangrova from source and run a first query"
---

# Quickstart

Use this guide to build Pangrova from source, prepare a MetaServer connection,
launch an isolated standalone Coordinator and Worker, and run your first SQL query. A first Native build also
compiles external dependencies; allow time and host resources for this step.

If you already have a running service, skip the build and
[connect with a client](#run-your-first-query). For deployment choices and
production prerequisites, start with [Deployment](../deployment/index.md).

---

## Prerequisites

| Requirement | Version |
|-------------|---------|
| JDK | 17 for the supported build chain |
| Maven | 3.9+ |
| Python | 3.10+ for contract generation |
| OS | Linux (x86_64/aarch64) or macOS (aarch64) |
| Native toolchain | CMake, Ninja, and a C++20 compiler |
| Capacity | Allow space for native dependency sources, builds, Maven and Cargo caches; size JVM/native memory for your host |

## Build from Source

```bash
git clone https://github.com/pangrova-io/pangrova.git
cd pangrova
./pangrova-velox/bin/build-native.sh
mvn clean package -DskipTests
```

The build produces JAR files in each module's `target/` directory.

Maven resolves the official Iceberg 1.12.0 release as a normal dependency. The native build runs prerequisite
setup, builds Lance and packages JNI resources. If the build fails, check:

| Symptom | Fix |
|---------|-----|
| `javac: invalid target release: 17` | Install JDK 17+ and set `JAVA_HOME` |
| `Could not resolve dependencies` | Check network/proxy, Maven repository configuration and the failing dependency |
| Native build failure | Check the native prerequisites in the [Developer Guide](../contributing/developer-guide.md); Workers require the packaged native library |

### Verify the Build

```bash
# Check that key JARs were produced
ls pangrova-coordination/pangrova-coordination-control/target/pangrova-coordination-control-*.jar
ls pangrova-server/pangrova-server-worker/target/pangrova-server-worker-*.jar
ls pangrova-client/pangrova-client-cli/target/pangrova-client-cli-*-exec.jar
```

The CLI's `-exec.jar` is the standalone executable used by `bin/pangrova-cli.sh`.
The JAR without a classifier contains only CLI classes and remains the ordinary
Maven dependency. Distributions place the executable in `cli/`, separate from the
services' shared `lib/` classpath, so embedded client dependencies cannot override
the services' protocol classes.

## Start Standalone Mode

Standalone mode runs both Coordinator and Worker in a single JVM for development
and testing. It still requires a separate reachable MetaServer; it does not embed
a PostgreSQL metadata service or an authentication fallback.

For an isolated development topology, prepare a one-voter MetaServer according to
the [MetaServer host guide](../deployment/meta-server-bare-metal.md). Complete its
documented release, startup and enrollment prerequisites and configure both
application role identities using the existing configuration references below.
A single-host development instance does not establish HA or production acceptance.

### Configure the Runtime

The shipped `etc/standalone.yml` is a reference template, not a zero-configuration
runnable profile. Copy it to a local file and supply the deployment prerequisites:

| Setting | Required preparation |
|---|---|
| `coordinator.internal-auth-secret` / `worker.internal-auth-secret` | The same secret of at least 32 UTF-8 bytes, supplied through explicit YAML environment placeholders |
| MetaServer | Configure a reachable MetaServer route and enrolled process identities with the [Coordinator credentials](../configuration/coordinator.md) |
| `security.enabled`, `security.auth.type` | Configure client authentication and signed peer routing |
| `tenant.enabled` | Enable tenant isolation and provision membership and role grants in MetaServer |
| `worker.advertised-host` | A concrete non-loopback address reachable by the Coordinator and client |
| `worker.shuffle.service.spill-directory` | An existing, writable absolute directory with space for the configured quota and headroom |
| `indexing.enabled` | Defaults to `false`. Set `indexing.base-path` (or `PANGROVA_INDEX_BASE_PATH`) to a durable shared root and configure each Worker's artifact cache before enabling |

See [Coordinator configuration](../configuration/coordinator.md),
[Worker configuration](../configuration/worker.md), and
[Security configuration](../configuration/security.md) for the complete settings.
The production JVM configuration is loaded by default and currently requests a
16 GiB heap; do not mistake the launcher's smaller fallback for the loaded value.
For a smaller development host, explicitly size the JVM, leaving room for Native
execution and any colocated MetaServer process:

```bash
export JAVA_HOME=/path/to/jdk-17
export PANGROVA_JAVA_OPTS="-Xms1g -Xmx4g -XX:MaxDirectMemorySize=2g --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
```

These illustrative JVM limits are not a whole-host memory guarantee. The
standalone launcher does not append the Arrow module-access flags automatically,
so retain them when overriding its JVM options.

### Launch

Pass the configured copy explicitly:

```bash
bin/pangrova-standalone.sh --config /path/to/standalone-local.yml
```

You should see output like:

```
Starting Pangrova Standalone (Coordinator + Worker)...
  PANGROVA_HOME:     /path/to/pangrova
  PANGROVA_CONF_DIR: /path/to/pangrova/etc
  JAVA:            /path/to/jdk-17/bin/java (version 17)
  JVM_CONFIG:      /path/to/pangrova/etc/jvm-coordinator.config (loaded)
```

The Coordinator listens on port **8080** by default. Check HTTP liveness first:

```bash
curl -fsS http://localhost:8080/v1/health/live
# Output: {"live":true}
```

After a Worker has registered and a catalog has been created, check readiness:

```bash
bin/pangrova-health-check.sh localhost:8080
```

The `/v1/health` readiness endpoint can return HTTP 503 before those
prerequisites are met. A fresh instance without a catalog can be live but not
ready. Liveness alone does not prove Native execution, authorization, or a
successful SQL query.

### Using a Custom Configuration

```bash
bin/pangrova-standalone.sh --config /path/to/standalone.yml
```

The standalone config must contain both `coordinator.*` and `worker.*` sections. See `etc/standalone.yml` for the template.

### Running as a Daemon

```bash
bin/pangrova-standalone.sh --config /path/to/standalone-local.yml --daemon
# PID written to logs/standalone.pid
```

Check the daemon log:

```bash
tail -f logs/standalone.out
```

### Common Startup Issues

| Symptom | Cause | Fix |
|---------|-------|-----|
| `ERROR: Java 17+ required` | Wrong JDK version | Set `JAVA_HOME` to JDK 17+ |
| `ERROR: No packaged standalone runtime` | Packaged application or resolved runtime classpath is missing | Run `mvn clean package -DskipTests` after building native prerequisites |
| `ERROR: Standalone already running` | Previous instance still alive | Run `bin/pangrova-stop.sh --all` |
| `Port 8080 already in use` | Another process on port 8080 | `lsof -i :8080` to find it, or change port in `etc/standalone.yml` |

## Run Your First Query

### Using the CLI

Use the configured client endpoint and the documented
[CLI authentication and TLS options](clients/cli.md#command-line-options)
for your enrolled deployment. The shipped Standalone template is not an
unauthenticated quick-start profile.

At the authenticated Pangrova prompt:

```sql
SELECT 1 + 1 AS result;
```

### Using curl (REST API)

Submit the same SQL to the configured authenticated endpoint using the
[REST API and Arrow Flight workflow](clients/rest-api.md). The response includes
a `query_id` and `state`. This is an acceptance receipt, not proof that the SQL
has completed or that all rows have been read. Check the query's state and
consume its actual result.

## Stop the Server

```bash
bin/pangrova-stop.sh --all
```

## Run the Iceberg Trial in One Command

This optional trial assumes the [source build](#build-from-source) is complete.
Provision a **separate, disposable, host-local Standalone instance** with
OAuth2 authentication, `tenant.enabled: true`, one active Worker, a reachable
enrolled MetaServer connection, and no catalogs. Do not run the trial against
a shared or production service. Set `PANGROVA_ICEBERG_TRIAL_TOKEN` to a valid
OAuth2 Bearer token for a trial principal who belongs to an active tenant with
enough query and scan quota.
Provision that principal with catalog-scoped grants for `CREATE_CATALOG`,
`DROP_CATALOG`, `CREATE_SCHEMA`, `CREATE_TABLE`, `DROP`, `INSERT`, and `SELECT`
on the unused catalog name given to `--catalog`. See
[security configuration](../configuration/security.md) for OAuth2 setup.

Run the trial on an isolated development machine. Restrict the Java and Flight
listeners to a trusted environment before starting the development instance.
Make the Worker's Flight listener reachable from the CLI at the advertised
address so the client can consume the `SELECT` result.
Do not use a port forwarded to a container, shared cluster or production service.
The script checks health and submits SQL over plain HTTP to `127.0.0.1`;
it does not support a TLS-only Coordinator. Do not disable TLS on an existing
deployment to run the trial.

Once this trial instance is running, use its port in the following command
from the checkout root with Python 3.10+:

```bash
python3 examples/iceberg-smoke.py --local-standalone-port 8080 --catalog iceberg_trial_demo
```

The script uses a temporary local warehouse. Omitting `--catalog` generates a
unique catalog name for a principal already authorized to use it. It checks each
batch SQL result receipt and requires both aggregate rows. On verified cleanup
it drops the table, unregisters the catalog, and removes its temporary
warehouse, including the schema directory. Expect
`Iceberg trial passed: click=2, purchase=1`. If a catalog change or cleanup
cannot be confirmed, the script reports the generated catalog name and keeps
the diagnostic files for inspection. When both the trial and cleanup fail, the
script reports both errors. This is a smoke check, not an installer,
distributed correctness test or production qualification.

## End-to-End Example: Query Iceberg Data

This manual example shows the SQL fixture used by the trial. Run it in the CLI
against an isolated local Standalone instance with a principal authorized to
create, query, and drop the demo objects. Use the
[CLI authentication and TLS options](clients/cli.md#command-line-options) if
required by that instance. The fixture uses three sample rows, a local
warehouse, and no cloud credentials.
Use an isolated development instance: the example creates and later drops a
catalog, schema, and table. From the checkout root, you can run the
[SQL fixture](https://github.com/pangrova-io/pangrova/blob/main/examples/iceberg-smoke.sql)
in one pass:

```bash
bin/pangrova-cli.sh --host localhost --port 8080 < examples/iceberg-smoke.sql
```

Check the output for errors and the two expected rows below. Piped input runs
the interactive CLI, which continues after a statement error, so its exit
status alone is not evidence of success. For step-by-step execution, run the
following SQL blocks in order instead.

### Register a Local Iceberg Catalog

```sql
-- In the CLI
CREATE CATALOG local_iceberg
USING iceberg
WITH (
  'type' = 'hadoop',
  'warehouse' = 'file:///tmp/iceberg-warehouse'
);
```

### Create a Table and Insert Data

```sql
CREATE SCHEMA local_iceberg.demo;

CREATE TABLE local_iceberg.demo.events (
  event_id BIGINT,
  event_type VARCHAR,
  user_id VARCHAR,
  event_time TIMESTAMP,
  payload VARCHAR
) PARTITIONED BY (event_type);

INSERT INTO local_iceberg.demo.events VALUES
  (1, 'click', 'user-001', TIMESTAMP '2024-01-15 10:30:00', '{"page": "/home"}'),
  (2, 'purchase', 'user-002', TIMESTAMP '2024-01-15 11:00:00', '{"item": "widget"}'),
  (3, 'click', 'user-001', TIMESTAMP '2024-01-15 11:30:00', '{"page": "/products"}');
```

### Query with Aggregation

```sql
SELECT event_type, COUNT(*) AS cnt
FROM local_iceberg.demo.events
GROUP BY event_type
ORDER BY cnt DESC;
```

Expected result (column formatting depends on the client):

| event_type | cnt |
|------------|----:|
| click      |   2 |
| purchase   |   1 |

This is a basic standalone SQL check, not a benchmark or a test of distributed
writes, vector retrieval, or access controls. You can skip straight to
[cleanup](#cleanup) after checking the result.

### Time Travel

```sql
-- SYSTEM_TIME currently resolves a numeric snapshot identifier.
SELECT * FROM local_iceberg.demo.events
FOR SYSTEM_TIME AS OF 4827391056;
```

### Table Maintenance

```sql
-- Compact small files for better read performance
COMPACT local_iceberg.demo.events;

-- Clean up orphaned files (VACUUM does not expire snapshots)
VACUUM local_iceberg.demo.events;
```

### Cleanup

```sql
DROP TABLE local_iceberg.demo.events;
DROP CATALOG local_iceberg;
```

## Docker Quick Start

The one-voter Docker Compose profile is for isolated development only. Follow
[Docker deployment](../deployment/docker.md) to build or obtain the same-source
verified MetaServer and Pangrova image digests, and prepare the per-process
operator configuration, credentials, persistent state, and real Meta enrollment.
The deployment does not start a PostgreSQL metadata service or use a NOOP client
authentication fallback. It requires explicit approved deployment inputs.

```bash
cd deploy/docker
if [ ! -e .env ]; then cp .env.example .env; fi
# Fill the prepared image and bundle references in .env.
docker compose config --quiet
docker compose up -d
docker compose ps
curl -f http://localhost:8080/v1/health/live
curl -f http://localhost:8080/v1/health
```

The live endpoint confirms only that the Coordinator responds. Readiness needs
valid Meta enrollment, an active Worker and a serving catalog. A configuration
render or live PID is not SQL or distributed-production qualification.

Stop with `docker compose down`; preserve the operator's persistent directories.

---

## Packaged Runtime Layout

The release pipeline assembles architecture-qualified host archives. Use a
verified release archive when one is available; see the
[host deployment guide](../deployment/distributed.md#install-host-distribution)
for artifact identity and integrity checks. Otherwise use the
[source build](#build-from-source) or
[Docker image build](../deployment/docker.md#docker--build-image-from-source).
The launchers expect this layout:

| Directory | Purpose |
|-----------|---------|
| `bin/` | Launcher scripts for starting, stopping, and managing the cluster |
| `etc/` | Default launcher configuration directory; override with `PANGROVA_CONF_DIR` |
| `lib/<role>/` | Application and dependency JARs and an ordered `classpath.list` for `coordinator`, `worker`, or `standalone` |
| `cli/` | One `pangrova-client-cli-*-exec.jar`, separate from the service classpaths |
| `lib/shuffle/` | One `pangrova-shuffle-service-*-exec.jar`, separate from Coordinator and Worker classpaths |
| `release-provenance.json` and `SHA256SUMS` | Archive source/classifier identity and file integrity (release archive only) |
| `logs/` | Default directory for daemon logs and PID files |

## Next Steps

- [SQL Reference](../sql-reference/queries.md) — Learn the full SQL syntax
- [Clients](clients/jdbc.md) — Connect via JDBC, REST, or CLI
- [Deployment & Operations](../operations/index.md) — Deploy in distributed or Kubernetes environments
