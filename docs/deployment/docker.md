---
title: "Docker"
description: "Docker Compose single-node and cluster deployment, image builds, health checks"
---

# Docker

Run Pangrova with Docker Compose for development and testing, and build container images from source.


## Required deployment inputs

The Compose entry points use the Rust MetaServer as the only internal metadata
service. There is no bundled PostgreSQL, legacy JDBC registry or NOOP client
authentication profile. They require real inputs prepared for your deployment:

- verified MetaServer and Pangrova images built from the same release source and
  available in your registry by immutable digest. Build the Meta image from the
  verified [MetaServer release archive](meta-server-release.md), using
  `deploy/docker/Dockerfile.meta`. The Java/Native image uses the Buildx/Bake
  process below. Do not substitute a placeholder, mutable tag or other release;
- one independent Meta root voter bundle per process, using the existing
  [bare-metal operator contract](meta-server-bare-metal.md). Its `root/` directory
  is mounted at `/etc/pangrova-meta/root` and its persistent `state/` at
  `/var/lib/pangrova-meta/root`. Supply the issued `meta-server.env`,
  `probe-ready.env`, operator configuration and required inputs. Configure
  container-reachable peer/user endpoints, and a probe that reaches the local
  user listener. Both directories must already exist, with appropriate owner-only
  input access and writable state for the Meta image user (UID/GID 10001);
- one independent role bundle for each Coordinator and Worker. Supply the full
  `<role>.yml` using the actual [Coordinator](../configuration/coordinator.md)
  or [Worker](../configuration/worker.md) Meta settings, with separate identity
  material and role-specific runtime settings. The bundle also contains
  `runtime.env`, `input/`, `enrollment/`, `data/`, and `logs/`. The container mounts
  `input/` and `enrollment/` read-only at `/pangrova-role-input` and
  `/pangrova-role-enrollment`; configure the existing Meta client input and
  enrollment directories accordingly. Keep the process admission state under
  its persistent `/opt/pangrova/data`, never shared with another role;
- the actual object-storage/provider routes, tenant roster, role enrollment,
  catalog baseline and data-plane prerequisites of the selected product mode.
  Provision and activate these through the ordinary Meta operator workflow.
  Compose does not issue credentials, approve a role or generate enrollment
  records. Configure the private `runtime.env` files and YAML with the authorized
  endpoints and settings; do not commit those files.

The bind mounts refuse to create missing host paths. The Meta process uses its
ordinary startup mode from the issued environment; initialize a new voter using
its approved bootstrap inputs and retain its state when restarting in `serve`
mode. Do not reuse the same state or role identity for another process.

## Docker — Single Node (Development)

This profile starts **one MetaServer, one Coordinator and one Worker**. A single
voter is not highly available. Prepare the verified deployment inputs, then set
both image repository/digest pairs and the three bundle directories in `.env`:

```bash
cd deploy/docker
cp .env.example .env
# Fill the image and bundle references for the prepared deployment.
docker compose config --quiet
docker compose up -d
docker compose ps
```

The Meta service uses its authenticated readiness probe; both application
roles wait for it independently. Enroll each actual process through the
existing operator workflow. Coordinator SQL readiness also requires a live
Worker and published catalog. Do not wait on Coordinator SQL readiness before
starting the Worker. The published management ports bind to loopback by default.

Stop with `docker compose down`. Persistent state stays in the operator's bind
mounts; deleting a container does not retire or erase a voter.

## Docker — Distributed Cluster

Set the same verified image references and distinct `_BUNDLE` variables for
`PANGROVA_META_1_BUNDLE` through `_3_BUNDLE`, the two Coordinator bundles and the
three Worker bundles as listed in `.env.example`.

```bash
cd deploy/docker
docker compose -f docker-compose-cluster.yml config --quiet
docker compose -f docker-compose-cluster.yml up -d
docker compose -f docker-compose-cluster.yml ps
```

This uses three actual MetaServer voters configured as one approved group, two
Coordinators and three Workers. Peer addresses must resolve to `meta-1`, `meta-2`
and `meta-3` as issued in the corresponding operator configurations. Coordinator
and Worker configuration must select a real Meta endpoint from that group and
include all required roles and routes. Each process has its own bundle and
persistent state. No PostgreSQL service is used. Initial readiness waits for all
three voters. This same-host deployment candidate does not establish physical
host fault isolation, production endpoint failover, or any production release
qualification. To qualify it, exercise the actual same-source images through
startup, normal SQL, drain, restart, and the separate multi-host acceptance.

## Docker — Build Image from Source

```bash
# From the project root; Docker Buildx/Bake is required.
docker buildx bake -f deploy/docker/docker-bake.hcl --print
docker buildx bake -f deploy/docker/docker-bake.hcl --load

# Publish both Linux architectures through the same build graph.
PLATFORMS=linux/amd64,linux/arm64 IMAGE=registry.example.com/pangrova:release \
    docker buildx bake -f deploy/docker/docker-bake.hcl --push
```

Bake builds the Native target and Java runtime image from the same source context
and target platform. The Java image receives Native output through a target
context, not a host library or independently selected image tag. Source equality
is checked before packaging. Host `target/`, Native build trees and development
JNI resources are excluded from the Docker context; new source modules are not.
The Native build consumes both Protocol schema trees, the function-contract
resources and their Python generators. Java-only Protocol changes reuse the
same Native layers and rebuild the Java runtime.

Both a standalone build and CI resolve the official Iceberg 1.12.0 artifacts
from Maven as part of the Pangrova reactor. No locally built SDK or special
Bake context is needed; a fresh builder does not need a host Maven repository.

Hosted CI passes Maven's strict checksum option and the repository's CI Maven
settings to the Java image build. Those settings use Google Cloud's public
Maven Central mirror for Central artifacts. Standalone Bake invocations use the
Maven image's normal repository settings.

CI passes the Git revision as `SOURCE_COMMIT` and checks the resulting runtime
image’s `org.opencontainers.image.revision` label before staging its libraries.

The Ubuntu build base, Maven build base, and Temurin runtime base are pinned to
image digests. Refresh those digests deliberately as one reviewed dependency
update, then rebuild and rerun the Linux image and startup/SQL acceptance checks
for each published architecture. Updating a floating base tag implicitly can
invalidate the full Native dependency cache and change the produced binary.

Native image builds default to one compilation job. The explicit limit reaches
both Pangrova's dependency setup and the upstream dependency installer, as well
as the final CMake build. CPU count alone is not a safe memory budget. On a
builder with measured sufficient memory, override the same limit explicitly:

```bash
docker buildx bake -f deploy/docker/docker-bake.hcl native-build \
    --set native-build.args.NATIVE_BUILD_JOBS=2
```

The setup script rejects non-positive or malformed limits. For a non-container
build, set `CMAKE_BUILD_PARALLEL_LEVEL`; `BUILD_THREADS` is consulted only when
that variable is absent. Increasing parallelism requires measuring peak builder
memory, including resident services; it does not change runtime query admission.
GitHub's production regression uses two build jobs on its 16 GiB Linux runner.

Linux production enables `PANGROVA_PRODUCTION_BUILD=ON`: Arrow, Parquet, Flight
and other third-party dependencies must be static and position-independent. The
packaging check verifies the Lance FFI symbol, ELF architecture, absence of
build-tree RPATH/RUNPATH and a strict system-ABI-only `DT_NEEDED` list. It rejects
missing archives or third-party shared-library dependencies rather than copying
them into the image. The runtime uses the same Ubuntu 22.04 ABI baseline.
The production Native link takes pinned static curl and libunwind from the
build dependency prefix. Velox's Boost build and Pangrova's curl build enable
PIC explicitly. Both builders verify the archives with shared-library links
that reject text relocations. The libunwind preflight links both archives in
a group so the linker can resolve their cross-archive references.
The builder also rebuilds bzip2, Zstandard, libevent, ICU and libxml2 with
PIC. It obtains the exact installed packages' source versions from Ubuntu's
signed repositories and retains their distribution patches. A shared-library
link checks those archives with the JNI export map before Velox is compiled.
The Linux ARM64 build requires CPUs with ARM CRC32 instructions: the pinned
Velox and Folly archives use F14's SIMD+CRC mode, and Pangrova compiles their
header consumers for the same mode. Deploy `linux/arm64` images only to nodes
with that instruction set.

The Linux classifier JAR is built and installed explicitly, then Java is built
with `native-runtime`. Runtime dependencies are copied from the actual Maven
dependency graph, including the Iceberg, Paimon and Lance providers and JDBC drivers.
Each packaged role requires its ordered `lib/<role>/classpath.list`. Staging checks
the process entry point and role-specific class and native library exclusions inside
the JARs, including multi-release entries. The Coordinator
classpath excludes Worker Core and its JNI bundle. The Worker classpath excludes
the planner, Coordinator and `pangrova-metastore-jdbc-api`. Workers use the
log audit writer from `pangrova-security-access`. The Coordinator retains the
JDBC contracts used for deferred authorization. Standalone starts an embedded
Worker on its combined classpath. The flat JAR inventory under `lib/` is the
Standalone closure used for frozen-artifact regression. Native loading
remains classpath resource extraction followed by `System.load()`; no environment
library path or host JNI fallback is used.
The Coordinator and Worker include the SLF4J 2 Logback provider in the runtime
classpath, so startup failures and process logs remain visible. The image omits
Hadoop's legacy Jersey 1 server stack, whose shaded classes conflict with the
Jersey 4 HTTP server, while retaining the Hadoop client libraries. Both process
entry points remain in the foreground until their owned services shut down.

`--print` validates only the Bake graph. Release acceptance also requires the
actual Linux image build, Coordinator/Worker startup and SQL-through-JNI container
E2E; a host Maven test is not a substitute. A static or ABI gate failure blocks
the image until the dependency is rebuilt correctly.

---

## Configuration and health checks

The Coordinator and Worker read their mounted `/opt/pangrova/config/<role>.yml`
configuration and the operator's separate `runtime.env`. See the [configuration
reference](../configuration/reference.md). The MetaServer uses its own issued
operator config and actual authenticated readiness probe, not an HTTP liveness
placeholder.

The Compose health checks for the application roles use `GET /v1/health`.
`GET /v1/health/live` is available for diagnostics for those two roles. The
Coordinator can be live while SQL readiness remains 503; a ready Worker and an
active catalog must actually be present. Admission also checks its resource
report. Both app roles depend on Meta readiness only, avoiding a Worker startup
dependency on Coordinator SQL readiness.

| Component   | Default Port | Readiness | Liveness |
|-------------|--------------|-----------|----------|
| MetaServer  | 9403         | Authenticated application probe | Local process |
| Coordinator | 8080        | `/v1/health` | `/v1/health/live` |
| Worker      | 8081        | `/v1/health` | `/v1/health/live` |

## Image Versioning

Set `PANGROVA_META_IMAGE_REPOSITORY` / `PANGROVA_META_IMAGE_SHA256` and
`PANGROVA_IMAGE_REPOSITORY` / `PANGROVA_IMAGE_SHA256` to independently verified,
same-source images. Compose refers to exact digests, not a `latest` tag. A
successful `docker compose config` is topology validation only; a release still
requires the actual image builds, process startup and production data-plane
qualification.
