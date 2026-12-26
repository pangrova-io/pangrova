# Native OSS exact-version range qualification

This isolated Linux component evaluates the stable official [OSS C++ SDK
1.10.1](https://github.com/aliyun/aliyun-oss-cpp-sdk/tree/c42600fb0b2057494ae3b77b93afeff42dfba0a4)
for [V4 signing](https://www.alibabacloud.com/help/en/oss/developer-reference/add-signatures-to-urls)
and libcurl for bounded HTTPS transport. It compiles the actual private
`OssScopedVersionReader` provider implementation against the existing
`ScopedObjectVersionReader` SPI and canonical DataSplit/Worker-local storage
types. The standalone fixture uses local test credentials and a local HTTPS endpoint.
To compile the signer into the Worker, configure its normal Native build with
`-DPANGROVA_LINK_OSS_READER=ON`. The option defaults to OFF. SQL admission
still depends on the connector and Worker capability contract.

## Run

Install git, a C++20 compiler, CMake 3+, Ninja, Python 3, OpenSSL, libcurl
7.85+ development files with TLS and asynchronous DNS, and a compatible
protoc/C++ protobuf development package. Run `./run.sh` here. The script
first runs the shared reader-opening lifecycle component (C++20, no SDK or
protobuf), verifies the pinned SDK commit, builds outside the repository, generates C++
from the current canonical protocol tree, then compiles the private provider.
Set `QUALIFY_CACHE`, `CMAKE_BIN`, `NINJA_BIN`, `CXX`, `PROTOC_BIN`,
`PKG_CONFIG_PATH` or `JOBS` if needed. The GCC warning override applies only
to the pinned SDK's deprecated libcurl calls, not first-party sources.

## What is verified

- A complete original whole-file Iceberg Parquet DataSplit carries its exact
  provider, bucket/key, version, length, original catalog deployment and
  SHA-256 of the frozen warehouse route. The same framing as the Java
  filesystem contract is checked independently in Native; a separate original
  version has a separate identity. Tenant, catalog, URI, provider, endpoint,
  region, addressing mode or scope drift fails before I/O. No arbitrary key,
  version, credentials, signed URL or latest lookup after lease creation.
- A signer-only SDK instance uses explicit synthetic credentials and
  a typed region/endpoint. The real GET is signed with OSS V4 and an STS
  token; the fixture independently verifies the full HMAC over actual
  wire query, canonical object key and required OSS headers, including
  `x-oss-range-behavior: standard`. It checks that the requested old version
  remains old after a replacement. No S3 alias. The SDK's presigned URL is
  an in-process bearer for the original version, not necessarily only the
  requested range; it never leaves the provider call or diagnostics.
- HTTPS with a test-only ephemeral trusted root; path-style, virtual-host and
  explicit CNAME routes, Unicode/escaped key and version, wrong SAN
  and missing trust. Explicit no proxy, redirect, retry, netrc or content
  decoding. Fresh HTTP/1.1 connections prevent hidden stale-connection or
  HTTP/2 stream replay in this cohort. Each borrowed destination is at most
  8 MiB and receives bytes only on exact 206, unique Content-Length,
  Content-Range including total size, and original version ID. Bad status
  or headers (including 128 GiB declared error bodies) abort before body;
  header aggregate capped at 16 KiB. Truncation erases partial payload.
- The generic `ScopedVersionReadLease` selects exactly one Worker-local
  authority using the existing catalog/tenant selector, and wraps the
  provider-neutral reader with the existing `StorageReadLease`. A lease
  caps simultaneous calls and the sum of admitted bytes **in flight**;
  saturation returns BUSY before signing/network, without buffering. Every
  admitted range charges the same task-wide `TaskObjectReadBudget` as
  other Native metadata/payload paths. The provider invokes the shared
  call-start callback immediately before the joined transfer. No separate
  provider quota is created. Opening local signer/reader state also enters a
  zero-byte, no-I/O reservation under both owners, before the factory
  and until it has returned or its unsuccessful result has been destroyed.
  Revocation/drain and task cancellation cannot complete while the entered
  factory still owns credential state; already-expired or revoked openings
  do not invoke it. The private DWIO `ExactSourceReadFile` owns its
  own existing logical budget boundary; do not nest both admission paths
  for the same read.
- A range must fit the original object, 8 MiB, caller deadline, authenticated
  task deadline, credential lease expiry and the provider's fixed 30-second
  transfer cap. Nonempty signing needs at least one whole second remaining.
  Coordinated TLS lifecycle runs for both path-style and explicit CNAME
  preserve saturation, budget exhaustion, credential rotation and independent
  lease revoke versus common task cancellation/drain assertions. An already admitted non-OSS
  operation spends the same budget; actual successful bytes, unsuccessful
  starts and final active-read count are checked. A separately stalled
  transfer stops at the earlier deadline. No detached writer remains.
- The exact canonical Java receipt excludes raw percent-encoded warehouse
  or object keys. Former arbitrary relative-key qualification is therefore
  now a negative authority test; a Unicode canonical key still exercises
  official SDK URL escaping and full signature validation.
- A separate benchmark creates an actual random 64 MiB source and compares
  all bytes through SHA-256 for three passes at 1 MiB versus 8 MiB per GET.
  It reports TLS loopback throughput including official signing, GET,
  validation and hashing and client process RSS. It is not a live OSS or
  Worker performance measurement. Large virtual offsets are covered
  separately, not physical 128 GiB transfer.

The shared scoped-source factory selects the exact original provider before
DWIO uses any ordinary filesystem path. In the opt-in linked build, the
Native test also checks that the task-owned OSS read file can open and close
without issuing a provider request. This does not qualify public dispatch,
an OSS artifact writer, or a complete distributed DWIO scan.

With `PANGROVA_LINK_OSS_READER=ON`, Linux and macOS test builds can run
`cmake --build build --target pangrova_oss_transport_qualification`.
This runs the pinned SDK against local TLS endpoints. It checks direct
multipart transfer, cancellation, deadline narrowing and the ordinary
transfer driver's exact-version readback. The driver uses a recorded
in-process journal. Test durable journal recovery separately.

The separate opt-in target `pangrova_oss_dwio_qualification` builds the
full linked Native runtime. It generates two actual Parquet generations,
serves original/current fixture versions over loopback TLS, and reads the
original retained Iceberg and Paimon whole-file shapes with the official OSS
SDK and Velox DWIO. Wire-byte counts must match the task's joined read
counters. Configure a test build with `PANGROVA_LINK_OSS_READER=ON` and run
`cmake --build build --target pangrova_oss_dwio_qualification`. This is a
qualification target, not public task admission or a real-cloud verdict.

The same isolated range qualification also streams two immutable versions of
one artifact through the shared artifact-generation route and existing task
and credential owner. The provider uses the official signer, the caller owns
only 4 MiB of scratch, and the independent fixture checks exact original
version, every requested byte, complete SHA-256, and final accounted calls.
Private output is not publishable until the digest and final checkpoint pass;
this is not admission for public artifact reads, writes, retention or GC.

## Production gates and dependency compatibility

The TLS fixture opens overlapping readers on separate threads and destroys
them in a different order over two SDK lifetimes. It checks the official SDK
initialization state after each release, exercises rejection of an externally
owned SDK, and completes a verified TLS connection on an independently owned
libcurl handle after the readers close.

The qualification and opt-in Worker targets compile the same provider and use
the same pinned SDK. In the opt-in Worker, the scoped source reader factory
opens the signer for an exact OSS split after validating the local tenant and
route. The default Worker requires an explicitly supplied provider.

The official [OSS SDK overview](https://www.alibabacloud.com/help/en/oss/developer-reference/overview-63/)
does not list a supported Rust SDK; C++ V2 is still described as preview in
the [release notes](https://www.alibabacloud.com/help/en/oss/release-notes).
Use the verified stable C++ release for this component. A full Worker must
link a pinned hermetic SDK against the **same** libcurl/OpenSSL as Velox,
coordinate SDK global curl initialization/shutdown and symbol visibility,
and qualify the locked Linux and macOS ABI. Do not import a second TLS
library, SDK HTTP retry path or global shutdown owner simply because an
isolated system-link test passes.

The private typed route now represents CNAME separately from path-style and
virtual-hosted addressing. Alibaba's [SDK guidance](https://www.alibabacloud.com/help/en/oss/user-guide/oss-sdk-quick-start)
requires a custom domain for certain mainland-China users. Legacy path/virtual
scope digests retain the v1 framing; explicit CNAME uses a distinct v2 scope and
requires a literal HTTPS DNS origin. The loopback fixture verifies three actual
historical CNAME GETs with full official V4 signature and unchanged budget. This
is component qualification only; do not reinterpret an existing route or its digest. Full real OSS and S3
cloud TLS/versioning, credential lifecycle, actual distributed DWIO and
Lance/Paimon/Iceberg integration, cache identity, cancellation/drain,
resource limits, connection pooling/retry accounting, performance/long-soak,
and independently proven write/commit/GC semantics are still required
before public activation. A successful GET does not prove versioned
overwrite CAS, multipart fencing, retention or deletion authority.


The shared call-entry lifecycle probe also runs on its own, without provider
SDKs, protobuf, or the Native engine build:

```bash
c++ -std=c++20 -O2 -Wall -Wextra -Werror -I../../src \
  lease_call_start.cc ../../src/engine/resource/TaskObjectReadBudget.cpp \
  ../../src/engine/resource/storage/lease/StorageReadLease.cpp \
  -pthread -o /tmp/lease-call-start-probe
/tmp/lease-call-start-probe
```

From this qualification directory, it exercises the actual task/credential
owner with ordinary multirange cancellation, expiry, credential rotation and
joined completion. A call whose start already won before stop/revoke keeps
its real returned-byte evidence. A subsequent call must win the same owner
fences before entering the provider. A shared exact range reservation
authorizes at most one backend call; the task owner also supports serial
multi-range calls, never overlapping unsettled calls within one attempt.

## Hosted component and provenance

The existing Linux Native platform workflow explicitly builds
`pangrova_oss_range_qualification` after the hermetic Native CMake configure.
Both standalone and hosted paths consume `sdk-source.lock`: the exact official
checkout is validated before extracting its committed source archive. The
hosted probe links the existing canonical `pangrova_proto` target and the same
selected Native curl/OpenSSL targets, rather than a second protobuf or
transport toolchain. The standalone range, lifecycle, CNAME, cancellation,
bounded-read and lease fixtures must all pass before the artifact is created.
A failure fails the normal Native job; default Worker linking and existing
Native tests are unchanged.

The same-run `native-oss-sdk-<platform>` artifact contains committed source
archive, actual SDK headers/archive, built probe and link map, explicit
toolchain/protocol/transport provenance (including SDK compile commands
and verification of its selected curl/OpenSSL inputs), fixture log, and
SHA-256 manifest. Downloaders must validate the selected run's repository,
commit and artifact digest, followed by every entry of the internal manifest;
a different run or copied archive is not equivalent qualification.
The benchmark and ELF artifact record cover Linux only. It does not qualify a shared
Worker process SDK lifecycle, production Native linkage, macOS, or actual cloud
operations, and does not change public OSS admission.

## Joined native owner callback fixture

The optional `PANGROVA_JOINED_OWNER_FIXTURE_LINK_ARGS=/absolute/link-args.txt`
output on `run.sh` publishes a test-only static archive and its exact linker
arguments after all existing qualification gates pass. It reuses the same
pinned OSS SDK archive, canonical generated protobuf and scoped read owner;
no production provider registration or new SDK graph is added. The existing
modern SDK proof graph may use these link arguments for its explicit fixture
feature. The ordinary Iceberg callback returns actual historical metadata and
bounded joined ranges under its original owner. The same opt-in archive
also provides a selected Lance ABI23 fixture: its local SDK-file and isolated
versioned-S3 variants use the actual original Worker StorageReadLease and
retained scoped reader. The actual S3 variant shares one original storage
context, checks the host lease before/after selected output, and joins
the same SDK cursor. These are private qualifications, not a public Worker
task or newly admitted catalog route.

The same `stable_fixture.py` and `lifecycle_fixture.py` support an explicit
`<test-executable> joined-owner <test arguments>` invocation. The first asserts
exactly two signed historical HEADs and one GET. The latter writes a local
readiness marker only after the real signed delayed GET reaches the server
and its first body byte is sent, then asserts exactly one HEAD and one GET
with no post-cancel provider calls. The caller owns and drains callback tasks
before destroying its single C++ owner. Default fixture assertions and hosted
gates are unchanged.
