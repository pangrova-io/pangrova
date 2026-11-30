# Native OSS exact-range qualification

This Linux suite exercises the Worker-local `OssRangeReader` with the **actual
generated task contract**, the pinned [official OSS C++ SDK 1.10.1](https://github.com/aliyun/aliyun-oss-cpp-sdk/tree/c42600fb0b2057494ae3b77b93afeff42dfba0a4)
as V4 signer, and libcurl as bounded HTTPS transport. The suite builds the same
source a Native adapter would use: there is no second signer or range reader
in the test. It does **not** register OSS as a supported public Worker backend.

## Run

Install Git, a C++20 compiler, CMake 3+, Ninja, Python 3.9+, OpenSSL including
the CLI, TLS/async-DNS libcurl 7.85+ development files, pkg-config and matching
protoc/C++ protobuf development files. Run `./run.sh`. You can set
`QUALIFY_CACHE`, `CMAKE_BIN`, `NINJA_BIN`, `PROTOC_BIN`, `CXX`, `JOBS` and
`PKG_CONFIG_PATH`. No cloud account or credentials are needed. The SDK builds
from its exact Git archive into the cache. The deprecation exception applies
only to the pinned SDK; first-party C++ builds with `-Wall -Wextra -Werror`.
Regenerating current messages with a system compiler is a component check,
**not** a substitute for the pinned full Worker build.

## Authority and limits

* Select exactly one Worker-local authority matching the authenticated tenant
  and catalog revision, incarnation and fingerprint of an admitted task split.
  Require typed OSS settings and a normalized OSS warehouse. The returned
  immutable object handle retains that scoped session and a warehouse-relative
  key, opaque non-null version and expected object length. No per-read endpoint,
  signer or credentials can be supplied. The SDK is restricted to signing;
  SDK network I/O and ambient SDK logging are disabled.
* One shared lease caps calls and the **sum of bytes in flight** across objects.
  Saturation returns BUSY before signing or issuing a GET, instead of buffering
  requests. Credit stays held through physical local transfer completion.
  Borrow the caller's destination exclusively until return; a failed read does
  not publish bytes and erases any partial write. Every admitted range also
  charges the existing Native task-wide cumulative read budget. Share the
  same budget object from the admitted Worker task across credential leases,
  metadata and payload adapters; never derive a second budget from a split.
  Budget exhaustion fails before signing/network entry. Failure is charged
  at admission and only exact completion records returned bytes. The
  per-lease in-flight cap is not a global process-memory ceiling.
* Bound a positive range by the expected object length, 8 MiB, the caller's
  deadline, admitted task deadline, lease expiry and 60 seconds. Nonempty transfers need at least
  one whole second remaining for V4 signing. Pin the SDK-produced origin, TLS
  chain and host. Path-style and virtual-hosted addresses are distinct. There
  is no proxy, netrc, redirect, connection reuse, automatic retry or implicit
  move to the latest version. The presigned URL stays in memory and must
  never appear in a receipt or a diagnostic.
* Before admitting any body, require status 206 and one exact Content-Length,
  Content-Range including total length, and version ID. Limit response headers
  to 16 KiB; reject transfer encoding, nonidentity content encoding and invalid
  framing. Unexpected full-object and error responses are aborted at headers,
  not accumulated or drained.
* Retire individual leases on rotation. The common TaskObjectReadBudget
  cancellation/drain fence also stops all attached credential generations,
  and includes their completed accounting when it returns. Neither fence
  establishes remote deletion rights.
  The qualified subset excludes ambiguous URI spellings, encoded separators,
  raw percent signs in keys and unsupported endpoints such as IPv6 literals.

## Evidence and exclusions

The server uses a new self-signed loopback TLS certificate and synthetic STS
credentials. It inspects V4 field shape, region, version identity, addressing
and exact intervals. **It does not authenticate signatures as Alibaba OSS
would.** Seventeen protocol requests cover valid paths, wrong range/version/
size, missing trust, malformed status/framing, denied access and truncation;
TLS failures do not count as HTTP requests. The successful 4-byte tail is from
a **logical** 128 GiB + 5 byte object, not a large-file throughput claim.

Two coordinated TLS lifecycle runs keep a response open. A second call cannot
enter the saturated lease, a rotated STS session shares the same cumulative
task budget, a previously admitted non-OSS operation spends that budget, and
exhaustion rejects further reads before any request reaches the service.
Credential revocation alone drains its old operation; common task cancellation
instead stops both old and current generation. The final statistics count
both the exact returned bytes and the unsuccessful active request, and a
separately stalled request stops at its deadline. Another fixture reads a **real 64 MiB file** in 1 MiB and 8 MiB ranges,
with SHA-256 verification on each of three passes per size. Reported throughput
includes signing, TLS handshakes, GET and hashing; RSS is client-only. Repeated
reads are cache-warm at concurrency one, not cloud or format benchmarks.

Activation still requires the pinned Native/JNI build, scoped Velox/Lance
integration, verified task-owner/lease construction and memory accounting, credential renewal, actual S3 and OSS
provider and format lifecycle tests, multipart recovery, exact retention/GC
proofs, performance and soak. A versioned OSS write is not S3 conditional
create; do not infer CAS from a successful GET or use HEAD followed by PUT.
