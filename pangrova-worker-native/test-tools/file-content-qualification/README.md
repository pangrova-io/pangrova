# Native file-content qualification

Run `./run.sh` on Linux with a C++20 compiler and OpenSSL development libraries.
The test compiles the same `FileContentIdentity` source used by Native artifact
writers. It verifies an actual 96 MiB file against an independent SHA-256 golden
using 64 KiB scratch, rejects ordinary read/EOF I/O failures and changed source
length/content, and preserves the original opened file across rotation of its
name. A short backend-returned range cannot enter the content digest as success.
The exact range stream used by the immutable artifact cache also checks actual
bounded local ranges against this identity, admits each payload exactly once,
and keeps the original task drain owner through local verification and output.
It verifies cancellation after a joined read, after the final consumed range,
and during warm verification, without treating cancellation as corrupt content.

The common admitted-range helper used by scoped artifact materialization and
task-file verification reserves the entire original payload once. The 96 MiB
component test also materializes a versioned Native artifact through its
production scoped storage SPI into a second actual disk file, verifies its
digest and counts every joined physical range. The small 128 KiB + 17 byte
verification exercises the same whole-file reservation: success, cancellation
and a genuine truncated response retain the original reservation and actual
joined-call accounting. Run
`./run.sh whole-verification` for only this small fixture.

This is a local component qualification, not a provider write/commit,
Native/Velox integration, or cloud performance claim. Unconfirmed physical
provider objects remain subject to existing authoritative recovery and GC rules.

The shared prepared original artifact writer also consumes the same opened
64 MiB physical local member using exactly one task-owned payload allocation.
The fixture verifies the independent SHA-256 golden, writes identical binary
content to a local sink, and checks both joined C++ borrowing and ABI owner
transfer/release retain the original pool until consumption completes. An
insufficient task allocation grant and an ordinary larger member do not
enter this unchanged single-PUT preparation contract. Run
`./run.sh prepared-upload` for this component. The actual Native S3/OSS provider
implementations use this common owner, but the local sink does not qualify
a real provider, the pinned Rust/C++ SDK, or a streaming multipart upload.

The common sequential payload reader is used by both the existing Native
single-PUT preparation and local artifact streaming copy. The qualification
also reads the 96 MiB original in 13 ordered joined windows with one
8 MiB-minus-17-byte task allocation, writes a separate actual file, and
verifies exact total bytes, final digest and clean EOF. These are input-side
streaming guarantees only; no Native multipart provider operation or larger
public single-PUT limit is qualified.

The same actual 96 MiB sequential transfer checks task liveness before and
after each joined 64 KiB window and at final digest confirmation (3,074
checks). An ordinary stop before the fourth window consumes exactly the
first three windows; neither source nor sink advances further. The Native
artifact writer forwards that checkpoint from index build/reduction tasks and
does not treat a stopped task as a provider-create retry. The separate hosted
Velox writer test exercises ordinary local publication and existing-object
verification with the same checkpoint.

This does not make the generic unversioned filesystem output atomic: a failed
or stopped final-path write can leave an unconfirmed partial target. That
target is neither a successful receipt nor automatically safe to remove or
overwrite. Provider-specific exclusive atomic publication, physical recovery
and the original version-aware multipart receipt remain separate
qualifications.
