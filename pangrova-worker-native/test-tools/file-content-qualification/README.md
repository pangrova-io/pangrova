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

The same range helper verifies a real 128 KiB + 17 byte staged file with a
prospective whole-file grant. A grant that previously read one prefix window
now performs zero reads; success, cancellation and a genuine truncated response
retain the original reservation and actual joined-call accounting. Run
`./run.sh whole-verification` for only this small fixture.

This is a local component qualification, not a provider write/commit,
Native/Velox integration, or cloud performance claim. Unconfirmed physical
provider objects remain subject to existing authoritative recovery and GC rules.
