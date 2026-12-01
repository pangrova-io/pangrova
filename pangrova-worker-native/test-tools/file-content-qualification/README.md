# Native file-content qualification

Run `./run.sh` on Linux with a C++20 compiler and OpenSSL development libraries.
The test compiles the same `FileContentIdentity` source used by Native artifact
writers. It verifies an actual 96 MiB file against an independent SHA-256 golden
using 64 KiB scratch, rejects ordinary read/EOF I/O failures and changed source
length/content, and preserves the original opened file across rotation of its
name. A short backend-returned range cannot enter the content digest as success.

This is a local component qualification, not a provider write/commit,
Native/Velox integration, or cloud performance claim. Unconfirmed physical
provider objects remain subject to existing authoritative recovery and GC rules.
