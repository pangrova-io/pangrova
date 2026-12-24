# S05 strict raw Meta gRPC qualification
This isolated probe uses the **single canonical product Meta v1 protocol**, official pinned Tonic 0.14.11 code generator with `codec_path`, Prost 0.14.6, Rust 1.98.1, protoc 36.2 and the verified R0 lock. The generated client and server use the one actual product raw-byte canonical codec from meta-protocol, with the original 16 KiB Anchor read method bound on the sole current ExecutionOwner service before generated object admission; there is no default-Prost fallback. The actual local mTLS connection accepts the canonical typed and raw request, rejects unknown outer/nested fields, duplicate same/different field and route, nonminimal key, reordering, truncation and length overflow before handler invocation, rejects missing or wrong TLS identity, and accepts a subsequent canonical request. The test handler always returns **Unavailable**: this is not authenticated application actor/tenant authorization, a consensus read barrier, or a live Meta response.

Run `bash run-raw-grpc-probe.sh` with the pinned verified R0 runtime/codegen dependencies provided via the named environment variables in the runner; `PROTO_ROOT` points to the root `pangrova-protocol/src/main/proto`, not a copied descriptor. `OUT` must be empty. No generated sources, certs/keys, binary, registry or logs are committed. The runner creates and removes only its own ephemeral test certificates. Transport max encoded/decoded message sizes and strict codec limits are both enforced. Semantic admission and actual authorized fresh ReadIndex on the same selected StateMachine remain separate required gates; no runtime activation.

Current canonical-root replay: real pinned local mTLS probe passed 1/1; no actor or Raft claim.

The original local TLS result is from the exact historical R0 dependency selection
(47b81c7b…); it is not the current AWS-LC linked-provider qualification. The
current product transport uses the separate official locked workspace gate; no
old runtime path or duplicate canonical decoder remains in this fixture.
