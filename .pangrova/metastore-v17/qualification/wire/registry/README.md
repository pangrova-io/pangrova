# Canonical Meta Worker Registry wire qualification

The inputs are regenerated directly from the one product `meta_service.proto`, with its actual imported `meta_types.proto` and `meta_peer.proto`. This fixture does not declare another schema. The Java oracle independently encodes original canonical typed Worker intent and registration bytes. The Rust oracle validates the same generated requests against the actual current Meta protocol `WorkerIntent`, `WorkerRegistrationRecord` and `WorkerLeaseRecord`, verifies the exact original static/lease digest join, and checks presence and exact typed response/request shape. All seven mutations, receipt lookup, Get, List and Watch are represented. The 56 compact byte identities (24 accepted and 32 rejected) and the two additional strict raw unknown/duplicate-oneof refusals are checked using the fixed generated Java/Prost versions. The synthetic inventory and cursor seal fixture values are **not** valid actor admission or credentials. Actual full original capability validation, enrolled authenticated actor/role, current directory/ReadIndex, server cursor expiry and same-owner commit remain independent product requirements.

Run `run-registry-wire-probe.sh` with the pinned compiler/runtime and actual current product Meta protocol Rust library from the same source, in a new empty output directory. Existing R0 lock and explicit dependency paths are checked; no private raw fixtures or generated classes belong in source control. Soft telemetry is intentionally absent from this durable Registry schema; its original test-only fixture must not be mistaken for a production second protocol and remains separately qualified until the actual non-Raft path is established.

Current actual root integration replay used the exact same Worker model and
canonical root proto: 56 generated reciprocal vectors plus 2 strict raw.
The exact current Meta descriptor SHA-256 is c7764a0997af7fef8ebc16ace2b56b82fd5a86d1f3069af5bd032a9cf7ab7ed3;
original v2 descriptor and prior Anchor/Worker fixture encoded payloads unchanged.

The original 50 vectors retain their semantic assertions; six additional vectors prove explicit transport-fenced member/watch presence and historical lease preservation under root revoke. The current fixture remains under the exact pinned original R0 codegen selection; the added internal
Worker telemetry certificate check and initial-root peer Ack have distinct
current service/owner qualification, not an implied result from those vectors.
