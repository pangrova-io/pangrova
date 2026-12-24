# Canonical Meta Worker Registry wire qualification

The inputs are regenerated directly from the one product `meta_service.proto`, with its actual imported `meta_types.proto` and `meta_peer.proto`. This fixture does not declare another schema. The Java oracle independently encodes original canonical typed Worker intent and registration bytes. The Rust oracle validates the same generated requests against the actual current Meta protocol `WorkerIntent`, `WorkerRegistrationRecord` and `WorkerLeaseRecord`, verifies the exact original static/lease digest join, and checks presence and exact typed response/request shape. All seven mutations, receipt lookup, Get, List and Watch are represented. The 50 compact byte identities (22 accepted and 28 rejected) and the two additional strict raw unknown/duplicate-oneof refusals are checked using the fixed generated Java/Prost versions. The synthetic inventory and cursor seal fixture values are **not** valid actor admission or credentials. Actual full original capability validation, enrolled authenticated actor/role, current directory/ReadIndex, server cursor expiry and same-owner commit remain independent product requirements.

Run `run-registry-wire-probe.sh` with the pinned compiler/runtime and actual current product Meta protocol Rust library from the same source, in a new empty output directory. Existing R0 lock and explicit dependency paths are checked; no private raw fixtures or generated classes belong in source control. Soft telemetry is intentionally absent from this durable Registry schema; its original test-only fixture must not be mistaken for a production second protocol and remains separately qualified until the actual non-Raft path is established.

Current actual root integration replay used the exact same Worker model and
canonical root proto: 50 generated reciprocal vectors plus 2 strict raw.
The full root descriptor gate is 24e3abf8983d70b9f81bfe0a0cdbbc31bdfe3bbb1a9625a6ae4de400f827558c;
original v2 descriptor and prior Anchor/Worker fixture encoded payloads unchanged.

The existing 50 reciprocal vectors remain a historical typed Registry fixture
under the exact pinned original R0 codegen selection; the added internal
Worker telemetry certificate check and initial-root peer Ack have distinct
current service/owner qualification, not an implied result from those vectors.
