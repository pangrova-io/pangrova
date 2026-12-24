# V17 R0 isolated dependency qualification probe

This test-only package uses the exact officially resolved Rust candidate libraries. It is not a Meta server, product Cargo workspace, or alternative storage implementation; do not ship it or use its test-only IDL as the product protocol. The proof is a local x86_64 host library/codegen/transport check. The lock must be generated afresh from the final actual production workspace when its crates/feature graphs are frozen, with exact approved candidate versions and checksums retained.

Requirements: Rust 1.98.1, official protoc 36.2 (set PROTOC), openssl, loopback permission.
Run `bash run-core-probe.sh` (actual equivalent direct commands passed two tests). The script generates ephemeral test-only CA and certificates in its own temporary directory. No credentials, private certificates, build artifacts, or external service are included. The test checks actual generated gRPC mTLS, exact uint64/bytes, no client cert and wrong certificate name rejections, and malformed digest request rejection; it does not establish product application authorization, Raft consensus, intergroup routes, or Java/Rust production wire.

Full host dependency resolution:
```
cargo metadata --locked --all-features --format-version 1 --filter-platform x86_64-unknown-linux-gnu
cargo tree --locked --all-features --duplicates
```
Actual local metadata resolved 156 host packages and verified 155 official registry archive SHA256s against lock; 16 other target lock packages not downloaded. The sanitized inventory records the actual features/graph and declared licenses, NOT an audited production SBOM. Exact native RocksDB sources were downloaded and checksummed, but no native C++ RocksDB build, durability test or OpenRaft storage suite has passed yet.

R0/S03 selected dependency native build, actual durable adapter smoke, both official OpenRaft Suite and ApplicationSuite on real RocksDB-backed adapter, four-platform release qualification, license/notice/advisory/SBOM gates remain mandatory. Do not substitute in-memory stores or upstream examples using RocksDB 0.22.0 to claim selected 0.25.0 qualification.
