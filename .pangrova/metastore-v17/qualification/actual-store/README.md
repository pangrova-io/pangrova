# V17 actual S08 typed storage qualification (temporary harness)

This is one **qualification-only Cargo harness**, not a production workspace,
new service, deployed storage authority, fallback, or second implementation.
Each package [lib] path references the actual intended source under
`pangrova-metastore/pangrova-metastore-server/crates`: the pure typed
meta-protocol model (no OpenRaft dependency), actual four-CF meta-storage,
and actual meta-raft codec/log adapter. No source copies are maintained in
this harness. Retire the temporary manifests when the single actual product
workspace is activated after the design gates; do not maintain two workspaces.

The lock was derived from the already approved R0 lock by an offline Cargo
resolution, then verified using locked metadata: 92 registry packages all
exact version/source/checksum members of the R0 registry lock, with 88 actual
selected Linux x86_64 archives independently SHA-256 verified. The workflow
repeats the lock and actual archive checks and uses exact Rust 1.98.1,
OpenRaft 0.10.2, RocksDB 0.25.0 and its 11.8.1 static native source.

Run from the repository root:
```sh
cargo test --manifest-path .pangrova/metastore-v17/qualification/actual-store/Cargo.toml --locked --workspace --lib -- --test-threads=1
```
This requires a genuine linked RocksDB C++ build and libclang headers. The
one Linux hosted job checks all actual crate tests and exactly one pass
for each mandatory physical and concrete typed native test. Its scope
selection does not run duplicate native builds on unrelated synchronizations.
No product runtime or existing R0/Validation gate is changed.

Locally reviewed actual split: pure model 7/7 executed, physical identity/batch
6/6 executed, original actual selected writer concrete codec 11/11 executed
before the import-only model split, production/test metadata for all intended
crates with -D warnings zero, qualification input/result parser 3/3.
The concrete native log tests are genuine GroupDb+actual MetaConfig+sole typed
Entry codec with exact canonical durable bytes, independent vote and destructive
stream invalidation, zero/MAX IDs, actual callback success/error, reopen,
interior-hole quarantine, and membership/normal-command feature mismatch.
They have been typechecked but **not linked or executed locally**. Earlier
R0 native-library smoke on Linux is separate. Hosted linked results are still
required, and even a green result here does not qualify the full S08/S09
state machine, snapshots, service lifecycle, or official OpenRaft Suite and
ApplicationSuite. Those must extend this same actual source/qualification
path after the real typed application/snapshot adapter exists.
