# V17 actual typed storage and state-machine qualification (temporary harness)

This is one qualification-only Cargo harness, not a production workspace,
new service, deployed authority, fallback or second implementation. Each
package [lib] path references the actual intended source under
pangrova-metastore/pangrova-metastore-server/crates: pure typed meta-protocol,
actual four-CF meta-storage, and actual meta-raft codec, log and state machine.
No duplicate source is maintained here. Retire the temporary manifests when
the original product workspace is activated; no old runtime/codec is supported.

Previous exact source b0b1f2c356742db8df83559dd2b3f093f311922c really completed
the linked Linux x86_64 storage/log qualification in GitHub job 159474252512,
artifact 17771989550, actual 27/27 zero failed/ignored/filtered and all 12
mandatory named tests. That evidence predates this combined successor.

The successor uses the same approved R0 registry lock subset: exact
92 registry packages and 88 selected Linux archives independently
checksum-verified. The new state snapshot artifact code uses the already
approved sha2 package; no new registry package or provider. Exact selected
Rust 1.98.1, OpenRaft 0.10.2, RocksDB 0.25.0/static native source11.8.1.

Run:
cargo test --manifest-path .pangrova/metastore-v17/qualification/actual-store/Cargo.toml --locked --workspace --lib --no-fail-fast -- --test-threads=1

Requires genuine linked native RocksDB and libclang headers. The single
Linux hosted job executes all actual library tests. The gate checks every
named directed physical/typed/native/ApplicationSuite test exactly once.
The actual unmodified upstream Storage Suite result is printed separately
and a failure of either suite or Cargo fails the entire gate. This suite
contains direct sparse state-machine setup for recovery scenarios; V17
production actual strict initial-zero/contiguous committed apply remains
mandatory. If the upstream fixture contract conflicts, preserve the actual
reported failure and resolve only via explicit genuine fixture provisioning,
not by weakening production or skipping applicable tests.

The actual ApplicationSuite fixture uses an independently specified
legitimate canonical typed initial snapshot installed through ordinary
StateMachine.install_snapshot: route, clock, anchor, index and receipt budget.
Membership then RenewOwned opA, exact replay, conflicting opA, opB, and
capacity NotAdmitted opC are applied via actual sole owner; independent
expected full logical records and responses include exact receipt deadlines,
count/bytes and deterministic clock floor. No raw state bootstrap.

Local successor evidence: exact selected compiler production/test metadata
for all intended crates with -D warnings zero, pure model17/17, physical
identity/batch/private-path8/8, independently expected application oracle
plus actual codec5/5, actual qualification input/result parser3/3. The
concrete linked state machine/snapshot/official suites in this successor
remain unrun locally; actual hosted outcome is required. None of this
establishes multi-node, production service readiness or migration cutover.
