# Pangrova Lance

The official Lance Rust SDK adapter for Pangrova Native. The public integration
contract is [the Lance C header](include/lance_c_ffi.h), linked by
[pangrova-velox](../pangrova-velox). It is not a Java connector or a standalone
query service.

| Start here | Responsibility |
| --- | --- |
| [`src/ffi`](src/ffi) | C ABI entry points, handles, and error translation |
| [`src/table`](src/table) | Accepted table membership and immutable snapshot session; related index, maintenance, mutation, and realtime operations |
| [`src/read`](src/read) | Bounded scans, stable row identity, projection, and Arrow output |
| [`src/write`](src/write) | Staging, physical writers, and exact publication candidates; no catalog authority |
| [`src/blob`](src/blob) | Blob descriptors, original-source reads, stage ownership, and retention |
| [`src/schema`](src/schema) | Persisted physical schema identity and versioned Arrow schema contracts |
| [`src/realtime`](src/realtime) | Durable event-log and MemWAL state; not a snapshot session or a C ABI endpoint |
| [`src/storage`](src/storage) | Lance-specific SDK adapters to original Worker-owned reads; generic provider transport stays in the Native filesystem module |
| [`sdk-tests`](sdk-tests), [`src/qualification`](src/qualification) | Independent SDK qualification, not a production path |

### Ownership at the domain boundaries

- The read and write domain names are intentionally paired: `read::managed`
  reads an accepted snapshot, while `write::managed` prepares a candidate.
  Only the existing catalog authority can publish it. Qualify these names
  with the domain when referring to them outside their implementation.
- [`table/snapshot.rs`](src/table/snapshot.rs) owns `SnapshotReadSession`.
  [`table/realtime`](src/table/realtime) uses a qualified session for reads
  and changes to accepted tables. Before any snapshot exists,
  `lance_ffi_realtime_event_initial_prepare` checks the normalized event
  schema and its primary key, then freezes the empty v1 transaction and
  manifest in memory under a combined 8 MiB maximum. The caller owns both
  buffers and releases each with `lance_ffi_buffer_free`. The catalog must
  accept the exact v1 objects before MemWAL initialization can prepare v2.
  [`realtime/event_memwal.rs`](src/realtime/event_memwal.rs) owns event-log
  state shared across operations. The C adapters in
  [`ffi/realtime`](src/ffi/realtime) grant no independent snapshot or
  storage access.
- [`ffi/index`](src/ffi/index) is the physical home of the index-control
  adapters. Rust declares those adapters under `table::snapshot` so they can
  use the same session-private checks. That is not a second index owner or a
  reason to widen the visibility of snapshot internals. Likewise,
  `ffi::storage` converts ABI handles and buffers; `storage::joined_owner`
  governs callback entry and drain, and the generic provider transport
  belongs to the separate Native filesystem crate.
- A normal archive build does not select the `qualification` feature.
  Historical fixture names under `sdk-tests` identify the SDK/corpus they
  qualify, not parallel production providers. Keep the public C symbols and
  versioned schema contracts stable when refining private names.

Build the single sealed archive with `./pangrova-lance/bin/build-lance-ffi.sh`
from the repository root. See the [developer guide](../docs/contributing/developer-guide.md)
for the pinned toolchain and the Native/Java integration checks.
