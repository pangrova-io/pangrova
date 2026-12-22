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
| [`src/schema`](src/schema), [`src/realtime`](src/realtime) | Schema identity and the durable event log |
| [`src/storage`](src/storage) | Lance-specific SDK adapters to original Worker-owned reads; generic provider transport stays in the Native filesystem module |
| [`sdk-tests`](sdk-tests), [`src/qualification`](src/qualification) | Independent SDK qualification, not a production path |

Build the single sealed archive with `./pangrova-lance/bin/build-lance-ffi.sh`
from the repository root. See the [developer guide](../docs/contributing/developer-guide.md)
for the pinned toolchain and the Native/Java integration checks.
