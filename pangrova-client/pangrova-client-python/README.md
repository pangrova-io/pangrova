# Pangrova Python SDK

The Python client uses Coordinator REST API version 2 and its published Arrow
Flight result tickets. The base wheel has no runtime dependencies; install its
`arrow` extra for query results and SQL catalog discovery.

```sh
python -m pip install './pangrova-client/pangrova-client-python[arrow]'
```

```python
import os
from pangrova import Client

with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    client.server_info()
    query = client.submit("SELECT ?", [42])
    with query.batches() as batches:
        for batch in batches:
            print(batch)
        assert batches.terminal_status.state == "FINISHED"
```

`Client.submit` supports positional value parameters using the Pangrova SQL
lexer and typed literals. Use `SqlArray("VARCHAR", ["label", None])` for an
explicitly typed ordinary array, including nested arrays and empty arrays.
`datetime.time` binds as a microsecond-precision SQL TIME. The SDK does
**not** create a server-side prepared statement. A result stream can only be opened once; successfully reaching
Flight EOF is followed by a Coordinator terminal check. An abandoned iterator
does not claim a query succeeded. Use `query.cancel()` then
`query.wait("DRAINED")` when physical release evidence is needed. A managed
Query's `close()` raises if logical cancellation is unconfirmed; a later
explicit close on that same handle can retry cancellation while the Client
remains open. It does not replay SQL or establish physical drain.

See the repository's [Python SDK guide](../../docs/getting-started/clients/python.md)
for authentication, SQL/session/query-control, client parity and local validation.
The same guide links the governed FILE/Stage and immutable Dataset readers.
PyTorch and other training frameworks are optional application integrations,
not SDK runtime dependencies.

For a release-qualified stable physical Dataset, `pangrova.dataset_physical.read_physical_dataset_page`
streams checked Arrow batches into a caller-owned uncommitted draft with
`schema(schema)` and `append(batch)` methods. It returns a candidate checkpoint
only after the original Flight stream reaches terminal FINISHED and its read
close is acknowledged. Publish the draft and checkpoint atomically in your own
application; discard the draft on any failure. No page-sized tuple, automatic
checkpoint commit, or training framework dependency is required.

For a release-qualified single-source Lance S3 Dataset, use
`pangrova.dataset_blob.read_dataset_blob_window` to read one exact historical Blob
window. Supply the immutable Dataset manifest, direct column name, source stable
row ID, offset and length. `DatasetBlobCell.data` is `None` for a NULL cell,
`b""` for an empty window, or immutable bytes. A window is limited to 64 KiB;
retention, source permissions and release qualification are enforced by the
Coordinator. This is the bounded REST read, not a Flight page.

For standard Arrow supply to numeric training consumers, see the external
[PyTorch example](../../examples/python/pytorch_arrow.py) and
[JAX example](../../examples/python/jax_arrow.py). They own framework-specific
tensor conversion and preserve the SDK's immutable Dataset and stream lifetime.
The fixed-rank PyTorch resume example uses the original application SQLite
checkpoint CAS and immutable assignment, not a separate JSON cursor store.

### Fixed tensor columns in retained Dataset snapshots

Install the optional tensor dependencies with `pip install 'pangrova[tensor]'`. A
published snapshot can opt in to fixed, uncompressed, C-order arrays. Its
original Dataset SQL projection must physically produce a `VARBINARY` field.
For a two-by-three depth image, include this fragment in the Dataset definition:

```json
{
  "schema": {"depth": "VARBINARY"},
  "tensor_columns": {
    "depth": {
      "dtype": "uint16", "shape": [2, 3], "axes": ["height", "width"],
      "byte_order": "little", "unit": "mm"
    }
  }
}
```

The server checks the shape, axis order, byte-width bounds and compiled schema,
and returns the descriptor with the exact published version. Reading uses the
ordinary authenticated Dataset REST and Arrow Flight stream:

```python
from pangrova.dataset_client import get_snapshot_dataset_manifest, iter_dataset_tensor_batches

with client_factory() as client:  # the same authenticated Client factory used for other Dataset reads
    manifest = get_snapshot_dataset_manifest(client, "lake", "training", "rgbd", 1)

with iter_dataset_tensor_batches(client_factory, manifest) as batches:
    for _, _, columns in batches:
        for depth in columns["depth"]:
            if depth is not None:
                print(depth.shape, depth.dtype)
```

The tensor reader verifies the same published descriptor and each Arrow buffer
length before handing out a read-only NumPy view. SQL NULL is still `None`;
a valid zero-extent tensor is an array, and numeric zero is still a value.
A snapshot has no stable row ordinals. The server does not inspect all cell
values at publication or convert endianness; variable-length tensors,
compressed data, and external blobs use separate contracts.
