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
