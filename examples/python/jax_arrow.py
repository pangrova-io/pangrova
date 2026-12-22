"""Optional JAX consumption of the SDK's ordinary Arrow RecordBatchReader.

Install JAX separately. The application owns model inputs, device placement,
sharding and checkpointing. No training framework is a Pangrova dependency.
"""

from contextlib import closing, contextmanager

from pangrova.dataset_client import open_dataset_record_batch_reader
from arrow_numeric import dense_column


@contextmanager
def numeric_dataset_batches(client_factory, selection, columns, *, timeout=None, device=None):
    """Borrow ordered batches for an explicit range or ordinary snapshot.

    This example does not invent stable ordinals for snapshots or automatically
    acknowledge training progress. For application-managed ordinal checkpoints,
    use iter_dataset_batches with an exact materialized range instead.
    """
    import jax

    columns = tuple(columns)
    if not columns or len(set(columns)) != len(columns):
        raise ValueError("Choose unique numeric input columns")

    def place(values):
        # Default 32-bit JAX mode must not silently truncate data-layer int64
        # identifiers, timestamps represented as integers, or float64 values.
        if values.dtype.itemsize == 8 and not jax.config.x64_enabled:
            raise ValueError("Enable the application's JAX x64 policy before reading 64-bit numeric values")
        result = jax.device_put(values, device=device, may_alias=False)
        if result.dtype != values.dtype:
            raise ValueError("JAX dtype differs from the original Arrow values")
        # Complete transfer before releasing the leased Arrow batch.
        return result.block_until_ready()

    with open_dataset_record_batch_reader(client_factory, selection, timeout=timeout) as reader:
        def batches():
            for batch in reader:
                result = tuple(place(dense_column(batch, column)) for column in columns)
                del batch
                yield result

        with closing(batches()) as stream:
            yield stream
