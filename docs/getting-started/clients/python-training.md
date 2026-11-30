---
title: "Python Dataset reader"
description: "Stream immutable versioned Dataset ranges with Arrow"
---

# Python Dataset reader

Install the Python SDK's `arrow` extra. The SDK provides authenticated,
manifest-bound ordinal ranges, column projection and bounded page planning.
External frameworks own distributed worker assignment, shuffle, batching,
prefetch, training checkpoints and model state.

The current server exposes the published artifact-backed version lifecycle
through its Training Dataset SQL and REST contracts. The SDK presents a
framework-neutral range interface; it does not install or import PyTorch.

```python
import os
from pangrova import Client
from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest, iter_dataset_range

def connect():
    return Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"])

with connect() as client:
    manifest = get_materialized_dataset_manifest(client, "lake", "analytics", "samples", 1)

if manifest.row_count:
    request = DatasetRangeRequest(manifest, 0, manifest.row_count, ("id",))
    with iter_dataset_range(connect, request) as batches:
        for start, stop, batch in batches:
            # Hand the Arrow RecordBatch to the external consumer.
            print(start, stop, batch)
            # Persist stop only after the application's own processing succeeds.
```

A caller may assign independent nonoverlapping half-open ranges to its
framework workers. Save the immutable manifest identity, projection and next
ordinal in application-owned state. Resume only after matching the saved
identity, using the saved ordinal as the new range start. The SDK neither
acknowledges consumer processing nor transparently retries expired tickets.
Delivery is not an exactly-once processing guarantee.

Each bounded page obtains a fresh Client from the supplied factory and
reauthorizes planning and opening. The server chooses the page boundary based
on the complete storage object sizes, not an assumed row size. The SDK
validates the exact range echo, projection, count and final Flight EOF.
Closing the context early releases its exact read ID. Close acknowledgment
does not assert physical drain or object deletion.

Local tests verify real loopback HTTP/Flight protocol behavior. A deployed
same-revision acceptance run is separately required; see
[Live Python SDK acceptance](python-acceptance.md).
