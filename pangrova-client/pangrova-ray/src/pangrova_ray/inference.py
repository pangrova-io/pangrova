"""Small application-side inference example; not a model registry or sink."""
from __future__ import annotations

import numpy as np
import pyarrow as pa

from .source import ORDINAL

PREDICTION = "prediction"


def linear_inference_batch(block: pa.Table, *, feature: str = "feature",
                           use_gpu: bool = False) -> pa.Table:
    """Example bounded affine model preserving exact materialized sample identity.

    Weights 2.0 and bias 1.0 are explicit demo model parameters; production
    applications supply their own model and output transaction. This function
    has no side effects and Ray may replay it.
    """
    if (not isinstance(block, pa.Table) or block.schema.names.count(ORDINAL) != 1
            or block.schema.names.count(feature) != 1 or feature == ORDINAL
            or PREDICTION in block.schema.names or type(use_gpu) is not bool):
        raise ValueError("Expected an original ordinal and unique numeric feature")
    identity = block[ORDINAL]
    values = block[feature]
    if identity.type != pa.int64() or identity.null_count or not pa.types.is_floating(values.type) or values.null_count:
        raise ValueError("Inference requires exact int64 identities and nonnull floating inputs")
    if block.num_rows > 1024 or block.get_total_buffer_size() > 1024 * 1024:
        raise ValueError("Example inference batch exceeds its fixture bound")
    x = values.to_numpy(zero_copy_only=False).astype(np.float64, copy=False)
    if not np.all(np.isfinite(x)):
        raise ValueError("Inference fixture contains non-finite values")
    if use_gpu:
        import torch

        if not torch.cuda.is_available():
            raise RuntimeError("GPU inference requires an assigned CUDA device")
        with torch.inference_mode():
            tensor = torch.tensor(x, device="cuda", dtype=torch.float64)
            score = (tensor * 2.0 + 1.0).cpu().numpy()
    else:
        score = x * 2.0 + 1.0
    if not np.all(np.isfinite(score)):
        raise ValueError("Inference result is not finite")
    return pa.Table.from_arrays([identity, pa.array(score, type=pa.float64())], schema=pa.schema([
        pa.field(ORDINAL, pa.int64(), nullable=False), pa.field(PREDICTION, pa.float64(), nullable=False),
    ]))
