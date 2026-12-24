"""Pinned Daft 0.7.26 source schema pruning, without an alternative reader."""


def projected_columns(original, requested):
    """Resolve optimizer requested columns against the already authorized schema.

    Daft's push_down_projection.rs prunes output_schema in source-field order,
    regardless of the order of the required-columns set supplied to the source.
    A zero-column scan could mean count; never invent rows for that request.
    """
    if requested is None:
        return original
    if (not isinstance(requested, (list, tuple)) or not requested
            or any(type(name) is not str for name in requested)
            or len(set(requested)) != len(requested)
            or not set(requested).issubset(original)):
        raise ValueError("Projection must be a nonempty subset of the authorized selection")
    wanted = set(requested)
    return tuple(name for name in original if name in wanted)


def require_supported_pushdowns(pushdowns):
    # For 0.7.26, the optimizer may discard Filter when no strict residual
    # provider is implemented. These operations must never be ignored.
    if any(getattr(pushdowns, key) is not None for key in
           ("filters", "partition_filters", "limit", "aggregation")):
        raise NotImplementedError("Dataset predicate/limit/aggregate pushdown not qualified")
