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
    # Native Daft keeps a global limit above its local ScanTask limit
    # because PyDataSourceWrapper.can_absorb_limit is false. We preserve
    # the original source roster; only native execution applies the prefix.
    if any(getattr(pushdowns, key) is not None for key in
           ("partition_filters", "aggregation")):
        raise NotImplementedError("Dataset partition/aggregate pushdown not qualified")
    if pushdowns.limit is not None and (type(pushdowns.limit) is not int
            or not 0 <= pushdowns.limit < (1 << 63)):
        raise ValueError("Native Dataset limit must be a nonnegative bounded integer")
    if pushdowns.filters is not None and not callable(getattr(pushdowns, "filter_required_column_names", None)):
        raise NotImplementedError("Native Dataset residual predicate unavailable")


def native_scan_columns(original, pushdowns):
    """Exact authorized scan input for Daft's native residual evaluator.

    Pinned 0.7.26 read_pyfunc_into_table_iter applies its ScanTask filters
    before materialized-schema projection. A task must preserve the predicate
    fields even when the final requested output omits them. We neither evaluate
    a second expression nor claim Pangrova server-side predicate pushdown.
    """
    require_supported_pushdowns(pushdowns)
    output = projected_columns(original, pushdowns.columns)
    if pushdowns.filters is None:
        return output
    try:
        required = pushdowns.filter_required_column_names()
    except Exception as failure:
        raise NotImplementedError("Native Dataset residual predicate columns unavailable") from failure
    if (type(required) is not set or any(type(name) is not str for name in required)
            or not required.issubset(original)):
        raise ValueError("Predicate references columns outside the authorized selection")
    wanted = set(output) | required
    return tuple(name for name in original if name in wanted)
