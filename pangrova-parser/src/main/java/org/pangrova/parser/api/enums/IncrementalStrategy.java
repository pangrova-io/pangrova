package org.pangrova.parser.api.enums;

/**
 * User-selected incremental refresh strategy.
 *
 * <p>{@link #AUTO} asks the kernel to select among registered strategies for
 * the planned definition; every other value pins one strategy and fails closed
 * when the definition or connector cannot prove it.</p>
 */
public enum IncrementalStrategy {
    AUTO,
    APPEND_ONLY,
    PARTITION_REPLACE,
    AFFECTED_KEY,
    CDC
}
