package org.pangrova.scheduler.api.enums;

/**
 * Structural defects a stage DAG can carry, so an operator sees which rule failed.
 */
public enum StageGraphDefect {
    MISSING_STAGE_ID,
    DUPLICATE_STAGE_ID,
    UNDECLARED_DEPENDENCY,
    DUPLICATE_DEPENDENCY,
    SELF_DEPENDENCY,
    OUTPUT_NOT_SINK,
    CYCLE
}
