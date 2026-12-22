package org.pangrova.coordinator.maintenance.enums;

/** Physical GC capability domains. */
public enum GcDomain {
    /** Index files and metadata. */
    INDEX,
    /** Materialization physical generations. */
    MATERIALIZATION,
    /** Governed FILE namespace entries. */
    FILE,
    /** Table-format snapshot retained sets. */
    SNAPSHOT,
    /** Drained materialized Training Dataset export revisions. */
    DATASET
}
