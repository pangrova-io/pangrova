package org.pangrova.connector.api.enums;

/** Qualified use of an immutable connector snapshot under a durable retained owner. */
public enum RetainedSnapshotUse {
    DIRECT_READ,
    MATERIALIZATION_INPUT
}
