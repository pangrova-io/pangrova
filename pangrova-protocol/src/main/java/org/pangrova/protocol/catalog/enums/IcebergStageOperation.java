package org.pangrova.protocol.catalog.enums;

/** Operations of the Iceberg maintenance stage exchange. */
public enum IcebergStageOperation {
    OPEN, ACTIVE, GROUP, RESERVE, START, ACKNOWLEDGE, OBSERVED, CONFIRM, VERIFIED
}
