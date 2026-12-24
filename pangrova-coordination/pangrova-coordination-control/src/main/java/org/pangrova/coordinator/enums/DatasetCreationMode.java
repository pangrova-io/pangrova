package org.pangrova.coordinator.enums;

/** Public versus qualification-only Dataset admission. */
public enum DatasetCreationMode {
    PUBLIC,
    QUALIFICATION,
    MATERIALIZED_QUALIFICATION,
    TYPED_MATERIALIZED_QUALIFICATION;

    /** Only retained SNAPSHOT metadata uses private connector-side observation. */
    public boolean metadataQualification() { return this == QUALIFICATION; }

    /** Internal candidates always require an admitted, live query owner. */
    public boolean requiresLiveOwner() { return this != PUBLIC; }
}
