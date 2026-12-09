package org.pangrova.protocol.source.enums;

import org.pangrova.connector.api.enums.ConnectorFormat;

/**
 * The exact whole-Parquet row domains supported by the private locator candidate.
 * These are protocol shapes, not connector SDK implementations or public serving grants.
 */
public enum PhysicalLocatorDomain {
    ICEBERG_SNAPSHOT(ConnectorFormat.ICEBERG),
    PAIMON_APPEND(ConnectorFormat.PAIMON);

    private final ConnectorFormat format;

    PhysicalLocatorDomain(ConnectorFormat format) {
        this.format = format;
    }

    public ConnectorFormat format() {
        return format;
    }

    /** Maps each supported table format to its canonical whole-Parquet locator domain. */
    public static PhysicalLocatorDomain forFormat(ConnectorFormat format) {
        return switch (format) {
            case ICEBERG -> ICEBERG_SNAPSHOT;
            case PAIMON -> PAIMON_APPEND;
            case LANCE -> throw new IllegalArgumentException(
                    "Logical partition needs its own exact physical-locator domain");
        };
    }
}
