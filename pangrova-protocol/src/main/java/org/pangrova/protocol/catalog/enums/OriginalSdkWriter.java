package org.pangrova.protocol.catalog.enums;

import org.pangrova.connector.api.enums.ConnectorFormat;

/** Versioned write contracts that can receive an original SDK deployment proof. */
public enum OriginalSdkWriter {
    PAIMON_211(ConnectorFormat.PAIMON, "PAIMON211:ISSUED_WRITE_V1:"),
    ICEBERG_112(ConnectorFormat.ICEBERG, "ICEBERG112:ISSUED_WRITE_V1:");

    private final ConnectorFormat format;
    private final String prefix;

    OriginalSdkWriter(ConnectorFormat format, String prefix) {
        this.format = format;
        this.prefix = prefix;
    }

    public String connectorId() { return format.connectorId(); }

    public String prefix() { return prefix; }

    /** Select only a provider with an explicit versioned write contract. */
    public static OriginalSdkWriter forProvider(String provider) {
        for (var writer : values()) {
            if (writer.connectorId().equals(provider)) return writer;
        }
        throw new IllegalArgumentException("Unsupported original SDK write provider");
    }
}
