package org.pangrova.connector.api.enums;

import org.pangrova.common.api.annotation.Experimental;

/**
 * Qualified execution and durable hold representation of a connector-owned retained read.
 *
 * <p>Recognizing a connector token is not an execution capability. Each contract identifies
 * the actual representation consumed by the coordinator, durable hold store and Native reader.
 * A new implementation requires independent qualification of those three boundaries.</p>
 */
@Experimental
public enum RetainedReadContract {
    ORIGINAL_ICEBERG_ROLE_HOLDS_V1(ConnectorFormat.ICEBERG);

    private final ConnectorFormat format;

    RetainedReadContract(ConnectorFormat format) {
        this.format = format;
    }

    public ConnectorFormat format() {
        return format;
    }

    public boolean owns(String connectorId) {
        return format.connectorId().equals(connectorId);
    }
}
