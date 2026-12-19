package org.pangrova.connector.api.exception;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.PangrovaErrorCode;

/**
 * Thrown when a connector proves that the addressed schema/database still owns objects, so removal
 * must be rejected instead of cascading or reporting success.
 */
@Experimental
public final class SchemaNotEmptyException extends ConnectorException {

    private final String schemaName;

    public SchemaNotEmptyException(String schemaName) {
        super(PangrovaErrorCode.CONNECTOR_SCHEMA_NOT_EMPTY, "Schema still owns tables: " + schemaName);
        this.schemaName = schemaName;
    }

    public SchemaNotEmptyException(String schemaName, Throwable cause) {
        super(PangrovaErrorCode.CONNECTOR_SCHEMA_NOT_EMPTY, "Schema still owns tables: " + schemaName, cause);
        this.schemaName = schemaName;
    }

    public String schemaName() {
        return schemaName;
    }
}
