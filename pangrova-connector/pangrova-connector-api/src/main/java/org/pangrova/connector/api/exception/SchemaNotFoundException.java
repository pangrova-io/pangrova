package org.pangrova.connector.api.exception;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.PangrovaErrorCode;

/**
 * Thrown when a connector proves that the addressed schema/database does not exist.
 * Absence is always a typed outcome; a connector that cannot prove absence must fail instead.
 */
@Experimental
public final class SchemaNotFoundException extends ConnectorException {

    private final String schemaName;

    public SchemaNotFoundException(String schemaName) {
        super(PangrovaErrorCode.CONNECTOR_SCHEMA_NOT_FOUND, "Schema not found: " + schemaName);
        this.schemaName = schemaName;
    }

    public SchemaNotFoundException(String schemaName, Throwable cause) {
        super(PangrovaErrorCode.CONNECTOR_SCHEMA_NOT_FOUND, "Schema not found: " + schemaName, cause);
        this.schemaName = schemaName;
    }

    public String schemaName() {
        return schemaName;
    }
}
