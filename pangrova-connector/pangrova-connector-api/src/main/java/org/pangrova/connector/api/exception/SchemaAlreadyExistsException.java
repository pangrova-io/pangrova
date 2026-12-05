package org.pangrova.connector.api.exception;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.PangrovaErrorCode;

/**
 * Thrown when a connector proves that the addressed schema/database already exists, so creation
 * must be rejected instead of silently succeeding.
 */
@Experimental
public final class SchemaAlreadyExistsException extends ConnectorException {

    private final String schemaName;

    public SchemaAlreadyExistsException(String schemaName) {
        super(PangrovaErrorCode.CONNECTOR_SCHEMA_ALREADY_EXISTS, "Schema already exists: " + schemaName);
        this.schemaName = schemaName;
    }

    public SchemaAlreadyExistsException(String schemaName, Throwable cause) {
        super(PangrovaErrorCode.CONNECTOR_SCHEMA_ALREADY_EXISTS, "Schema already exists: " + schemaName, cause);
        this.schemaName = schemaName;
    }

    public String schemaName() {
        return schemaName;
    }
}
