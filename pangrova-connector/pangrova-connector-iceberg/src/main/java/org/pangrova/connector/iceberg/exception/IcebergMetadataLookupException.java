package org.pangrova.connector.iceberg.exception;

import java.sql.SQLException;

/** Internal typed failure at the original operation boundary. */
public final class IcebergMetadataLookupException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public IcebergMetadataLookupException(SQLException cause) { super(cause); }
}
