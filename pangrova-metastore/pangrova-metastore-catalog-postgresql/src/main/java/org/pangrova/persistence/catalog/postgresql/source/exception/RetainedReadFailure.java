package org.pangrova.persistence.catalog.postgresql.source.exception;

import java.sql.SQLException;

/** Preserves the original checked JDBC failure across the seal's Iterator contract. */
public final class RetainedReadFailure extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public RetainedReadFailure(SQLException cause) {
        super(cause);
    }
}
