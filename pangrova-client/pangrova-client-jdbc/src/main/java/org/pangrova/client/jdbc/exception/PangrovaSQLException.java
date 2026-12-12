package org.pangrova.client.jdbc.exception;

import java.sql.SQLException;

/**
 * A JDBC failure that carries the Pangrova error code as data instead of only as message text.
 *
 * <p>{@link SQLException#getErrorCode()} is an integer vendor code, whereas Pangrova classifies a
 * failure with a string such as {@code AI-0001}. The string is preserved here so a caller can branch
 * on the exact condition the Coordinator reported instead of parsing a human-readable message.</p>
 */
public final class PangrovaSQLException extends SQLException implements PangrovaSqlFailure {
    private static final long serialVersionUID = 1L;

    private final String errorCode;
    private final String errorType;

    public PangrovaSQLException(String message, String sqlState, String errorCode, String errorType) {
        this(message, sqlState, errorCode, errorType, null);
    }

    public PangrovaSQLException(String message, String sqlState, String errorCode, String errorType,
            Throwable cause) {
        super(message, sqlState, 0, cause);
        this.errorCode = errorCode;
        this.errorType = errorType;
    }

    /** Pangrova domain code reported by the server, for example {@code AI-0001}. */
    @Override
    public String errorCode() {
        return errorCode;
    }

    /** Server-side failure type reported alongside the code, when the Coordinator supplied one. */
    @Override
    public String errorType() {
        return errorType;
    }
}
