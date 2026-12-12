package org.pangrova.client.jdbc.exception;

import java.sql.SQLTimeoutException;

/**
 * A Pangrova timeout that honours the JDBC contract for {@code Statement.setQueryTimeout} while keeping
 * the originating code as data.
 *
 * <p>A caller distinguishing a timeout by type gets {@link SQLTimeoutException}; a caller that needs to
 * know whether the driver's own budget elapsed or the Coordinator expired the observation reads
 * {@link #errorCode()}. Collapsing both into one class would force every caller to parse text for a
 * distinction the client stack already knows.</p>
 */
public final class PangrovaSQLTimeoutException extends SQLTimeoutException implements PangrovaSqlFailure {
    private static final long serialVersionUID = 1L;

    private final String errorCode;
    private final String errorType;

    public PangrovaSQLTimeoutException(String message, String sqlState, String errorCode, String errorType,
            Throwable cause) {
        super(message, sqlState, 0, cause);
        this.errorCode = errorCode;
        this.errorType = errorType;
    }

    /** Pangrova code of the elapsed condition, for example {@code REQUEST_TIMEOUT}. */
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
