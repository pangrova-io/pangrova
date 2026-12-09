package org.pangrova.client.jdbc.exception;

/**
 * A {@link java.sql.SQLException} that keeps the Pangrova error code as data.
 *
 * <p>{@code SQLException.getErrorCode()} is an integer vendor code while Pangrova classifies a failure
 * with a string such as {@code AI-0001} or {@code QUERY_CANCELLED}, so the exact condition is only
 * reachable through this contract. Implementations also honour the JDBC exception hierarchy: a caller
 * that needs the Pangrova code reads it here, and a caller that only distinguishes a timeout keeps
 * catching {@link java.sql.SQLTimeoutException}.</p>
 */
public interface PangrovaSqlFailure {
    /** Pangrova code reported by the server or produced by the client stack, when one is known. */
    String errorCode();

    /** Server-side failure type reported alongside the code, when the Coordinator supplied one. */
    String errorType();
}
