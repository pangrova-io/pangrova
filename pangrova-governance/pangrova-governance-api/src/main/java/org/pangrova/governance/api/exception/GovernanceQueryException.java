package org.pangrova.governance.api.exception;

/**
 * Thrown when a governance quality rule SQL query fails to execute.
 *
 * <p>Wraps the underlying cause (parse error, execution timeout, permission denied, etc.)
 * with context about which rule triggered the failure.</p>
 */
public final class GovernanceQueryException extends RuntimeException {

    private final String sql;
    private final boolean runnerUnavailable;

    public GovernanceQueryException(String sql, String message) {
        this(sql, message, null);
    }

    public GovernanceQueryException(String sql, String message, Throwable cause) {
        this(sql, message, cause, false);
    }

    private GovernanceQueryException(String sql, String message, Throwable cause, boolean runnerUnavailable) {
        super(message, cause);
        this.sql = sql;
        this.runnerUnavailable = runnerUnavailable;
    }

    /** The bootstrap failure has a fixed, public diagnostic with no rule or owner information. */
    public static GovernanceQueryException missingRunner() {
        return new GovernanceQueryException("",
                "Quality rule was not evaluated: no authorized data-plane quality query runner is configured",
                null, true);
    }

    public boolean runnerUnavailable() {
        return runnerUnavailable;
    }

    /** Returns the SQL that failed to execute. */
    public String sql() {
        return sql;
    }
}
