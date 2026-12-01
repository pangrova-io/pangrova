package org.pangrova.query.api.session;

import java.io.Serial;

/** Private SQL session admission outcomes, with no cross-owner existence disclosure. */
public final class SqlSessionException extends RuntimeException {
    public enum Reason {
        UNAVAILABLE, REVISION_CONFLICT, MUTATION_CONFLICT, REVISION_LIMIT, OPEN_CONFLICT,
        ACTIVE_QUOTA, RECEIPT_EXPIRED
    }

    @Serial
    private static final long serialVersionUID = 1L;

    private final Reason reason;

    /** Constructs a failure with a stable, non-disclosing message. */
    public SqlSessionException(Reason reason) {
        super(message(reason));
        this.reason = reason;
    }

    private static String message(Reason reason) {
        return switch (reason) {
            case UNAVAILABLE -> "SQL session is unavailable";
            case REVISION_CONFLICT -> "SQL session revision changed";
            case MUTATION_CONFLICT -> "SQL session mutation differs from its accepted request";
            case REVISION_LIMIT -> "SQL session revision limit reached";
            case OPEN_CONFLICT -> "SQL session open differs from its accepted request";
            case ACTIVE_QUOTA -> "SQL session active quota reached";
            case RECEIPT_EXPIRED -> "SQL session receipt replay horizon elapsed";
        };
    }

    public Reason reason() {
        return reason;
    }
}
