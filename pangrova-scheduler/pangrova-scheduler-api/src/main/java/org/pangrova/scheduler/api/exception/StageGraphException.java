package org.pangrova.scheduler.api.exception;

import java.util.Objects;
import org.pangrova.scheduler.api.enums.StageGraphDefect;

/**
 * Rejects a malformed stage DAG before any order is produced.
 *
 * <p>Extends {@link IllegalArgumentException} so callers that only need rejection
 * keep working unchanged, while {@link #defect()} names the violated rule.</p>
 */
public final class StageGraphException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    private final StageGraphDefect defect;

    public StageGraphException(StageGraphDefect defect, String message) {
        super(message);
        this.defect = Objects.requireNonNull(defect, "defect");
    }

    /** The structural rule this graph violates. */
    public StageGraphDefect defect() {
        return defect;
    }
}
