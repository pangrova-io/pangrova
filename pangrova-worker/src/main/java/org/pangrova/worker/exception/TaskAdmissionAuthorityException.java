package org.pangrova.worker.exception;

import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;

/** Fail-closed rejection when the Meta task-selection authority cannot prove this exact task. */
public final class TaskAdmissionAuthorityException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    private final TaskAdmissionAuthorityReason reason;

    public TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason reason, String message,
            Throwable cause) {
        super(message, cause);
        this.reason = reason;
    }

    /** Returns the authority failure category for HTTP rejection mapping. */
    public TaskAdmissionAuthorityReason reason() {
        return reason;
    }
}
