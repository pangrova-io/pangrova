package org.pangrova.worker.exception;

/** Explicit Coordinator rejection of this exact Worker incarnation; never an uncertain transport result. */
public final class WorkerMembershipFencedException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public WorkerMembershipFencedException() {
        super("Worker registration is fenced");
    }
}
