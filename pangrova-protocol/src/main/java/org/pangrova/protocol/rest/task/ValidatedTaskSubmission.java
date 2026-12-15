package org.pangrova.protocol.rest.task;

import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.ExecutionCallbackContext;

import java.util.Objects;

/** Immutable network submission and its callback authority, validated together before admission. */
public final class ValidatedTaskSubmission {
    private final SubmitTaskRequest submission;
    private final ExecutionCallbackContext callbackContext;

    public ValidatedTaskSubmission(SubmitTaskRequest submission) {
        this.submission = Objects.requireNonNull(submission, "submission");
        this.callbackContext = CanonicalTaskRequests.callbackFor(submission.taskRequest());
    }

    public SubmitTaskRequest submission() { return submission; }

    public ExecutionCallbackContext callbackContext() { return callbackContext; }

    @Override
    public boolean equals(Object other) {
        return other instanceof ValidatedTaskSubmission that && submission.equals(that.submission);
    }

    @Override
    public int hashCode() { return submission.hashCode(); }
}
