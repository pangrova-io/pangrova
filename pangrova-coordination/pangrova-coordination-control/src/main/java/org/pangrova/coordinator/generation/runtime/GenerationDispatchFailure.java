package org.pangrova.coordinator.generation.runtime;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.exception.SnapshotExpiredException;
import org.pangrova.generation.api.exception.GenerationSourceUnsupportedException;

import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/** Terminal source outcomes shared by single-page dispatch and the ordinary durable graph. */
@Internal
public final class GenerationDispatchFailure {
    private GenerationDispatchFailure() {}

    /** Unwraps transparent asynchronous completion and preserves the proven terminal source reason. */
    public static Optional<RuntimeException> terminal(Throwable failure) {
        Throwable cause = original(failure);
        if (cause instanceof GenerationSourceUnsupportedException unsupported) return Optional.of(unsupported);
        if (cause instanceof SnapshotExpiredException expired) return Optional.of(expired);
        return Optional.empty();
    }

    static Throwable original(Throwable failure) {
        // Only transparent async wrappers preserve the original classification.
        // An arbitrary runtime failure with a nested cause remains retryable.
        Throwable cause = failure;
        while ((cause instanceof CompletionException || cause instanceof ExecutionException)
                && cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        return cause;
    }
}
