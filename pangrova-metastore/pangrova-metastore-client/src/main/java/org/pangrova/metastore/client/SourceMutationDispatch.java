package org.pangrova.metastore.client;

import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient.Unavailable;

import java.util.function.Supplier;

/** One frozen SourceAuthority operation. A lost mutation response permits a status read only. */
final class SourceMutationDispatch {
    private enum Mode { NEW, DIRECT, WITH_LOOKUP }

    private Mode mode = Mode.NEW;

    synchronized void direct() {
        if (mode == Mode.WITH_LOOKUP) throw new IllegalStateException("Original source operation is lookup-only");
        mode = Mode.DIRECT;
    }

    private synchronized boolean firstSubmission() {
        if (mode == Mode.DIRECT) throw new IllegalStateException("Use resolve for an existing direct submission");
        if (mode == Mode.WITH_LOOKUP) return false;
        mode = Mode.WITH_LOOKUP;
        return true;
    }

    <T> T confirm(Supplier<T> submit, Supplier<T> lookup) {
        if (!firstSubmission()) return lookup.get();
        T result;
        try {
            result = submit.get();
        } catch (StatusRuntimeException failure) {
            return switch (failure.getStatus().getCode()) {
                case UNKNOWN, DEADLINE_EXCEEDED, UNAVAILABLE, CANCELLED -> {
                    try {
                        yield lookup.get();
                    } catch (RuntimeException unresolved) {
                        if (unresolved != failure) unresolved.addSuppressed(failure);
                        throw unresolved;
                    }
                }
                default -> throw failure;
            };
        }
        // Publication can become unavailable after the log entry commits.
        if (result instanceof Unavailable refused) {
            return switch (refused.reason()) {
                case UNAVAILABLE, DEADLINE -> lookup.get();
                default -> result;
            };
        }
        return result;
    }
}
