package org.pangrova.generation.api.exception;

import org.pangrova.common.api.annotation.Internal;

/**
 * The durable source needs a reader the runtime cannot admit, so no retry can qualify it.
 *
 * <p>Distinct from {@link GenerationSourceUnqualifiedException}, which defers new work until evidence
 * arrives. Deferring this condition would keep the lease, its execution anchor and the source holds
 * alive forever while the job stays pending for the client.</p>
 */
@Internal
public final class GenerationSourceUnsupportedException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public GenerationSourceUnsupportedException(String message) {
        super(message);
    }

    public GenerationSourceUnsupportedException(String message, Throwable cause) {
        super(message, cause);
    }
}
