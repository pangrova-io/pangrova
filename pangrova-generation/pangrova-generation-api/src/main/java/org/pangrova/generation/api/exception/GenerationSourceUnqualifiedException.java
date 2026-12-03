package org.pangrova.generation.api.exception;

import org.pangrova.common.api.annotation.Internal;

/** Source evidence is insufficient for new work; it is not proof of expiry or drain. */
@Internal
public final class GenerationSourceUnqualifiedException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public GenerationSourceUnqualifiedException(String message) {
        super(message);
    }

    public GenerationSourceUnqualifiedException(String message, Throwable cause) {
        super(message, cause);
    }
}
