package org.pangrova.ai.control.exception;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

/** Fails closed until model dependencies and connector metadata can change atomically. */
public final class ModelDropUnavailableException extends PangrovaException {

    /** Remaining connector definitions cannot be proven free of model dependencies. */
    public ModelDropUnavailableException(String modelName) {
        this(modelName, "connector dependency coverage is incomplete");
    }

    /** No table names or counts are exposed to a model manager. */
    public static ModelDropUnavailableException referenced(String modelName) {
        return new ModelDropUnavailableException(modelName, "a managed Iceberg generated column references this model");
    }

    private ModelDropUnavailableException(String modelName, String reason) {
        super(PangrovaErrorCode.AI_EMBEDDING_MODEL_DROP_UNAVAILABLE,
                "Cannot drop embedding model '%s' because %s".formatted(modelName, reason));
    }
}
