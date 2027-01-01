package org.pangrova.ai.control.model;

import java.util.Objects;
import java.util.Optional;

/** Mutable serving fields of an installed AI_COMPLETE or MULTIMODAL model. */
public record AiModelUpdateRequest(
        Optional<String> endpoint,
        Optional<String> apiKeySecret,
        Optional<Integer> maxBatchSize,
        Optional<Integer> maxRequestsPerSecond) {

    public AiModelUpdateRequest {
        endpoint = Objects.requireNonNull(endpoint, "endpoint");
        apiKeySecret = Objects.requireNonNull(apiKeySecret, "apiKeySecret");
        maxBatchSize = Objects.requireNonNull(maxBatchSize, "maxBatchSize");
        maxRequestsPerSecond = Objects.requireNonNull(maxRequestsPerSecond, "maxRequestsPerSecond");
    }

    public boolean hasUpdates() {
        return endpoint.isPresent() || apiKeySecret.isPresent()
                || maxBatchSize.isPresent() || maxRequestsPerSecond.isPresent();
    }
}
