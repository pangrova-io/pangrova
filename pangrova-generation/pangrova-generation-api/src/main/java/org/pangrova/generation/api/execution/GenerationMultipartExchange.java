package org.pangrova.generation.api.execution;

import org.pangrova.common.api.annotation.Internal;

/**
 * Synchronous exchange of already admitted task-local multipart control values.
 * The owner of the exchange remains responsible for the original task and
 * durable commit-before-return contract. This port conveys no authority.
 */
@Internal
public interface GenerationMultipartExchange {
    <R> R exchange(GenerationMultipartRequest<R> request);
}
