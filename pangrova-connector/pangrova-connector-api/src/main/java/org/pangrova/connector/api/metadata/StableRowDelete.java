package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Objects;

/** Protected DELETE predicate. Only the original reader may derive the stable row identities. */
@Experimental
public sealed interface StableRowDelete {
    record AllVisible() implements StableRowDelete {}

    record BigintEquality(String field, long value) implements StableRowDelete {
        public BigintEquality {
            if (!Objects.requireNonNull(field).matches("[A-Za-z][A-Za-z0-9_]{0,1023}")) {
                throw new IllegalArgumentException("Stable DELETE requires an ordinary scalar field");
            }
        }
    }

    /** The actual producer and invocation, or the original selection execution when no row matched. */
    record Completion(String workerHost, String operationId, SourceSnapshot snapshot) {
        public Completion {
            Objects.requireNonNull(snapshot);
            if (workerHost == null || workerHost.isBlank() || operationId == null || operationId.isBlank()) {
                throw new IllegalArgumentException("Missing stable DELETE producer");
            }
        }
    }
}
