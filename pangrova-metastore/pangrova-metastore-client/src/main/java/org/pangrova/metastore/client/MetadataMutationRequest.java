package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetadataWriteSchema;

import java.time.Instant;
import java.util.Objects;

/**
 * The common registered command data. A command's actual execution binding
 * remains specific to its existing explicit or internally confirmed contract.
 */
@Internal
public abstract sealed class MetadataMutationRequest<P, E extends Exception>
        permits MetadataWriteRequest, MetadataConfirmedWriteRequest {
    private final MetadataWriteSchema schema;
    private final Instant originalDeadline;

    MetadataMutationRequest(MetadataWriteSchema schema, Instant originalDeadline) {
        this.schema = schema;
        this.originalDeadline = Objects.requireNonNull(originalDeadline, "originalDeadline");
    }

    public final MetadataWriteSchema schema() {
        return schema;
    }

    final Instant originalDeadline() {
        return originalDeadline;
    }
}
