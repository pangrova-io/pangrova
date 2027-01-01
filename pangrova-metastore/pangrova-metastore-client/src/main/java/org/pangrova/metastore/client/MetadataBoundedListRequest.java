package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetadataReadSchema;

/**
 * Common registered data for a complete bounded list, not a paged scan.
 * Execution remains bound to the original typed reader.
 */
@Internal
public abstract sealed class MetadataBoundedListRequest<R, E extends Exception>
        permits MetadataListRequest, MetadataCatalogListRequest, MetadataFileSpaceListRequest {
    private final MetadataReadSchema schema;

    MetadataBoundedListRequest(MetadataReadSchema schema) {
        this.schema = schema;
    }

    public final MetadataReadSchema schema() {
        return schema;
    }
}
