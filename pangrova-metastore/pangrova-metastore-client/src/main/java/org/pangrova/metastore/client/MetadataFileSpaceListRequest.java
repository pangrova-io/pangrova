package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetadataReadSchema;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.FileSpaceSnapshot;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.ReadResult;
import org.pangrova.metastore.client.SourceFileRegistryIntentCodec.SpaceType;

import java.time.Instant;
import java.util.List;

/** Registered complete file-space definition list on the original selected file registry. */
@Internal
public final class MetadataFileSpaceListRequest
        extends MetadataBoundedListRequest<ReadResult<List<FileSpaceSnapshot>>, RuntimeException> {
    private static final MetadataReadSchema DEFINITIONS =
            new MetadataReadSchema("file-space", "definitions", 1);

    private final SpaceType type;
    private final String catalog;
    private final String namespace;

    private MetadataFileSpaceListRequest(MetadataReadSchema schema, SpaceType type,
            String catalog, String namespace) {
        super(schema);
        this.type = type;
        this.catalog = catalog;
        this.namespace = namespace;
    }

    /** Preserve the original optional catalog and namespace filters. */
    public static MetadataFileSpaceListRequest definitions(MetadataReadSchema schema, SpaceType type,
            String catalog, String namespace) {
        if (!DEFINITIONS.equals(schema)) {
            throw new IllegalArgumentException("Unsupported file space definitions read schema");
        }
        return new MetadataFileSpaceListRequest(schema, type, catalog, namespace);
    }

    ReadResult<List<FileSpaceSnapshot>> readOn(FileRegistryAuthorityClient selected,
            Instant deadline, MetaCallDeadline workflow) {
        return selected.listFileSpaces(type, catalog, namespace, deadline, workflow);
    }
}
