package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.Objects;
import java.util.UUID;

/** Current committed empty official metadata. This is not a retained positive snapshot. */
@Internal
public record IcebergInitialWriteSeed(SourceCatalogDeclaration catalog, SourceTableKey key,
        UUID tableUuid, String tableRoot, String metadataUri, RetainedIcebergSnapshot.Member metadata,
        String membershipDigest) {
    public IcebergInitialWriteSeed {
        Objects.requireNonNull(catalog);
        Objects.requireNonNull(key);
        Objects.requireNonNull(tableUuid);
        Objects.requireNonNull(tableRoot);
        Objects.requireNonNull(metadataUri);
        Objects.requireNonNull(metadata);
        if (!"iceberg".equals(catalog.provider()) || !Sha256Digests.isSha256Hex(membershipDigest)
                || (!catalog.allowedTenants().isEmpty() && !catalog.allowedTenants().contains(key.tenant()))) {
            throw new IllegalArgumentException("Incomplete original Iceberg empty metadata seed");
        }
    }
}
