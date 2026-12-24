package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;

import java.util.Objects;

/**
 * Exact version-zero managed Blob definition under the existing catalog and provider route.
 * This is read-only eligibility identity, not a reservation, accepted snapshot, or provider grant.
 */
@Experimental
public record OriginalBlobCreateScope(SourceTableState table, SourceCatalogDeployment deployment,
        String exactRevisionScopeSha256) {
    public OriginalBlobCreateScope {
        Objects.requireNonNull(table);
        Objects.requireNonNull(deployment);
        StorageObjectScope.requireRemoteProvider(table.datasetUri());
        if (table.version() != 0 || table.rows() != 0 || !Sha256Digests.isSha256Hex(exactRevisionScopeSha256)) {
            throw new IllegalArgumentException("Original Blob CREATE requires its exact empty managed definition");
        }
    }
}
