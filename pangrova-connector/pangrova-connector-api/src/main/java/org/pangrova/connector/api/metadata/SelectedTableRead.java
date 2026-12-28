package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.util.Objects;

/** Physical evidence passed from compilation to authorization. Never a grant by itself. */
@Internal
public record SelectedTableRead(String tenant, String principal, long authorizationRevision,
        SourceCatalogDeployment deployment, QualifiedTableName name, TableIdentity identity,
        long headRevision, long snapshot, String headSha256, MetadataReceipt metadata) {
    public SelectedTableRead {
        Objects.requireNonNull(metadata);
        Sha256Digests.requireSha256(headSha256, "head");
        if (tenant.isBlank() || principal.isBlank() || authorizationRevision <= 0
                || !deployment.catalog().equals(name.catalog()) || !identity.hasFormatUuid()
                || headRevision <= 0 || snapshot <= 0) {
            throw new IllegalArgumentException("Incomplete selected table read");
        }
    }
}
