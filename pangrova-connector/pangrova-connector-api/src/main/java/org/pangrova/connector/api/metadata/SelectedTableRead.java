package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.util.Objects;
import java.util.Optional;

/** Physical evidence passed from compilation to authorization. Never a grant by itself. */
@Internal
public record SelectedTableRead(String tenant, String principal, long authorizationRevision,
        SourceCatalogDeployment deployment, QualifiedTableName name, TableIdentity identity,
        long headRevision, long snapshot, String headSha256, MetadataReceipt metadata, Optional<QueryPin> queryPin) {
    /** Only the issuing host can revalidate such a selection against its original admitted query. */
    public interface QueryPin { String queryId(); }

    /** Policy-only declaration issued for a single retained FILE field. Never a Worker scan permit. */
    public interface RetainedFilePin extends QueryPin { String column(); }

    /** A typed planning hint for an admitted, exact quality child, not a data grant. */
    public interface QualityQueryPin extends QueryPin {}

    public SelectedTableRead(String tenant, String principal, long authorizationRevision, SourceCatalogDeployment deployment,
            QualifiedTableName name, TableIdentity identity, long headRevision, long snapshot, String headSha256,
            MetadataReceipt metadata) {
        this(tenant, principal, authorizationRevision, deployment, name, identity, headRevision, snapshot, headSha256,
                metadata, Optional.empty());
    }
    public SelectedTableRead {
        Objects.requireNonNull(metadata);
        Objects.requireNonNull(queryPin);
        Sha256Digests.requireSha256(headSha256, "head");
        if (tenant.isBlank() || principal.isBlank() || authorizationRevision <= 0
                || !deployment.catalog().equals(name.catalog()) || !identity.hasFormatUuid()
                || headRevision <= 0 || snapshot <= 0) {
            throw new IllegalArgumentException("Incomplete selected table read");
        }
    }
}
