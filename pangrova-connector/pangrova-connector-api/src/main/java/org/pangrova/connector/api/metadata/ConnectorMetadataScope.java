package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Query-state-bound owner of resolved connector metadata and its cleanup.
 *
 * <p>The scope is the same authority passed to connector operations, not a token
 * recovered by query ID. A raw task-issuance authority does not own metadata.</p>
 */
@Experimental
public interface ConnectorMetadataScope extends ConnectorQueryAuthority {
    /** Retains and begins the actual resolved metadata instance with this same public lifetime. */
    default ConnectorMetadata beginMetadata(String resolvedCatalog, Supplier<ConnectorMetadata> lookup) {
        return acquireMetadata(resolvedCatalog, () -> {
            var metadata = Objects.requireNonNull(lookup.get(), "resolved metadata");
            return new ConnectorMetadataLease() {
                @Override public ConnectorMetadata metadata() { return metadata; }
                @Override public void release() { /* The caller owns this connector. */ }
            };
        }).metadata();
    }

    /** Retains the winning catalog lease once, regardless of which query path resolves it first. */
    ConnectorMetadataLease acquireMetadata(String resolvedCatalog, Supplier<ConnectorMetadataLease> lookup);

    /** Observe an already begun lease under the caller's live operation, without creating or replacing one. */
    default Optional<ConnectorMetadataLease> begunMetadata(String resolvedCatalog) { return Optional.empty(); }

    /** Only the actual trusted original input Query may select its private version-zero definition. */
    default Optional<OriginalInputDefinitionScope> originalInputDefinition() { return Optional.empty(); }

    /** A live, policy-protected compiled selection, not a role or storage grant. */
    default void requireProtectedExternalRead(
            org.pangrova.connector.api.session.ConnectorSession session,
            QualifiedTableName table, ConnectorReadSelection selection) {
        throw new SecurityException("Missing original policy-protected external Iceberg selection");
    }

    /** Releases retained metadata after physical drain; failed cleanup remains owned for retry. */
    ConnectorQueryCleanupResult cleanupMetadata();

    /**
     * Requires metadata ownership without creating or resolving a replacement authority.
     *
     * @param authority the exact authority carried by the admitted connector session
     * @return that same object with its metadata capability
     * @throws IllegalStateException if only task-issuance ownership is available
     */
    static ConnectorMetadataScope require(ConnectorQueryAuthority authority) {
        Objects.requireNonNull(authority, "authority");
        if (authority instanceof ConnectorMetadataScope scope) {
            return scope;
        }
        throw new IllegalStateException("Connector metadata requires the public query state authority");
    }
}
