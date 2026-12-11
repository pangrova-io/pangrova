package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;

import java.util.Objects;

/** The single original metadata member needed to encode a new issued Iceberg data file. */
@Internal
public record IcebergOriginalWriteParent(
        RetainedIcebergSnapshot.Identity identity, CatalogObjectMembership.ExactReceipt metadata) {
    public IcebergOriginalWriteParent {
        Objects.requireNonNull(identity);
        Objects.requireNonNull(metadata);
        if (!identity.metadataUri().equals(metadata.uri())) {
            throw new IllegalArgumentException("Original Iceberg parent metadata differs from its exact member");
        }
    }

    /** The existing catalog owner supplied this exact membership, not a current-object storage lookup. */
    public static IcebergOriginalWriteParent from(RetainedIcebergSnapshot accepted) {
        var member = Objects.requireNonNull(accepted.members().get(accepted.metadataUri()));
        return new IcebergOriginalWriteParent(accepted.identity(), new CatalogObjectMembership.ExactReceipt(
                accepted.metadataUri(), member.revision(), member.sha256()));
    }

    /** Check this exact parent against the original durable task allocation. */
    public void requireAllocation(IcebergIssuedWrite allocation) {
        metadata.toMembershipReceipt(allocation.scope());
        if (metadata.revision().provider() != allocation.provider()
                || !identity.tableUuid().equals(allocation.tableUuid())
                || !identity.tableRoot().equals(allocation.scope().tableRoot())
                || identity.snapshot() != allocation.baseSnapshot()) {
            throw new IllegalArgumentException("Original Iceberg parent differs from its issued write");
        }
    }
}
