package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;

import java.util.Objects;

/** The single original metadata member needed to encode a new issued Iceberg data file. */
@Internal
public record IcebergOriginalWriteParent(
        Identity identity, CatalogObjectMembership.ExactReceipt metadata) {
    /** The initial empty seed has no positive snapshot and no sequence advance. */
    public record Identity(java.util.UUID tableUuid, String tableRoot, String metadataUri, long snapshot,
            long sequence, String membershipDigest) {
        public Identity {
            Objects.requireNonNull(tableUuid);
            Objects.requireNonNull(tableRoot);
            Objects.requireNonNull(metadataUri);
            if (!((snapshot > 0 && sequence > 0) || (snapshot == -1 && sequence == 0))
                    || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(membershipDigest)) {
                throw new IllegalArgumentException("Incomplete original Iceberg parent identity");
            }
        }
    }

    public IcebergOriginalWriteParent(RetainedIcebergSnapshot.Identity original,
            CatalogObjectMembership.ExactReceipt metadata) {
        this(new Identity(original.tableUuid(), original.tableRoot(), original.metadataUri(),
                original.snapshot(), original.sequence(), original.membershipDigest()), metadata);
    }

    public boolean initial() { return identity.snapshot() == -1; }

    public static IcebergOriginalWriteParent fromInitial(
            org.pangrova.connector.api.metadata.IcebergInitialWriteSeed seed) {
        return new IcebergOriginalWriteParent(new Identity(seed.tableUuid(), seed.tableRoot(),
                seed.metadataUri(), -1, 0, seed.membershipDigest()), new CatalogObjectMembership.ExactReceipt(
                        seed.metadataUri(), seed.metadata().revision(), seed.metadata().sha256()));
    }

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
