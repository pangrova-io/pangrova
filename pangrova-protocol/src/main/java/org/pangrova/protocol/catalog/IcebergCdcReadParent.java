package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.List;
import java.util.Objects;

/** Bounded original CDC parent roster, never a caller-supplied object lookup. */
@Internal
public record IcebergCdcReadParent(IcebergOriginalWriteParent parent, int memberCount) {
    public static final int MAX_MEMBERS = 1024;
    public static final int PAGE_MEMBERS = 16;

    public IcebergCdcReadParent {
        Objects.requireNonNull(parent);
        if (parent.initial() || memberCount <= 0 || memberCount > MAX_MEMBERS) {
            throw new IllegalArgumentException("Original Iceberg CDC retained membership exceeds its bounded cohort");
        }
    }

    public record Page(int start, int total, List<CatalogObjectMembership.Receipt> members) {
        public Page {
            members = List.copyOf(members);
            if (total <= 0 || total > MAX_MEMBERS || start < 0 || start >= total
                    || members.isEmpty() || members.size() > PAGE_MEMBERS || members.size() > total - start) {
                throw new IllegalArgumentException("Invalid original Iceberg CDC member page");
            }
        }
    }

    /** Validate the complete original immutable roster, not an arbitrary provider result. */
    public void requireRoster(IcebergCdcIssuedWrite allocation, List<CatalogObjectMembership.Receipt> members) {
        parent.requireAllocation(allocation.original());
        if (members.size() != memberCount || !members.contains(parent.metadata().toMembershipReceipt(
                allocation.scope()))) {
            throw new IllegalArgumentException("Original Iceberg CDC metadata member is missing");
        }
        var sealed = CatalogObjectMembership.retained(allocation.scope(), members.iterator());
        if (sealed.objectCount(allocation.scope()) != memberCount || !Sha256Digests.equalSha256(
                parent.identity().membershipDigest(), sealed.digest(allocation.scope()))) {
            throw new IllegalArgumentException("Original Iceberg CDC roster differs from the accepted publication");
        }
    }

    /** The same immutable original parent determines all subsequent ordinal page requests. */
    public String digest() { return parent.identity().membershipDigest(); }
}
