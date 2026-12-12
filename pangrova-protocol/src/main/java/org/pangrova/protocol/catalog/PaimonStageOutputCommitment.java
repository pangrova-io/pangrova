package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;

/** Canonical, constant-size commitment to all format-selected exact output objects of one physical stage. */
public record PaimonStageOutputCommitment(int objectCount, long bytes, long identityBytes, String membershipSha256) {
    public PaimonStageOutputCommitment {
        if (objectCount < 0 || objectCount > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS
                || bytes < 0 || identityBytes < 0 || identityBytes > PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES
                || (objectCount == 0 && (bytes != 0 || identityBytes != 0))) {
            throw new IllegalArgumentException("Invalid Paimon stage output commitment");
        }
        Sha256Digests.requireSha256(membershipSha256, "stage output membership");
    }

    /** The SDK writer selects the exact acknowledged objects, independently of the host's retained inventory. */
    public static PaimonStageOutputCommitment selected(CatalogObjectMembership.Scope scope,
            Collection<CatalogObjectMembership.ExactReceipt> outputs) {
        if (outputs.size() > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS) {
            throw new IllegalArgumentException("Paimon stage output exceeds the admitted object count");
        }
        var inventory = new Inventory(outputs.stream().map(row -> row.toMembershipReceipt(scope)).iterator());
        // Account for the metadata before buffering the SDK-selected rows for canonical ordering.
        var ordered = new ArrayList<CatalogObjectMembership.Receipt>();
        inventory.forEachRemaining(ordered::add);
        ordered.sort((a, b) -> Arrays.compareUnsigned(a.uri().getBytes(StandardCharsets.UTF_8),
                b.uri().getBytes(StandardCharsets.UTF_8)));
        return commitment(scope, inventory, CatalogObjectMembership.retained(scope, ordered.iterator()));
    }

    /** The host streams its own durable, sorted, independently verified reservations into the same commitment. */
    public static PaimonStageOutputCommitment retained(CatalogObjectMembership.Scope scope,
            Iterator<CatalogObjectMembership.Receipt> rows) {
        var inventory = new Inventory(rows);
        return commitment(scope, inventory, CatalogObjectMembership.retained(scope, inventory));
    }

    private static PaimonStageOutputCommitment commitment(CatalogObjectMembership.Scope scope, Inventory inventory,
            CatalogObjectMembership membership) {
        return new PaimonStageOutputCommitment(Math.toIntExact(membership.objectCount(scope)), inventory.bytes,
                inventory.identityBytes, membership.digest(scope));
    }

    private static final class Inventory implements Iterator<CatalogObjectMembership.Receipt> {
        private final Iterator<CatalogObjectMembership.Receipt> rows;
        private int count;
        private long bytes;
        private long identityBytes;

        private Inventory(Iterator<CatalogObjectMembership.Receipt> rows) {
            this.rows = rows;
        }

        @Override public boolean hasNext() { return rows.hasNext(); }
        @Override public CatalogObjectMembership.Receipt next() {
            if (++count > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS) {
                throw new IllegalArgumentException("Paimon stage output exceeds the admitted object count");
            }
            var member = rows.next();
            bytes = Math.addExact(bytes, member.bytes());
            long rawIdentity = (long) member.uri().getBytes(StandardCharsets.UTF_8).length
                    + URI.create(member.uri()).getRawPath().substring(1).getBytes(StandardCharsets.UTF_8).length
                    + member.version().getBytes(StandardCharsets.UTF_8).length + 128;
            identityBytes = Math.addExact(identityBytes,
                    Math.max(rawIdentity, PaimonRetainedPublication.sdkIdentityBytes(member)));
            if (identityBytes > PaimonRetainedPublication.MAX_SDK_IDENTITY_BYTES) {
                throw new IllegalArgumentException("Paimon stage output exceeds the admitted metadata budget");
            }
            return member;
        }
    }
}
