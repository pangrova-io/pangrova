package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Original object receipts for one catalog-accepted Iceberg metadata version and its selected snapshot. */
@Experimental
public record RetainedIcebergSnapshot(SourceCatalogDeclaration catalog, SourceTableKey key, UUID tableUuid,
        String tableRoot, String metadataUri, long snapshot, long sequence, String membershipDigest,
        Map<String, Member> members) {
    public record Member(ExactObjectRevision revision, String sha256) {
        public Member {
            Objects.requireNonNull(revision);
            if (!Sha256Digests.isSha256Hex(sha256)) throw new IllegalArgumentException("Missing object checksum");
        }
    }

    /** Immutable original publication identity, independent of the current JDBC pointer. */
    public record Identity(UUID tableUuid, String tableRoot, String metadataUri, long snapshot,
            long sequence, String membershipDigest) {
        public Identity {
            Objects.requireNonNull(tableUuid);
            Objects.requireNonNull(tableRoot);
            Objects.requireNonNull(metadataUri);
            if (snapshot <= 0 || sequence <= 0 || !Sha256Digests.isSha256Hex(membershipDigest)) {
                throw new IllegalArgumentException("Incomplete Iceberg publication identity");
            }
        }
    }

    public Identity identity() {
        return new Identity(tableUuid, tableRoot, metadataUri, snapshot, sequence, membershipDigest);
    }

    public RetainedIcebergSnapshot {
        Objects.requireNonNull(key);
        Objects.requireNonNull(tableUuid);
        Objects.requireNonNull(tableRoot);
        members = Map.copyOf(members);
        if (!"iceberg".equals(catalog.provider()) || snapshot <= 0 || sequence <= 0
                || !Sha256Digests.isSha256Hex(membershipDigest) || !members.containsKey(metadataUri)) {
            throw new IllegalArgumentException("Incomplete catalog-accepted Iceberg snapshot");
        }
    }
}
