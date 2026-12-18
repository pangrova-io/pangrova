package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Fixed read-only external Iceberg registration. This is neither a managed snapshot nor a storage grant,
 * and cannot be used as a Dataset pin, a rewrite parent or a GC proof.
 */
@Experimental
public record ExternalIcebergReadSnapshot(SourceCatalogDeployment deployment, SourceTableKey key, String registrationId,
        UUID tableUuid, String tableRoot, String metadataUri, long snapshot, long sequence,
        String storageScopeSha256, String registrationSha256,
        List<ExternalTableMetadataFormat.MetadataReceipt> members) {
    private static final String READ_IDENTITY_PREFIX = "iceberg-external-v161:";

    /** Classifies an external binding for routing; this does not authorize any read. */
    public static boolean isExternalRead(org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection) {
        return selection.sourceIdentity().startsWith(READ_IDENTITY_PREFIX);
    }

    /** Matches the registration carried by an already authorized frozen selection. */
    public static boolean hasRegistration(
            org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection, String registrationSha256) {
        if (!Sha256Digests.isSha256Hex(registrationSha256)) return false;
        var prefix = READ_IDENTITY_PREFIX + registrationSha256 + ":";
        return selection.sourceIdentity().startsWith(prefix) && selection.sourceIdentity().length() > prefix.length();
    }

    public ExternalIcebergReadSnapshot {
        Objects.requireNonNull(deployment);
        Objects.requireNonNull(key);
        Objects.requireNonNull(tableUuid);
        members = List.copyOf(members);
        if (registrationId == null || registrationId.isBlank() || snapshot <= 0 || sequence <= 0
                || !Sha256Digests.isSha256Hex(storageScopeSha256) || !Sha256Digests.isSha256Hex(registrationSha256)
                || members.stream().noneMatch(member -> member.uri().equals(metadataUri))) {
            throw new IllegalArgumentException("Incomplete fixed external Iceberg read registration");
        }
    }
}
