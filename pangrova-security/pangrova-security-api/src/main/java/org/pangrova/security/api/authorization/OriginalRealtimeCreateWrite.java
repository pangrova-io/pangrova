package org.pangrova.security.api.authorization;

import java.net.URI;
import java.util.UUID;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;

/** Audit provenance of the original protected CREATE, not a grant or a Worker receipt. */
@Experimental
public record OriginalRealtimeCreateWrite(String executionId, String principal, String tenantId,
        String tableId, String datasetUri, String catalogIncarnation, long catalogRevision,
        long sourceGeneration, long sourceRevision, long sourceVersion, String physicalSchemaSha256,
        String originalDefinitionSha256) {
    private static final int MAX_ID_LENGTH = 256;
    private static final int MAX_URI_LENGTH = 4096;

    public OriginalRealtimeCreateWrite {
        requireText(executionId, MAX_ID_LENGTH);
        requireText(principal, MAX_ID_LENGTH);
        requireText(tenantId, MAX_ID_LENGTH);
        requireText(catalogIncarnation, MAX_ID_LENGTH);
        requireText(datasetUri, MAX_URI_LENGTH);
        var uri = URI.create(datasetUri);
        if (!UUID.fromString(tableId).toString().equals(tableId)
                || !("s3".equals(uri.getScheme()) || "oss".equals(uri.getScheme()))
                || uri.getRawAuthority() == null || uri.getRawPath() == null || uri.getRawPath().isBlank()
                || uri.getRawFragment() != null || uri.getRawQuery() != null || uri.getRawUserInfo() != null
                || catalogRevision < 1 || sourceGeneration != 1 || sourceRevision != 1 || sourceVersion != 0) {
            throw new IllegalArgumentException("Invalid original realtime CREATE definition identity");
        }
        Sha256Digests.requireSha256(physicalSchemaSha256, "original realtime physical schema");
        Sha256Digests.requireSha256(originalDefinitionSha256, "original realtime definition");
    }

    private static void requireText(String value, int length) {
        if (value == null || value.isBlank() || value.length() > length) {
            throw new IllegalArgumentException("Original realtime CREATE identity is missing or too long");
        }
    }
}
