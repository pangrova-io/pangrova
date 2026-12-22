package org.pangrova.filesystem.api.blob;

import org.pangrova.common.crypto.Sha256Digests;

/** Tenant-scoped content identity and exact length; contains no path, credentials or authority. */
public record BlobObjectId(String tenantScope, String checksum, long size) {
    private static final String EMPTY_SHA256 = Sha256Digests.sha256Hex(new byte[0]);

    public BlobObjectId {
        requireDigest(tenantScope, "tenantScope");
        requireDigest(checksum, "checksum");
        if (size < 0) throw new IllegalArgumentException("Blob size must not be negative");
        if (size == 0 && !Sha256Digests.equalSha256(EMPTY_SHA256, checksum)) {
            throw new IllegalArgumentException("Empty blob must have the canonical SHA-256 of empty content");
        }
    }

    private static void requireDigest(String value, String name) {
        if (!Sha256Digests.isSha256Hex(value)) {
            throw new IllegalArgumentException(name + " must be a lowercase SHA-256 token");
        }
    }
}
