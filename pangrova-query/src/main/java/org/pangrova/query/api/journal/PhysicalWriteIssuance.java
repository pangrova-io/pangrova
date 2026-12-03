package org.pangrova.query.api.journal;

import org.pangrova.common.api.annotation.Experimental;

import java.net.URI;
import java.util.Objects;
import java.util.regex.Pattern;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Recovery inventory for the sole immutable file an admitted physical write attempt may create. */
@Experimental
public record PhysicalWriteIssuance(String tenantId, String provider, String catalogName,
        String catalogIncarnation, long catalogRevision, String targetTable, String outputHandleSha256,
        long baseSnapshotId, String writeId, String generation, String objectLocation, String allocationSha256) {
    private static final int MAX_STORAGE_LOCATION = 8192;
    private static final Pattern SHA256 = Pattern.compile("[0-9a-f]{64}");

    public PhysicalWriteIssuance {
        requireText(tenantId, "tenantId");
        requireText(provider, "provider");
        requireText(catalogName, "catalogName");
        requireText(catalogIncarnation, "catalogIncarnation");
        requireText(targetTable, "targetTable");
        requireText(writeId, "writeId");
        requireText(generation, "generation");
        requireText(objectLocation, "objectLocation");
        if (catalogRevision <= 0 || baseSnapshotId < -1
                || !SHA256.matcher(Objects.requireNonNull(outputHandleSha256)).matches()
                || !SHA256.matcher(Objects.requireNonNull(allocationSha256)).matches()) {
            throw new IllegalArgumentException("Invalid physical allocation identity");
        }
        requireStorageLocation(objectLocation);
    }

    // This record is durable and operator-readable. Never retain signed URLs, endpoints, or user info.
    private static void requireStorageLocation(String value) {
        if (value.length() > MAX_STORAGE_LOCATION || value.indexOf('?') >= 0
                || value.indexOf('#') >= 0 || value.indexOf('\\') >= 0
                || value.startsWith("//") || value.indexOf(0) >= 0) {
            throw new IllegalArgumentException("Invalid physical storage location");
        }
        if (value.startsWith("/")) return;
        URI uri;
        try {
            uri = URI.create(value);
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Invalid physical storage location");
        }
        if (!qualifiedStorageUri(uri) || uri.isOpaque() || uri.getPath() == null || !uri.getPath().startsWith("/")) {
            throw new IllegalArgumentException("Invalid physical storage location");
        }
    }

    private static boolean qualifiedStorageUri(URI uri) {
        boolean file = "file".equals(uri.getScheme()) && uri.getRawAuthority() == null;
        boolean object = ("s3".equals(uri.getScheme()) || "oss".equals(uri.getScheme()))
                && uri.getHost() != null && uri.getUserInfo() == null && uri.getPort() == -1;
        return file || object;
    }
}
