package org.pangrova.protocol.storage;

import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.Checksum;

/** Non-secret exact catalog deployment and generation-root identity. */
public final class ArtifactStorageAuthorityContract {
    public static final long MAX_VERSIONED_OBJECT_BYTES = 64L * 1024 * 1024;
    public static final int MAX_TABULAR_COHORT_OBJECTS = 1024;
    public static final int MAX_TABULAR_COHORT_REPORT_BYTES = 4 * 1024 * 1024;
    private static final int MAX_ROOT_URI_LENGTH = 8192;

    private ArtifactStorageAuthorityContract() {}

    /** Rejects incomplete catalog identities, storage roots and version requirements. */
    public static void validate(ArtifactStorageAuthority authority) {
        var catalog = authority.getCatalog();
        String root = authority.getRootUri();
        if (!authority.hasCatalog() || !authority.getUnknownFields().asMap().isEmpty()
                || !catalog.getUnknownFields().asMap().isEmpty()
                || catalog.getCatalogName().isBlank() || catalog.getConnectorProvider().isBlank()
                || catalog.getCatalogIncarnationId().isBlank() || catalog.getCatalogRevision() <= 0
                || catalog.getConfigurationFingerprint().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || catalog.getConfigurationFingerprint().getDigest().size() != 32
                || root.isBlank() || root.length() > MAX_ROOT_URI_LENGTH
                || !(root.startsWith("/") || root.startsWith("file:/") || root.startsWith("s3://"))
                || authority.getRequireS3Version() != root.startsWith("s3://")) {
            throw new IllegalArgumentException(
                    "Artifact storage requires an exact authorized catalog deployment and root");
        }
    }

    /** Prefix identity is an additional check; the actual backend resolver also normalizes paths. */
    public static boolean contains(ArtifactStorageAuthority authority, String uri, boolean allowRoot) {
        String root = authority.getRootUri();
        String prefix = root.endsWith("/") ? root : root + "/";
        return (allowRoot && root.equals(uri)) || uri.startsWith(prefix) && !uri.equals(root);
    }
}
