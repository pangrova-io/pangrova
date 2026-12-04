package org.pangrova.protocol.storage;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.Checksum;

import java.net.URI;
import java.util.Optional;

/** Non-secret exact catalog deployment and generation-root identity. */
public final class ArtifactStorageAuthorityContract {
    public static final long MAX_VERSIONED_OBJECT_BYTES = 64L * 1024 * 1024;
    public static final int MAX_TABULAR_COHORT_OBJECTS = 1024;
    public static final int MAX_TABULAR_COHORT_REPORT_BYTES = 4 * 1024 * 1024;
    /** Domain name used by both control and execution when deriving the v2 filesystem scope. */
    public static final String REVISION_PROFILE = "artifact-generation-v2";
    private static final int MAX_ROOT_URI_LENGTH = 8192;

    private ArtifactStorageAuthorityContract() {}

    /** Rejects incomplete catalog identities, storage roots and version requirements. */
    public static void validate(ArtifactStorageAuthority authority) {
        if (!validCatalog(authority) || !validRootAndScope(authority)) {
            throw new IllegalArgumentException(
                    "Artifact storage requires an exact authorized catalog deployment and root");
        }
    }

    private static boolean validCatalog(ArtifactStorageAuthority authority) {
        var catalog = authority.getCatalog();
        return authority.hasCatalog() && authority.getUnknownFields().asMap().isEmpty()
                && catalog.getUnknownFields().asMap().isEmpty()
                && !catalog.getCatalogName().isBlank() && !catalog.getConnectorProvider().isBlank()
                && !catalog.getCatalogIncarnationId().isBlank() && catalog.getCatalogRevision() > 0
                && catalog.getConfigurationFingerprint().getAlgorithm() == Checksum.Algorithm.ALGORITHM_SHA256
                && catalog.getConfigurationFingerprint().getDigest().size() == 32;
    }

    private static boolean validRootAndScope(ArtifactStorageAuthority authority) {
        String root = authority.getRootUri();
        var scope = authority.getExactRevisionScopeSha256();
        return !root.isBlank() && root.length() <= MAX_ROOT_URI_LENGTH
                && (root.startsWith("/") || root.startsWith("file:/") || root.startsWith("s3://"))
                && authority.getRequireS3Version() == root.startsWith("s3://")
                && (scope.isEmpty() || (authority.getRequireS3Version() && scope.size() == 32));
    }

    /** Decode only the currently admitted S3 typed projection, independently of the caller's owner. */
    public static Optional<ExactObjectRevision> decodeTypedRevision(ArtifactObject object) {
        if (!object.hasExactRevision()) return Optional.empty();
        var revision = ObjectRevisionCodec.decode(object.getExactRevision());
        URI uri = URI.create(object.getOpaqueUri());
        if (revision.provider() != StorageType.S3 || !"s3".equals(uri.getScheme()) || uri.getHost() == null
                || uri.getUserInfo() != null || uri.getPort() != -1 || uri.getQuery() != null
                || uri.getFragment() != null || !uri.normalize().equals(uri)
                || !("/" + revision.objectKey()).equals(uri.getRawPath())
                || revision.sizeBytes() != object.getSizeBytes()
                || !revision.versionId().equals(object.getS3VersionId())) {
            throw new IllegalArgumentException("Typed artifact revision differs from its original S3 projection");
        }
        return Optional.of(revision);
    }

    /** A typed projection retains the frozen owner's scope; it cannot introduce a new provider or root. */
    public static void requireTypedRevision(ArtifactStorageAuthority authority, ArtifactObject object) {
        if (decodeTypedRevision(object).isEmpty()) return;
        validate(authority);
        if (!authority.getRequireS3Version() || authority.getExactRevisionScopeSha256().isEmpty()
                || !authority.getExactRevisionScopeSha256().equals(object.getExactRevision().getScopeSha256())
                || !contains(authority, object.getOpaqueUri(), false)) {
            throw new IllegalArgumentException("Typed artifact revision differs from its frozen storage authority");
        }
    }

    /** Prefix identity is an additional check; the actual backend resolver also normalizes paths. */
    public static boolean contains(ArtifactStorageAuthority authority, String uri, boolean allowRoot) {
        String root = authority.getRootUri();
        String prefix = root.endsWith("/") ? root : root + "/";
        return (allowRoot && root.equals(uri)) || uri.startsWith(prefix) && !uri.equals(root);
    }
}
