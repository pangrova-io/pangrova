package org.pangrova.protocol.storage;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;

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
        if (!validCatalog(authority) || !validServingRootAndScope(authority)) {
            throw invalidAuthority();
        }
    }

    /** Explicit frozen provider candidate for ordered metadata/report qualification only. */
    public static void validateQualifiedVersionedCandidate(ArtifactStorageAuthority authority) {
        if (!validCatalog(authority) || (!validServingRootAndScope(authority) && !validOssCandidate(authority))) {
            throw invalidAuthority();
        }
    }

    public static boolean isOssCandidate(ArtifactStorageAuthority authority) {
        return authority.getExactRevisionProvider() == ExactObjectRevisionRef.Provider.PROVIDER_OSS;
    }

    /** A typed version never borrows the S3 legacy projection of another provider. */
    public static Optional<StorageType> qualifiedVersionProvider(ArtifactStorageAuthority authority) {
        validateQualifiedVersionedCandidate(authority);
        return authority.getRequireS3Version() ? Optional.of(StorageType.S3)
                : isOssCandidate(authority) ? Optional.of(StorageType.OSS) : Optional.empty();
    }

    private static final int MAX_KEY_REFERENCE_LENGTH = 2048;

    /** A profile only selects transfer policy for an already scoped ordered export. */
    public static void requireVerifiedMultipart(org.pangrova.protocol.v2.ArtifactWriteBinding output) {
        var authority = output.getStorageAuthority();
        var provider = qualifiedVersionProvider(authority)
                .orElseThrow(ArtifactStorageAuthorityContract::invalidAuthority);
        var policy = output.getVerifiedMultipart();
        boolean s3 = provider == StorageType.S3;
        String key = policy.getKmsKeyId();
        boolean encrypted = "AES256".equals(policy.getEncryption()) ? key.isEmpty()
                : (s3 ? "aws:kms" : "KMS").equals(policy.getEncryption()) && !key.isBlank();
        if (output.getTabularOutputCohort() != org.pangrova.protocol.v2.TabularOutputCohort
                .TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1
                || output.getExecutionKind() != org.pangrova.protocol.v2.ArtifactExecutionKind
                        .ARTIFACT_EXECUTION_KIND_EXPORT
                || !output.getStagingUri().equals(authority.getRootUri())
                || authority.getExactRevisionScopeSha256().size() != 32
                || !policy.getUnknownFields().asMap().isEmpty() || !encrypted || key.length() > MAX_KEY_REFERENCE_LENGTH
                || key.chars().anyMatch(c -> Character.isWhitespace(c) || Character.isISOControl(c))
                || (s3 ? !policy.getExpectedBucketOwner().matches("[0-9]{12}")
                        : !policy.getExpectedBucketOwner().isEmpty())) {
            throw new IllegalArgumentException("Invalid verified multipart export policy");
        }
    }

    private static IllegalArgumentException invalidAuthority() {
        return new IllegalArgumentException(
                "Artifact storage requires an exact authorized catalog deployment and root");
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

    private static boolean validServingRootAndScope(ArtifactStorageAuthority authority) {
        String root = authority.getRootUri();
        var scope = authority.getExactRevisionScopeSha256();
        return !root.isBlank() && root.length() <= MAX_ROOT_URI_LENGTH
                && (root.startsWith("/") || root.startsWith("file:/") || root.startsWith("s3://"))
                && authority.getRequireS3Version() == root.startsWith("s3://")
                && authority.getExactRevisionProvider() == ExactObjectRevisionRef.Provider.PROVIDER_UNSPECIFIED
                && (scope.isEmpty() || (authority.getRequireS3Version() && scope.size() == 32));
    }

    private static boolean validOssCandidate(ArtifactStorageAuthority authority) {
        String root = authority.getRootUri();
        if (!isOssCandidate(authority) || authority.getRequireS3Version()
                || !root.startsWith("oss://") || root.length() > MAX_ROOT_URI_LENGTH
                || authority.getExactRevisionScopeSha256().size() != 32) {
            return false;
        }
        return canonicalObjectRoot(root);
    }

    private static boolean canonicalObjectRoot(String root) {
        URI uri = URI.create(root);
        return uri.getHost() != null && uri.getUserInfo() == null && uri.getPort() == -1
                && uri.getQuery() == null && uri.getFragment() == null && uri.normalize().equals(uri)
                && uri.getPath() != null && uri.getPath().length() > 1 && !uri.getRawPath().contains("//")
                && root.indexOf('%') < 0 && root.indexOf('\\') < 0;
    }

    /** Decode only the currently admitted S3 typed projection, independently of the caller's owner. */
    public static Optional<ExactObjectRevision> decodeTypedRevision(ArtifactObject object) {
        if (!object.hasExactRevision()) return Optional.empty();
        var revision = decodeProviderRevision(object);
        if (revision.provider() != StorageType.S3) {
            throw new IllegalArgumentException("Typed artifact revision differs from its original S3 projection");
        }
        return Optional.of(revision);
    }

    /** Decodes an explicitly qualified ordered receipt against its originally frozen storage scope. */
    public static Optional<ExactObjectRevision> requireQualifiedTypedRevision(
            ArtifactStorageAuthority authority, ArtifactObject object) {
        validateQualifiedVersionedCandidate(authority);
        if (!isOssCandidate(authority)) {
            requireTypedRevision(authority, object);
            return decodeTypedRevision(object);
        }
        if (!object.hasExactRevision()) {
            throw new IllegalArgumentException("Qualified OSS artifact requires its original typed provider receipt");
        }
        var revision = decodeProviderRevision(object);
        if (revision.provider() != StorageType.OSS
                || !authority.getExactRevisionScopeSha256().equals(object.getExactRevision().getScopeSha256())
                || !contains(authority, object.getOpaqueUri(), false)) {
            throw new IllegalArgumentException("Qualified OSS artifact differs from its frozen storage authority");
        }
        return Optional.of(revision);
    }

    private static ExactObjectRevision decodeProviderRevision(ArtifactObject object) {
        var revision = ObjectRevisionCodec.decode(object.getExactRevision());
        URI uri = URI.create(object.getOpaqueUri());
        String scheme = revision.provider() == StorageType.S3 ? "s3" : "oss";
        boolean legacyVersion = revision.provider() == StorageType.S3
                ? revision.versionId().equals(object.getS3VersionId()) : object.getS3VersionId().isEmpty();
        if (!scheme.equals(uri.getScheme()) || uri.getHost() == null
                || uri.getUserInfo() != null || uri.getPort() != -1 || uri.getQuery() != null
                || uri.getFragment() != null || !uri.normalize().equals(uri)
                || !("/" + revision.objectKey()).equals(uri.getRawPath())
                || revision.sizeBytes() != object.getSizeBytes() || !legacyVersion) {
            throw new IllegalArgumentException("Typed artifact revision differs from its original provider projection");
        }
        return revision;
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
