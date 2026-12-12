package org.pangrova.connector.api.metadata;

import org.pangrova.common.crypto.Sha256Digests;

import org.pangrova.common.api.annotation.Experimental;

/** Immutable accepted manifest proof plus the current deployment authorized to execute it. */
@Experimental
public record AcceptedSourceSnapshot(SourceCatalogDeployment deployment, String tenant,
        String tableId, long generation, String datasetUri, long version, String manifestRelativePath,
        byte[] manifestSha256, byte[] schemaSha256, long manifestSize, String namingScheme, String membershipId,
        long acceptedOriginRevision, String exactRevisionScopeSha256) {
    /** Stable domain for the original managed source storage route; credentials are not part of it. */
    public static final String REVISION_PROFILE = "managed-source-v2";
    private static final int MAX_RELATIVE_PATH_LENGTH = 2048;

    public AcceptedSourceSnapshot(SourceCatalogDeployment deployment, String tenant,
            String tableId, long generation, String datasetUri, long version, String manifestRelativePath,
            byte[] manifestSha256, byte[] schemaSha256, long manifestSize, String namingScheme, String membershipId,
            long acceptedOriginRevision) {
        this(deployment, tenant, tableId, generation, datasetUri, version, manifestRelativePath,
                manifestSha256, schemaSha256, manifestSize, namingScheme, membershipId, acceptedOriginRevision, "");
    }

    public AcceptedSourceSnapshot {
        java.util.Objects.requireNonNull(deployment);
        if (acceptedOriginRevision <= 0 || acceptedOriginRevision > deployment.revision()) {
            throw new IllegalArgumentException("Accepted origin revision differs from current source deployment");
        }
        requireSourceIdentity(tenant, tableId, generation, datasetUri);
        // Strict historical Lance output handles omit the optional scope field.
        exactRevisionScopeSha256 = java.util.Objects.requireNonNullElse(exactRevisionScopeSha256, "");
        requireAcceptedRevisionScope(datasetUri, exactRevisionScopeSha256, version, namingScheme,
                acceptedOriginRevision, deployment.revision());
        if (version <= 0 || manifestSize <= 0 || manifestSize > 256L * 1024 * 1024
                || manifestSha256.length != 32 || schemaSha256.length != 32
                || !("V1".equals(namingScheme) || "V2".equals(namingScheme))
                || !Sha256Digests.isSha256Hex(membershipId)) {
            throw new IllegalArgumentException("Invalid accepted source snapshot");
        }
        requireRelativePath(manifestRelativePath);
        if (!manifestRelativePath.equals("_pangrova/prepared/" + membershipId + ".manifest")) {
            throw new IllegalArgumentException("Accepted source manifest path differs from its intent membership");
        }
        manifestSha256 = manifestSha256.clone();
        schemaSha256 = schemaSha256.clone();
    }
    @Override public byte[] manifestSha256() { return manifestSha256.clone(); }
    @Override public byte[] schemaSha256() { return schemaSha256.clone(); }

    /** Validates the storage identity retained by both a connector snapshot and its task journal root. */
    public static void requireAcceptedRevisionScope(String datasetUri, String scope, long version,
            String namingScheme, long acceptedOriginRevision, long deploymentRevision) {
        // The original ordinary OSS identity is a metadata shape only. Its actual original V191/V192
        // authority and exact version receipts must independently be verified before a catalog accepts it.
        if (datasetUri.startsWith("oss://") && version > 0 && scope != null && !scope.isEmpty()) {
            if (!Sha256Digests.isSha256Hex(scope) || !"V2".equals(namingScheme)
                    || acceptedOriginRevision != deploymentRevision) {
                throw new IllegalArgumentException("Invalid original OSS source identity");
            }
        } else {
            requireRevisionScope(datasetUri, scope);
        }
    }

    /** An absent historical scope is not an observed storage generation. */
    public static void requireRevisionScope(String datasetUri, String scope) {
        if (scope == null || (!scope.isEmpty()
                && (!datasetUri.startsWith("s3://") || !Sha256Digests.isSha256Hex(scope)))) {
            throw new IllegalArgumentException("Invalid managed source exact storage scope");
        }
    }

    private static void requireSourceIdentity(String tenant, String tableId, long generation, String datasetUri) {
        if (tenant == null || tenant.isBlank() || tableId == null || tableId.isBlank() || generation <= 0
                || datasetUri == null || datasetUri.isBlank()) {
            throw new IllegalArgumentException("Invalid accepted source snapshot");
        }
    }

    /**
     * Validates the storage-relative path without decoding or normalizing an untrusted identity.
     * The canonical dataset-relative object key is the single storage authority shared with the
     * Native Lance boundary: ASCII letters, digits and {@code / - _ . =} only.
     */
    public static void requireRelativePath(String path) {
        if (path == null || path.isEmpty() || path.length() > MAX_RELATIVE_PATH_LENGTH
                || path.startsWith("/") || path.endsWith("/")
                || !path.chars().allMatch(AcceptedSourceSnapshot::isCanonicalObjectKeyByte)
                || java.util.Arrays.stream(path.split("/", -1))
                        .anyMatch(part -> part.isEmpty() || part.equals(".") || part.equals(".."))) {
            throw new IllegalArgumentException("Invalid source relative object path");
        }
    }

    private static boolean isCanonicalObjectKeyByte(int value) {
        return (value >= '0' && value <= '9') || (value >= 'a' && value <= 'z') || (value >= 'A' && value <= 'Z')
                || value == '/' || value == '-' || value == '_' || value == '.' || value == '=';
    }
}
