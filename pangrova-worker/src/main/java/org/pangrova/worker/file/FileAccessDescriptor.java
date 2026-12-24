package org.pangrova.worker.file;

import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.pangrova.file.api.access.FileStorageRoute;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.common.enums.StorageType;

/**
 * Credential-free description of one file operation, issued by the coordinator.
 *
 * <p>The coordinator authorizes the user and resolves the space root; the Worker
 * receives only the physical binding and supplies credentials from its own secret
 * boundary. Descriptors are short-lived and never carry access keys.</p>
 *
 * @param profileName     profile identity for diagnostics
 * @param type            backend type
 * @param bucket          bucket, container, or local root
 * @param prefix          profile prefix scope
 * @param endpoint        historical path/virtual endpoint, or empty for an explicit route
 * @param region          cloud region, or empty
 * @param pathStyleAccess whether path-style addressing is required
 * @param baseKey         bucket-relative space root
 * @param path            space-relative object path; empty for listings at the root
 * @param operation       head, list, read, write, delete, or an internal retention proof
 * @param expiresAtEpochMillis absolute expiry in epoch milliseconds
 * @param spaceId namespace incarnation, retained through rename and replaced after DROP
 * @param subject authenticated principal that received the grant
 * @param tenantId authenticated tenant that received the grant
 * @param profileIncarnationId exact storage-profile incarnation
 * @param profileRevision exact storage-profile definition revision
 * @param route          optional explicit addressing unavailable on the historical flag
 * @param retentionChallenge original signed requirements for an internal Stage retention proof
 * @param retentionStorageFence non-secret S3 route fences, present only in an internal retention grant
 * @param retentionWindow exact signed bounded interval, present only for internal retained media consumption
 */
public record FileAccessDescriptor(
        String profileName,
        StorageType type,
        String bucket,
        String prefix,
        String endpoint,
        String region,
        boolean pathStyleAccess,
        String baseKey,
        String path,
        String operation,
        long expiresAtEpochMillis,
        String spaceId,
        String subject,
        String tenantId,
        String profileIncarnationId,
        long profileRevision,
        @JsonInclude(JsonInclude.Include.NON_NULL) FileStorageRoute route,
        @JsonInclude(JsonInclude.Include.NON_NULL) StageObjectRetention.Challenge retentionChallenge,
        @JsonInclude(JsonInclude.Include.NON_NULL) StageObjectRetention.StorageFence retentionStorageFence,
        @JsonInclude(JsonInclude.Include.NON_NULL) StageObjectRetention.Window retentionWindow
) {

    /** Legacy path/virtual descriptor, with unchanged field names and interpretation. */
    @SuppressWarnings("checkstyle:ParameterNumber") // Retain the historical constructor for existing consumers.
    public FileAccessDescriptor(String profileName, StorageType type, String bucket, String prefix,
            String endpoint, String region, boolean pathStyleAccess, String baseKey, String path,
            String operation, long expiresAtEpochMillis, String spaceId, String subject, String tenantId,
            String profileIncarnationId, long profileRevision) {
        this(profileName, type, bucket, prefix, endpoint, region, pathStyleAccess, baseKey, path,
                operation, expiresAtEpochMillis, spaceId, subject, tenantId, profileIncarnationId,
                profileRevision, null, null, null, null);
    }

    /** Explicit storage route without an internal retention proof. */
    @SuppressWarnings("checkstyle:ParameterNumber")
    public FileAccessDescriptor(String profileName, StorageType type, String bucket, String prefix,
            String endpoint, String region, boolean pathStyleAccess, String baseKey, String path,
            String operation, long expiresAtEpochMillis, String spaceId, String subject, String tenantId,
            String profileIncarnationId, long profileRevision, FileStorageRoute route) {
        this(profileName, type, bucket, prefix, endpoint, region, pathStyleAccess, baseKey, path,
                operation, expiresAtEpochMillis, spaceId, subject, tenantId, profileIncarnationId, profileRevision,
                route, null, null, null);
    }

    public FileAccessDescriptor {
        Objects.requireNonNull(profileName, "profileName must not be null");
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(bucket, "bucket must not be null");
        Objects.requireNonNull(baseKey, "baseKey must not be null");
        operation = org.pangrova.file.api.enums.FileOperation.parse(operation).wireName();
        prefix = prefix == null ? "" : prefix;
        endpoint = endpoint == null ? "" : endpoint;
        region = region == null ? "" : region;
        path = path == null ? "" : path;
        if (route != null) route.requireCompatible(type, endpoint, pathStyleAccess);
        boolean window = "retention_window".equals(operation);
        boolean retention = window || "retention_proof".equals(operation);
        if (retention != (retentionChallenge != null) || retention != (retentionStorageFence != null)
                || window != (retentionWindow != null) || (retention && type != StorageType.S3)) {
            throw new IllegalArgumentException("Retention grant, S3 route and exact challenge must be issued together");
        }
        if (window) {
            retentionWindow.requireExtent(retentionChallenge.revision());
        } else if (retention) {
            retentionChallenge.requireInlineProofBudget();
        }
        java.util.UUID.fromString(Objects.requireNonNull(spaceId, "spaceId"));
        java.util.UUID.fromString(Objects.requireNonNull(profileIncarnationId, "profileIncarnationId"));
        if (subject == null || subject.isBlank() || tenantId == null || tenantId.isBlank()
                || profileRevision <= 0) {
            throw new IllegalArgumentException("File descriptor requires a subject, tenant and profile revision");
        }
    }

    /** Rebuilds the credential-free profile the Worker will access. */
    public StorageProfile profile() {
        Map<String, String> options = route == null
                ? Map.of("path-style-access", Boolean.toString(pathStyleAccess)) : route.options();
        if (retentionStorageFence != null) {
            var retainedOptions = new java.util.HashMap<>(options);
            retainedOptions.putAll(retentionStorageFence.options());
            options = retainedOptions;
        }
        return new StorageProfile(profileName, type, bucket, prefix,
                route == null ? endpoint : route.endpoint(), region, Map.of(), options);
    }

    /** Requires the descriptor to still be valid at the given epoch millisecond. */
    public FileAccessDescriptor requireUnexpired(long nowEpochMillis) {
        if (expiresAtEpochMillis <= nowEpochMillis) {
            throw new org.pangrova.common.exception.PangrovaException(
                    org.pangrova.common.enums.PangrovaErrorCode.ACCESS_DENIED,
                    "File access descriptor has expired");
        }
        return this;
    }
}
