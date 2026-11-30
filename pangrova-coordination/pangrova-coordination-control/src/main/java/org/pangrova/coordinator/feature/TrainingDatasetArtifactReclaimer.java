package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaim;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Exact backend-version reclaim under the immutable catalog and generation scope. */
final class TrainingDatasetArtifactReclaimer {
    private final CatalogRegistry catalogs;
    private final SecretResolver secrets;

    TrainingDatasetArtifactReclaimer(CatalogRegistry catalogs, SecretResolver secrets) {
        this.catalogs = Objects.requireNonNull(catalogs);
        this.secrets = Objects.requireNonNull(secrets);
    }

    void reclaim(Version version, java.util.List<ArtifactReclaim> receipts,
            java.util.function.Consumer<ArtifactReclaim> acknowledged) {
        if (receipts.isEmpty()) {
            return;
        }
        ArtifactStorageAuthority authority = TrainingDatasetStorageAuthority.requireCurrent(catalogs, version);
        if (!authority.getRequireS3Version()) {
            throw new IllegalStateException("Storage backend lacks an exact generation reclaim contract");
        }
        // Resolve only local credential settings, never accept client or task-supplied credentials.
        var descriptor = catalogs.getCatalog(authority.getCatalog().getCatalogName()).getDescriptor();
        if (!org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor)
                .equals(authority.getCatalog())) {
            throw new IllegalStateException("Training Dataset reclaim catalog changed before storage binding");
        }
        Map<String, String> properties = descriptor.properties();
        String tenant = version.definition().key().id().tenantId();
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", secret(properties, "native.storage.s3.access-key", tenant));
        credentials.put("secret-access-key", secret(properties, "native.storage.s3.secret-key", tenant));
        String token = properties.getOrDefault("native.storage.s3.security-token", "");
        if (!token.isEmpty()) {
            credentials.put("session-token", SecretTemplates.resolve(secrets, token, tenant));
        }
        var location = TrainingDatasetStorageAuthority.exactLocation(authority, descriptor, credentials);
        try (var provider = ObjectStoreProviders.open(location.profile().type(), getClass().getClassLoader())) {
            var accessor = provider.accessor(location.profile());
            for (ArtifactReclaim receipt : receipts) {
                var revision = revisionFor(authority, version.export().orElseThrow().jobId(), location, receipt);
                try {
                    accessor.reclaimRevision(location, revision, receipt.checksumSha256());
                } catch (IOException failure) {
                    throw new IllegalStateException("Exact Training Dataset artifact reclaim failed", failure);
                }
                acknowledged.accept(receipt);
            }
        }
    }

    /** Adapt historical S3-only metadata only after requireCurrent confirms the stored deployment. */
    static ExactObjectRevision revisionFor(ArtifactStorageAuthority authority, String approvedJobId,
            ObjectLocation location, ArtifactReclaim receipt) {
        var root = TrainingDatasetStorageAuthority.canonicalRoot(authority.getRootUri());
        String prefix = "/" + location.baseKey() + "/";
        if (!authority.getRequireS3Version() || location.profile().type() != StorageType.S3
                || !"s3".equals(root.getScheme())
                || !location.profile().bucket().equals(root.getAuthority())
                || !prefix.equals(root.getPath().replaceAll("/+$", "") + "/")
                || !TrainingDatasetStorageAuthority.ownsObject(authority, receipt.uri())
                || !approvedJobId.equals(receipt.jobId())) {
            throw new IllegalStateException("Training Dataset reclaim receipt escapes stored export authority");
        }
        String objectPath = TrainingDatasetStorageAuthority.canonicalRoot(receipt.uri()).getPath();
        var expected = location.exactRevision(objectPath.substring(prefix.length()),
                receipt.s3VersionId(), receipt.sizeBytes());
        if (authority.getExactRevisionScopeSha256().isEmpty()) {
            if (receipt.exactRevision().isPresent()) {
                throw new IllegalStateException("Historical authority cannot adopt a new revision proof");
            }
            return expected;
        }
        if (!expected.scopeSha256().equals(java.util.HexFormat.of()
                        .formatHex(authority.getExactRevisionScopeSha256().toByteArray()))
                || receipt.exactRevision().isEmpty() || !receipt.exactRevision().orElseThrow().equals(expected)) {
            throw new IllegalStateException("Persisted artifact revision differs from retirement authority");
        }
        return receipt.exactRevision().orElseThrow();
    }

    private String secret(Map<String, String> properties, String key, String tenant) {
        String result = SecretTemplates.resolve(secrets, properties.get(key), tenant);
        if (result == null || result.isBlank()) {
            throw new IllegalStateException("Training Dataset backend credentials are unavailable");
        }
        return result;
    }

}
