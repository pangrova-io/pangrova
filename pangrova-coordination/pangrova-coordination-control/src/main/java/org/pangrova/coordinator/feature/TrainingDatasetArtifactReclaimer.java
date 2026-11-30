package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaim;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;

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
        var root = TrainingDatasetStorageAuthority.canonicalRoot(authority.getRootUri());
        Map<String, String> properties = descriptor.properties();
        String tenant = version.definition().key().id().tenantId();
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", secret(properties, "native.storage.s3.access-key", tenant));
        credentials.put("secret-access-key", secret(properties, "native.storage.s3.secret-key", tenant));
        String token = properties.getOrDefault("native.storage.s3.security-token", "");
        if (!token.isEmpty()) {
            credentials.put("session-token", SecretTemplates.resolve(secrets, token, tenant));
        }
        var profile = new StorageProfile("training-dataset-retention", StorageType.S3, root.getAuthority(),
                root.getPath().substring(1), literal(properties, "native.storage.s3.endpoint"),
                literal(properties, "native.storage.s3.region"), credentials,
                Map.of("path-style-access", literal(properties, "native.storage.s3.path-style-access")));
        var location = new ObjectLocation(profile, root.getPath().substring(1));
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            for (ArtifactReclaim receipt : receipts) {
                if (!TrainingDatasetStorageAuthority.ownsObject(authority, receipt.uri())
                        || !receipt.jobId().equals(version.export().orElseThrow().jobId())) {
                    throw new IllegalStateException("Training Dataset reclaim receipt escapes stored export authority");
                }
                var object = TrainingDatasetStorageAuthority.canonicalRoot(receipt.uri());
                String relativePath = object.getPath().substring(root.getPath().length() + 1);
                try {
                    accessor.reclaimExactVersion(location, relativePath, receipt.s3VersionId(),
                            receipt.sizeBytes(), receipt.checksumSha256());
                } catch (IOException failure) {
                    throw new IllegalStateException("Exact Training Dataset artifact reclaim failed", failure);
                }
                acknowledged.accept(receipt);
            }
        }
    }

    private static ObjectStoreAccessorProvider provider() {
        ObjectStoreAccessorProvider selected = null;
        try {
            for (var candidate : ServiceLoader.load(ObjectStoreAccessorProvider.class,
                    TrainingDatasetArtifactReclaimer.class.getClassLoader())) {
                if (candidate.storageType() != StorageType.S3) {
                    candidate.close();
                    continue;
                }
                if (selected != null) {
                    candidate.close();
                    throw new IllegalStateException("Ambiguous exact S3 artifact reclaim provider");
                }
                selected = candidate;
            }
            if (selected == null) {
                throw new IllegalStateException("Exact S3 artifact reclaim provider is not installed");
            }
            return selected;
        } catch (RuntimeException failure) {
            if (selected != null) {
                selected.close();
            }
            throw failure;
        }
    }

    private String secret(Map<String, String> properties, String key, String tenant) {
        String result = SecretTemplates.resolve(secrets, properties.get(key), tenant);
        if (result == null || result.isBlank()) {
            throw new IllegalStateException("Training Dataset backend credentials are unavailable");
        }
        return result;
    }

    private static String literal(Map<String, String> properties, String key) {
        String result = properties.get(key);
        if (result == null || result.isBlank() || result.contains("${")) {
            throw new IllegalStateException("Training Dataset requires immutable literal storage routing settings");
        }
        return result;
    }
}
