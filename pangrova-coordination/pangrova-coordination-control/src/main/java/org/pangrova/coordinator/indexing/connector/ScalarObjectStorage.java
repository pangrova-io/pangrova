package org.pangrova.coordinator.indexing.connector;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Resolves an exact object namespace from the current tenant-visible catalog for each index operation. */
@Internal
public final class ScalarObjectStorage {
    private final String root;
    private final StorageType provider;
    private final ScalarArtifactIntents receipts;
    private final SecretResolver secrets;

    private ScalarObjectStorage(String root, StorageType provider, ScalarArtifactIntents receipts,
            SecretResolver secrets) {
        this.root = root;
        this.provider = provider;
        this.receipts = Objects.requireNonNull(receipts);
        this.secrets = Objects.requireNonNull(secrets);
    }

    /** Non-object roots retain their connector file service. A remote root requires explicit catalog credentials. */
    public static Optional<ScalarObjectStorage> forRoot(String root, ScalarArtifactIntents receipts,
            SecretResolver secrets) {
        String directory = root.replaceAll("/+$", "");
        return StorageObjectScope.remoteProvider(directory)
                .map(type -> new ScalarObjectStorage(directory, type, receipts, secrets));
    }

    FileSystemAccessor resolve(CatalogDescriptor descriptor, String tenant, String schema) {
        return resolve(descriptor, tenant, schema, null);
    }

    /** Bind every provider call to this statement's original deadline and execution authority. */
    public FileSystemAccessor resolveBounded(
            CatalogDescriptor descriptor,
            String tenant,
            String schema,
            java.util.function.Supplier<java.time.Duration> remaining) {
        return resolve(descriptor, tenant, schema, Objects.requireNonNull(remaining));
    }

    private FileSystemAccessor resolve(
            CatalogDescriptor descriptor,
            String tenant,
            String schema,
            java.util.function.Supplier<java.time.Duration> remaining) {
        var scope = new ScalarArtifactIntents.ObjectScope(tenant, descriptor.name(), schema,
                descriptor.incarnationId(), descriptor.revision());
        var properties = descriptor.properties();
        String scheme = provider.name().toLowerCase(Locale.ROOT);
        StorageObjectScope.object(scheme, properties.get("warehouse"), root);
        String prefix = "native.storage." + scheme + ".";
        Map<String, String> options;
        if (provider == StorageType.OSS) {
            options = CatalogStorageRoutingContract.originalOssEncryptionOptions(properties);
        } else {
            CatalogStorageRoutingContract.requireS3Routing(properties);
            options = Map.of("path-style-access", properties.get(prefix + "path-style-access"));
        }
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", credential(properties.get(prefix + "access-key"), tenant));
        credentials.put("secret-access-key", credential(properties.get(prefix + "secret-key"), tenant));
        String token = properties.getOrDefault(prefix + "security-token", "");
        if (!token.isEmpty()) credentials.put("session-token", credential(token, tenant));
        var location = ObjectLocation.forRoot("scalar-index", provider, root,
                properties.get(prefix + "endpoint").replaceAll("/+$", ""), properties.get(prefix + "region"),
                credentials, options);
        return new ScalarObjectFiles(receipts, scope, root, location, remaining);
    }

    private String credential(String value, String tenant) {
        String resolved = SecretTemplates.resolve(secrets, value, tenant);
        if (resolved == null || resolved.isBlank()) {
            throw new IllegalArgumentException("Index storage requires explicit credentials for the current tenant");
        }
        return resolved;
    }
}
