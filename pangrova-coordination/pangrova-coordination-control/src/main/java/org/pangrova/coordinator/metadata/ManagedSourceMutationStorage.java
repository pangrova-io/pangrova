package org.pangrova.coordinator.metadata;

import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Exact accepted managed table storage resolved from the local catalog, never a caller-supplied route. */
final class ManagedSourceMutationStorage {
    private final SecretResolver secrets;

    ManagedSourceMutationStorage(SecretResolver secrets) {
        this.secrets = Objects.requireNonNull(secrets);
    }

    @FunctionalInterface
    interface Operation<T> {
        T run(ObjectStoreAccessor accessor, ObjectLocation location) throws IOException;
    }

    /** Borrow a normal provider owner for the complete bounded schema mutation call. */
    <T> T execute(CatalogDescriptor catalog, AcceptedSourceSnapshot source, Operation<T> operation)
            throws IOException {
        return execute(location(catalog, source), operation, false);
    }

    /** Only the independently qualified empty-event role uses the original S3/OSS two-slot provider route. */
    <T> T executeRealtime(CatalogDescriptor catalog, AcceptedSourceSnapshot source, Operation<T> operation)
            throws IOException {
        var location = OrdinaryPublicationStorage.exactManagedLocation(catalog, source.deployment(), source.tenant(),
                source.datasetUri(), source.exactRevisionScopeSha256(), secrets);
        return execute(location, operation, true);
    }

    private <T> T execute(ObjectLocation location, Operation<T> operation, boolean requireReservedWrite)
            throws IOException {
        try (var provider = ObjectStoreProviders.open(location.profile().type(), getClass().getClassLoader())) {
            var accessor = provider.accessor(location.profile());
            if (!accessor.supportsExactVersionReads()
                    || (requireReservedWrite && !accessor.supportsReservedPut(location))) {
                throw new IllegalStateException("Managed source mutation requires its versioned filesystem");
            }
            return operation.run(accessor, location);
        }
    }

    private ObjectLocation location(CatalogDescriptor catalog, AcceptedSourceSnapshot source) {
        if (!source.deployment().catalog().equals(catalog.name())
                || !source.deployment().incarnation().equals(catalog.incarnationId())
                || source.deployment().revision() != catalog.revision()
                || source.exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalArgumentException("Mutation storage must retain its exact accepted deployment");
        }
        Map<String, String> properties = catalog.properties();
        // The existing managed-source exact publication authority admits the S3 route only.
        // No new OSS capability is inferred here. ObjectStoreProviders remains the filesystem owner.
        CatalogStorageRoutingContract.requireS3Routing(properties);
        var credentials = new HashMap<String, String>();
        credentials.put("access-key-id", secret(properties, "native.storage.s3.access-key", source.tenant()));
        credentials.put("secret-access-key", secret(properties, "native.storage.s3.secret-key", source.tenant()));
        String token = properties.getOrDefault("native.storage.s3.security-token", "");
        if (!token.isEmpty()) {
            credentials.put("session-token", SecretTemplates.resolve(secrets, token, source.tenant()));
        }
        var location = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE, StorageType.S3,
                source.datasetUri(), properties.get("native.storage.s3.endpoint"),
                properties.get("native.storage.s3.region"), credentials,
                Map.of("path-style-access", properties.get("native.storage.s3.path-style-access")));
        if (!location.revisionScopeSha256().equals(source.exactRevisionScopeSha256())) {
            throw new IllegalArgumentException("Mutation storage differs from the original exact provider route");
        }
        return location;
    }

    private String secret(Map<String, String> properties, String key, String tenant) {
        String value = SecretTemplates.resolve(secrets, properties.get(key), tenant);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Managed source mutation requires its configured storage credentials");
        }
        return value;
    }
}
