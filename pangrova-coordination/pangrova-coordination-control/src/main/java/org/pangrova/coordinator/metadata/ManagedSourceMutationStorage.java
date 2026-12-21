package org.pangrova.coordinator.metadata;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.security.api.secret.SecretResolver;

import java.io.IOException;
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
        if (!source.datasetUri().startsWith("s3://")) {
            throw new IllegalArgumentException("Managed mutations require the accepted S3 provider");
        }
        return execute(location(catalog, source), operation, false);
    }

    /** A signed exact DELETE may only stage PG-reserved metadata objects in its original provider. */
    <T> T executeRowDeletion(CatalogDescriptor catalog, AcceptedSourceSnapshot source, Operation<T> operation)
            throws IOException {
        if (!source.datasetUri().startsWith("oss://")) return execute(catalog, source, operation);
        return execute(location(catalog, source), operation, true);
    }

    /** Staged index outputs require immutable reads and provider-reserved writes on the signed route. */
    <T> T executeScalarIndex(CatalogDescriptor catalog, AcceptedSourceSnapshot source, Operation<T> operation)
            throws IOException {
        return execute(location(catalog, source), operation, true);
    }

    /** Independently qualified empty-event initialization uses its own two-slot provider route. */
    <T> T executeRealtime(CatalogDescriptor catalog, AcceptedSourceSnapshot source, Operation<T> operation)
            throws IOException {
        return execute(location(catalog, source), operation, true);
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
        return OrdinaryPublicationStorage.exactManagedLocation(catalog, source.deployment(), source.tenant(),
                source.datasetUri(), source.exactRevisionScopeSha256(), secrets);
    }
}
