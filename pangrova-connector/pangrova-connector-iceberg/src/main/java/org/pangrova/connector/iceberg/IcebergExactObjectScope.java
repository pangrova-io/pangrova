package org.pangrova.connector.iceberg;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectScope;

import java.util.Locale;
import java.util.Objects;

/** Shared exact read/write namespace for the private Iceberg SDK views. */
final class IcebergExactObjectScope {
    private final ObjectLocation location;
    private final String warehouse;
    private final String scheme;

    IcebergExactObjectScope(String warehouse, ObjectLocation location, ObjectStoreAccessorProvider owner) {
        this.location = Objects.requireNonNull(location);
        scheme = location.profile().type().name().toLowerCase(Locale.ROOT);
        this.warehouse = CatalogObjectScope.directory(scheme, warehouse, warehouse);
        var root = CatalogObjectScope.canonical(scheme, this.warehouse);
        var prefix = root.getPath().substring(1).replaceAll("/+$", "");
        if (!root.getAuthority().equals(location.profile().bucket()) || !prefix.equals(location.baseKey())
                || !prefix.equals(location.profile().prefix()) || owner.storageType() != location.profile().type()) {
            throw new IllegalArgumentException("Iceberg view requires exact provider warehouse");
        }
    }

    String relative(String path) {
        return CatalogObjectScope.object(scheme, warehouse, path).substring(warehouse.length());
    }

    String require(String path, ExactObjectRevision revision) {
        String relative = relative(path);
        if (!relative.equals(location.requireRevisionPath(location.profile().type(), revision))) {
            throw new IllegalArgumentException("Iceberg receipt differs from its file path");
        }
        return relative;
    }
}
