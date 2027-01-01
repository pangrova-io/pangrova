package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metastore.client.ManagedFormatIntentCodec.Identity;
import org.pangrova.metastore.client.TransferObject;
import org.pangrova.metastore.client.TransferTarget;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.server.coordinator.bootstrap.MetaNativeOriginalSlots.Store;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** One observer read for an already confirmed Meta slot. Only the local observer supplies credentials. */
final class MetaNativeTableRead implements AutoCloseable {
    private final Store store;
    private final String tableRoot;
    private final ObjectStoreAccessorProvider owner;

    private MetaNativeTableRead(Store store, String tableRoot, ObjectStoreAccessorProvider owner) {
        this.store = store;
        this.tableRoot = tableRoot;
        this.owner = owner;
    }

    static MetaNativeTableRead open(List<Store> warehouses, Identity identity) {
        var root = identity.tableRoot();
        var scope = identity.storageNamespaceSha256();
        Store selected = null;
        ObjectLocation route = null;
        for (var candidate : warehouses) {
            var location = select(candidate.location(), root, scope);
            if (location.isEmpty()) continue;
            if (selected != null) throw denied();
            selected = candidate;
            route = location.orElseThrow();
        }
        if (selected == null) throw denied();
        if (route == selected.location()) return new MetaNativeTableRead(selected, root, null);
        var provider = ObjectStoreProviders.openExplicit(route.profile());
        try {
            return new MetaNativeTableRead(new Store(route, provider.accessor(route.profile())), root, provider);
        } catch (RuntimeException | Error failed) {
            try { provider.close(); } catch (RuntimeException cleanup) { failed.addSuppressed(cleanup); }
            throw failed;
        }
    }

    /** Meta has already checked the signed warehouse and this table's identity in the same read.
     * Reconstruct the local child profile without accepting routing fields from the writer. */
    static Optional<ObjectLocation> select(ObjectLocation location, String tableRoot, String scope) {
        var profile = location.profile();
        var warehouse = "s3://" + profile.bucket() + "/" + location.baseKey();
        if (profile.type() != StorageType.S3 || !tableRoot.startsWith(warehouse + "/")) return Optional.empty();
        StorageObjectScope.object("s3", warehouse, tableRoot);
        if (profile.expectedBucketOwner() != null) {
            // An AWS receipt remains bound to the originally registered account and exact route.
            return Optional.of(location).filter(original -> Sha256Digests.equalSha256(original.revisionScopeSha256(), scope));
        }
        var endpoint = URI.create(profile.endpoint());
        if (!profile.name().equals(ExactSourceReadContract.ICEBERG_REVISION_PROFILE)
                || !location.baseKey().equals(profile.prefix())
                || !"us-east-1".equals(profile.region())
                || !profile.options().equals(Map.of("path-style-access", "true"))
                || !("127.0.0.1".equals(endpoint.getHost()) || "localhost".equals(endpoint.getHost()))
                || endpoint.getPort() < 1 || endpoint.getPort() > 65535
                || !profile.endpoint().equals("https://" + endpoint.getHost() + ":" + endpoint.getPort())) {
            return Optional.empty();
        }
        var child = ObjectLocation.forRoot(profile.name(), profile.type(), tableRoot, profile.endpoint(),
                profile.region(), profile.credentials(), profile.options());
        return Optional.of(child).filter(table -> Sha256Digests.equalSha256(table.revisionScopeSha256(), scope));
    }

    Store require(TransferObject original) {
        var ref = original.revision();
        return require(new TransferTarget(ref.provider(), ref.scopeSha256(), ref.objectKey(), ref.sizeBytes(),
                original.contentSha256()));
    }

    Store require(TransferTarget target) {
        if (!store.matches(target)) throw denied();
        var uri = "s3://" + store.location().profile().bucket() + "/" + target.objectKey();
        StorageObjectScope.object("s3", tableRoot, uri);
        return store;
    }

    @Override public void close() {
        if (owner != null) owner.close();
    }

    private static SecurityException denied() {
        return new SecurityException("Original native table is outside the observer's selected data scope");
    }
}
