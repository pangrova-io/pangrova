package org.pangrova.connector.iceberg;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

/** Shared provider-neutral single original PUT and bounded exact historical read-back. No owner acquisition. */
final class IcebergOriginalObjectTransfer {
    @FunctionalInterface
    interface Upload {
        CatalogObjectMembership.Receipt upload(String uri, InputStream input, long size, String sha256)
                throws IOException;
        default void chargeRange(long bytes) throws IOException { }
    }

    private final CatalogObjectMembership.Scope scope;
    private final IcebergExactObjectScope objects;
    private final ObjectLocation location;
    private final ObjectStoreAccessor storage;

    IcebergOriginalObjectTransfer(CatalogObjectMembership.Scope scope, IcebergExactObjectScope objects,
            ObjectLocation location, ObjectStoreAccessor storage) {
        this.scope = Objects.requireNonNull(scope);
        this.objects = Objects.requireNonNull(objects);
        this.location = Objects.requireNonNull(location);
        this.storage = Objects.requireNonNull(storage);
        if (!Sha256Digests.equalSha256(scope.namespaceId(), location.revisionScopeSha256())
                || storage.storageType() != location.profile().type() || !storage.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Iceberg writer requires its original immutable storage namespace");
        }
    }

    void requireTarget(String uri, long size) {
        location.exactTarget(objects.relative(uri), size);
    }

    ExactObjectRevision.Target requireWritableTarget(String uri, long size) {
        String relative = objects.relative(uri);
        return ReservedObjectTransfer.requireWritableTarget(storage, location, relative, size);
    }

    ExactObjectRevision putOriginal(String uri, InputStream input, long size) throws IOException {
        String relative = objects.relative(uri);
        var target = requireWritableTarget(uri, size);
        var original = ReservedObjectTransfer.putOriginal(storage, location, relative, target, input,
                "application/octet-stream");
        objects.require(uri, original);
        return original;
    }

    CatalogObjectMembership.Receipt verify(String uri, ExactObjectRevision original, long size, String sha256)
            throws IOException {
        return verify(uri, original, size, sha256, () -> {});
    }

    CatalogObjectMembership.Receipt verify(String uri, ExactObjectRevision original, long size, String sha256,
            Runnable active) throws IOException {
        requireTarget(uri, size);
        if (original == null) throw new IOException("Iceberg original acknowledged object is unavailable");
        String relative = objects.require(uri, original);
        if (size != original.sizeBytes()) throw new IOException("Iceberg acknowledged object size differs");
        var observed = ReservedObjectTransfer.verifyOriginal(storage, location, relative,
                new ReservedObjectTransfer.Intent(location.exactTarget(relative, size), sha256), original, active);
        return new CatalogObjectMembership.Receipt(scope.namespaceId(), uri, observed.revision().versionId(),
                observed.revision().sizeBytes(), observed.sha256());
    }

}
