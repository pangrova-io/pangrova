package org.pangrova.connector.iceberg;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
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
        var target = location.exactTarget(relative, size);
        if (!target.equals(storage.requireReservedPutTarget(location, relative, size))) {
            throw new IllegalArgumentException("Iceberg reserved target differs from the validated provider route");
        }
        return target;
    }

    ExactObjectRevision putOriginal(String uri, InputStream input, long size) throws IOException {
        String relative = objects.relative(uri);
        var target = requireWritableTarget(uri, size);
        var original = storage.putReservedRevision(location, relative, input, size, "application/octet-stream");
        objects.require(uri, original);
        if (original.sizeBytes() != target.sizeBytes() || !original.objectKey().equals(target.objectKey())) {
            throw new IOException("Iceberg original PUT receipt differs from reserved object");
        }
        return original;
    }

    CatalogObjectMembership.Receipt verify(String uri, ExactObjectRevision original, long size, String sha256)
            throws IOException {
        requireTarget(uri, size);
        if (original == null) throw new IOException("Iceberg original acknowledged object is unavailable");
        String relative = objects.require(uri, original);
        if (size != original.sizeBytes()) throw new IOException("Iceberg acknowledged object size differs");
        var observed = ExactObjectRangeTransfer.digestReservedRevision(storage, location, original, relative, size);
        if (!Sha256Digests.equalSha256(sha256, observed)) {
            throw new IOException("Iceberg retained object bytes differ from the authored draft");
        }
        return new CatalogObjectMembership.Receipt(scope.namespaceId(), uri, original.versionId(),
                original.sizeBytes(), observed);
    }

}
