package org.pangrova.connector.iceberg;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.io.InputStream;
import java.util.HexFormat;
import java.util.Objects;

/** Shared provider-neutral single original PUT and bounded exact historical read-back. No owner acquisition. */
final class IcebergOriginalObjectTransfer {
    private static final int RANGE_BYTES = 8 * 1024 * 1024;
    private static final int BUFFER_BYTES = 64 * 1024;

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
        var observed = digest(relative, original);
        if (!Sha256Digests.equalSha256(sha256, observed)) {
            throw new IOException("Iceberg retained object bytes differ from the authored draft");
        }
        return new CatalogObjectMembership.Receipt(scope.namespaceId(), uri, original.versionId(),
                original.sizeBytes(), observed);
    }

    private String digest(String relative, ExactObjectRevision revision) throws IOException {
        var stat = storage.statReservedRevision(location, revision);
        if (!relative.equals(stat.path()) || !revision.versionId().equals(stat.immutableVersionId())
                || revision.sizeBytes() != stat.size()) {
            throw new IOException("Iceberg original PUT version is unavailable");
        }
        var digest = Sha256Digests.sha256();
        byte[] buffer = new byte[BUFFER_BYTES];
        for (long offset = 0; offset < revision.sizeBytes();) {
            long range = Math.min(RANGE_BYTES, revision.sizeBytes() - offset);
            try (var input = storage.openRevisionRange(location, revision, offset, range)) {
                long remaining = range;
                while (remaining > 0) {
                    int bytes = input.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                    if (bytes <= 0) throw new IOException("Incomplete exact Iceberg object range");
                    digest.update(buffer, 0, bytes);
                    remaining -= bytes;
                }
                if (input.read() != -1) throw new IOException("Iceberg exact object range exceeded its size");
            }
            offset += range;
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
