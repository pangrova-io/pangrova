package org.pangrova.testing.testkit.file;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Objects;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.api.object.UploadedPart;

/** Explicitly borrowed read-only views of actual provider capabilities for contract tests. */
public final class ReadOnlyObjectStoreAccessor {
    private ReadOnlyObjectStoreAccessor() {}

    /** The caller owns this facade; closing it closes the real underlying provider. */
    public static ObjectStoreAccessorProvider provider(ObjectStoreAccessorProvider owner) {
        Objects.requireNonNull(owner);
        return new ObjectStoreAccessorProvider() {
            @Override public StorageType storageType() { return owner.storageType(); }
            @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
                return of(owner.accessor(profile));
            }
            @Override public void close() { owner.close(); }
        };
    }

    /** The underlying accessor remains owned by its provider; only the read port is returned. */
    public static ObjectStoreAccessor of(ObjectStoreAccessor reader) {
        Objects.requireNonNull(reader);
        return new ReadOnlyPort() {
            @Override public StorageType storageType() { return reader.storageType(); }
            @Override public boolean supportsExactVersionReads() { return reader.supportsExactVersionReads(); }
            @Override public FileStat head(ObjectLocation location, String path) { return reader.head(location, path); }
            @Override public InputStream openRange(ObjectLocation location, String path, long offset, long length,
                    String expectedVersion) throws IOException {
                return reader.openRange(location, path, offset, length, expectedVersion);
            }
            @Override public FileStat statRevision(ObjectLocation location, ExactObjectRevision receipt) {
                return reader.statRevision(location, receipt);
            }
            @Override public FileStat statReservedRevision(ObjectLocation location, ExactObjectRevision receipt) {
                return reader.statReservedRevision(location, receipt);
            }
            @Override public InputStream openExactVersionRange(ObjectLocation location, FileStat admitted,
                    long offset, long length) throws IOException {
                return reader.openExactVersionRange(location, admitted, offset, length);
            }
            @Override public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision receipt,
                    long offset, long length) throws IOException {
                return reader.openRevisionRange(location, receipt, offset, length);
            }
            @Override public FileListing list(ObjectLocation location, String prefix, String pageToken, int pageSize) {
                return reader.list(location, prefix, pageToken, pageSize);
            }
        };
    }

    /** A read-only SPI view must reject every mandatory mutable operation. */
    private interface ReadOnlyPort extends ObjectStoreAccessor {
        @Override default FileStat put(ObjectLocation location, String path, InputStream input, long size,
                String contentType) { throw new UnsupportedOperationException(); }
        @Override default MultipartUpload beginMultipart(ObjectLocation location, String path, String contentType) {
            throw new UnsupportedOperationException();
        }
        @Override default UploadedPart uploadPart(MultipartUpload upload, int partNumber, InputStream input, long size) {
            throw new UnsupportedOperationException();
        }
        @Override default FileStat completeMultipart(MultipartUpload upload, List<UploadedPart> parts) {
            throw new UnsupportedOperationException();
        }
        @Override default void abortMultipart(MultipartUpload upload) { throw new UnsupportedOperationException(); }
        @Override default void delete(ObjectLocation location, String path, String expectedVersion) {
            throw new UnsupportedOperationException();
        }
    }
}
