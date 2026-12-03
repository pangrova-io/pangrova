package org.pangrova.testing.integration.catalog;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Actual file-backed versioned SPI test fixture. No provider SDK or real cloud environment is implied. */
final class PaimonSdkObjectStoreFixture implements ObjectStoreAccessor, PaimonSdkStorageProbe {
    private final StorageType type;
    private final Path directory;
    private final Map<ExactObjectRevision, Path> versions = new HashMap<>();
    private final Map<String, ExactObjectRevision> current = new HashMap<>();
    private int puts;
    private int ranges;

    PaimonSdkObjectStoreFixture(StorageType type, Path directory) {
        this.type = type;
        this.directory = directory;
    }

    @Override public ObjectStoreAccessorProvider provider() {
        return new ObjectStoreAccessorProvider() {
            @Override public StorageType storageType() { return type; }
            @Override public ObjectStoreAccessor accessor(StorageProfile profile) {
                if (profile.type() != type) throw new AssertionError("Wrong provider");
                return PaimonSdkObjectStoreFixture.this;
            }
            @Override public void close() { }
        };
    }

    @Override public StorageType storageType() { return type; }
    @Override public boolean supportsExactVersionReads() { return true; }
    @Override public boolean supportsReservedPut(ObjectLocation location) { return location.profile().type() == type; }
    @Override public ExactObjectRevision.Target requireReservedPutTarget(ObjectLocation location, String path, long size) {
        if (!supportsReservedPut(location)) throw new UnsupportedOperationException();
        return location.exactTarget(path, size);
    }

    @Override public synchronized ExactObjectRevision putReservedRevision(ObjectLocation location, String path,
            InputStream data, long size, String contentType) throws IOException {
        puts++;
        var receipt = location.exactRevision(path, UUID.randomUUID().toString(), size);
        Path file = Files.createTempFile(directory, "ack-", ".bin");
        try (var out = Files.newOutputStream(file)) {
            if (data.transferTo(out) != size) throw new IOException("Wrong submitted size");
        }
        versions.put(receipt, file);
        current.put(path, receipt);
        return receipt;
    }

    @Override public synchronized FileStat statRevision(ObjectLocation location, ExactObjectRevision receipt) {
        String path = location.requireRevisionPath(type, receipt);
        if (!versions.containsKey(receipt)) {
            throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND, "Exact acknowledged version unavailable");
        }
        return new FileStat(path, receipt.sizeBytes(), Instant.EPOCH, "ignored", null, receipt.versionId(),
                null, receipt.versionId());
    }

    @Override public synchronized FileStat statReservedRevision(ObjectLocation location, ExactObjectRevision receipt) {
        return statRevision(location, receipt);
    }

    @Override public synchronized InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision receipt,
            long offset, long length) throws IOException {
        location.requireRevisionPath(type, receipt);
        if (offset < 0 || length < 0 || length > receipt.sizeBytes() - offset) throw new IOException("Invalid range");
        var file = versions.get(receipt);
        if (file == null) throw new IOException("Missing exact acknowledgement");
        ranges++;
        var input = Files.newInputStream(file);
        try {
            input.skipNBytes(offset);
        } catch (IOException failure) {
            input.close();
            throw failure;
        }
        return new FilterInputStream(input) {
            private long remaining = length;
            @Override public int read() throws IOException {
                if (remaining == 0) return -1;
                int result = in.read();
                if (result >= 0) remaining--;
                return result;
            }
            @Override public long skip(long requested) throws IOException {
                long n = in.skip(Math.min(remaining, requested));
                remaining -= n;
                return n;
            }
            @Override public int read(byte[] bytes, int from, int amount) throws IOException {
                if (remaining == 0) return -1;
                int n = in.read(bytes, from, (int) Math.min(remaining, amount));
                if (n > 0) remaining -= n;
                return n;
            }
        };
    }

    /** Introduce later versions at every same physical current name, without changing earlier acknowledged versions. */
    @Override public synchronized void replaceCurrent(ObjectLocation location) throws IOException {
        for (var item : current.entrySet()) {
            var prior = item.getValue();
            var replaced = location.exactRevision(item.getKey(), UUID.randomUUID().toString(), prior.sizeBytes());
            Path file = Files.createTempFile(directory, "other-", ".bin");
            try (var bytes = new java.io.RandomAccessFile(file.toFile(), "rw")) {
                bytes.setLength(prior.sizeBytes());
            }
            versions.put(replaced, file);
            item.setValue(replaced);
        }
    }

    /** Model one exact retained version being unavailable, without substituting its current replacement. */
    @Override public synchronized AutoCloseable withdrawRevision(ObjectLocation location, ExactObjectRevision receipt) {
        location.requireRevisionPath(type, receipt);
        Path file = versions.remove(receipt);
        if (file == null) throw new AssertionError("Version already unavailable");
        return () -> {
            synchronized (this) {
                if (versions.putIfAbsent(receipt, file) != null) {
                    throw new AssertionError("Withdrawn revision unexpectedly recreated");
                }
            }
        };
    }

    @Override public int puts() { return puts; }
    @Override public int ranges() { return ranges; }

    @Override public FileStat head(ObjectLocation location, String path) { throw forbidden(); }
    @Override public InputStream openRange(ObjectLocation location, String path, long offset, long length,
            String expectedVersion) { throw forbidden(); }
    @Override public FileStat put(ObjectLocation location, String path, InputStream data, long size,
            String contentType) { throw forbidden(); }
    @Override public MultipartUpload beginMultipart(ObjectLocation location, String path, String contentType) {
        throw forbidden();
    }
    @Override public UploadedPart uploadPart(MultipartUpload upload, int partNumber, InputStream data, long size) {
        throw forbidden();
    }
    @Override public FileStat completeMultipart(MultipartUpload upload, List<UploadedPart> parts) { throw forbidden(); }
    @Override public void abortMultipart(MultipartUpload upload) { throw forbidden(); }
    @Override public FileListing list(ObjectLocation location, String prefix, String pageToken, int pageSize) {
        throw forbidden();
    }
    @Override public void delete(ObjectLocation location, String path, String expectedVersion) { throw forbidden(); }

    private static AssertionError forbidden() { return new AssertionError("Mutable or unqualified provider operation"); }
}
