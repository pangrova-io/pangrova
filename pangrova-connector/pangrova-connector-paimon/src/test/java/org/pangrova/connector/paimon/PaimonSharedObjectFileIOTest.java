package org.pangrova.connector.paimon;

import org.apache.paimon.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.NotSerializableException;
import java.io.ObjectOutputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** SPI ownership/stream tests; protocol qualification lives in the actual S3/OSS SDK tests. */
class PaimonSharedObjectFileIOTest {
    @TempDir java.nio.file.Path staging;

    @Test
    void seekPinsOneExactVersionAndOwnerCannotCloseBeforeStreamDrain() throws Exception {
        var owner = new Owner(StorageType.S3, true);
        owner.store.replace("schema", "first", new byte[]{1, 2, 3, 4, 5});
        var io = fileIO(owner, 32);
        var read = io.newInputStream(path(owner, "schema"));
        owner.store.replace("schema", "replacement", new byte[]{9, 9, 9, 9, 9});
        assertThat(read.read()).isEqualTo(1);
        read.seek(3);
        assertThat(read.readAllBytes()).containsExactly(4, 5);
        assertThat(owner.store.ranges).containsExactly("first:0:5", "first:3:2");
        assertThat(owner.store.heads).isEqualTo(1);
        assertThatThrownBy(io::close).hasMessageContaining("active streams");
        assertThat(owner.closes).isZero();
        read.close();
        io.close();
        io.close();
        assertThat(owner.closes).isEqualTo(1);
        assertThatThrownBy(() -> io.newInputStream(path(owner, "schema"))).hasMessageContaining("closed");
    }

    @Test
    void uncertainStreamCloseRetainsOwnershipUntilRetrySucceeds() throws Exception {
        var owner = new Owner(StorageType.S3, true);
        owner.store.replace("schema", "first", new byte[]{1, 2});
        owner.store.failCloseOnce = true;
        var io = fileIO(owner, 8);
        var read = io.newInputStream(path(owner, "schema"));
        assertThat(read.read()).isEqualTo(1);
        assertThatThrownBy(read::close).hasMessageContaining("uncertain close");
        assertThatThrownBy(io::close).hasMessageContaining("active streams");
        assertThat(owner.closes).isZero();
        read.close();
        io.close();
        assertThat(owner.closes).isEqualTo(1);
    }

    @Test
    void atomicCreateAndBoundedStageNeverUseOverwriteOrPublishPartial() throws Exception {
        var owner = new Owner(StorageType.S3, true);
        try (var io = fileIO(owner, 8)) {
            assertThat(io.tryToWriteAtomic(path(owner, "snapshot"), "abcdef")).isTrue();
            assertThat(io.tryToWriteAtomic(path(owner, "snapshot"), "other")).isFalse();
            try (var output = io.newOutputStream(path(owner, "manifest"), false)) {
                output.write(new byte[]{1, 2});
                output.write(new byte[]{3, 4});
                assertThat(output.getPos()).isEqualTo(4);
            }
            var tooLarge = io.newOutputStream(path(owner, "too-large"), false);
            tooLarge.write(new byte[]{1, 2});
            assertThatThrownBy(() -> tooLarge.write(new byte[8])).hasMessageContaining("byte limit");
            assertThatThrownBy(tooLarge::close).hasMessageContaining("draft aborted");
            assertThatThrownBy(tooLarge::close).hasMessageContaining("did not close successfully");
            assertThat(owner.store.current).containsOnlyKeys("snapshot", "manifest");
            assertThat(owner.store.createCalls).isEqualTo(3);
            assertThatThrownBy(() -> io.newOutputStream(path(owner, "snapshot"), true))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> io.rename(path(owner, "snapshot"), path(owner, "other")))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> io.delete(path(owner, "snapshot"), false))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> io.mkdirs(path(owner, "database")))
                    .isInstanceOf(UnsupportedOperationException.class);
            try (var drafts = java.nio.file.Files.list(staging)) {
                assertThat(drafts).isEmpty();
            }
        }
        assertThat(owner.closes).isEqualTo(1);
    }

    @Test
    void versionedOssReadDoesNotInventAtomicCreateOrFallback() throws Exception {
        var owner = new Owner(StorageType.OSS, false);
        owner.store.replace("schema", "oss-version", new byte[]{3, 4});
        try (var io = fileIO(owner, 8)) {
            try (var read = io.newInputStream(path(owner, "schema"))) {
                assertThat(read.readAllBytes()).containsExactly(3, 4);
            }
            assertThatThrownBy(() -> io.tryToWriteAtomic(path(owner, "new"), "x"))
                    .hasMessageContaining("authoritative external commit");
            assertThatThrownBy(() -> io.newOutputStream(path(owner, "new"), false))
                    .hasMessageContaining("authoritative external commit");
            assertThat(owner.store.createCalls).isZero();
            assertThat(owner.store.current).containsOnlyKeys("schema");
        }
    }

    @Test
    void scopePaginationAndSerializationRemainExplicit() throws Exception {
        var owner = new Owner(StorageType.S3, true);
        owner.store.replace("db/a", "one", new byte[]{1});
        owner.store.replace("db/sub/b", "two", new byte[]{2});
        try (var io = fileIO(owner, 8)) {
            assertThat(io.listStatus(path(owner, "db"))).extracting(status -> status.getPath().toString())
                    .containsExactlyInAnyOrder("s3://bucket/root/db/a", "s3://bucket/root/db/sub");
            assertThat(io.getFileStatus(path(owner, "db/sub")).isDir()).isTrue();
            assertThat(io.getFileStatus(path(owner, "db/sub")).getModificationTime()).isEqualTo(-1);
            assertThat(io.exists(path(owner, "absent"))).isFalse();
            assertThatThrownBy(() -> io.newInputStream(new Path("oss://bucket/root/db/a")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> io.newInputStream(new Path("s3://bucket/root-other/db/a")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> io.setRuntimeContext(Map.of("token", "other")))
                    .isInstanceOf(IllegalArgumentException.class);
            try (var serialized = new ObjectOutputStream(new ByteArrayOutputStream())) {
                assertThatThrownBy(() -> serialized.writeObject(io)).isInstanceOf(NotSerializableException.class);
            }
        }
    }

    @Test
    void failedProviderRetirementIsNotReportedAsSuccess() throws Exception {
        var owner = new Owner(StorageType.S3, true);
        owner.closeFailure = true;
        var io = fileIO(owner, 8);
        assertThatThrownBy(io::close).hasMessageContaining("retirement failed");
        assertThatThrownBy(io::close).hasMessageContaining("retirement failed");
        assertThat(owner.closes).isEqualTo(1);
    }

    private PaimonSharedObjectFileIO fileIO(Owner owner, long limit) {
        var profile = new StorageProfile("metadata", owner.type, "bucket", "root",
                "https://storage.example", "region", Map.of("access-key-id", "fixture", "secret-access-key", "secret"),
                Map.of("path-style-access", "false"));
        return new PaimonSharedObjectFileIO(path(owner, "").toString(), new ObjectLocation(profile, "root"),
                owner, staging.toAbsolutePath(), limit);
    }

    private static Path path(Owner owner, String relative) {
        return new Path((owner.type == StorageType.S3 ? "s3" : "oss") + "://bucket/root"
                + (relative.isEmpty() ? "" : "/" + relative));
    }

    private static final class Owner implements ObjectStoreAccessorProvider {
        private final StorageType type;
        private final Store store;
        private int closes;
        private boolean closeFailure;

        private Owner(StorageType type, boolean conditional) {
            this.type = type;
            store = new Store(type, conditional);
        }

        @Override public StorageType storageType() { return type; }
        @Override public ObjectStoreAccessor accessor(StorageProfile profile) { return store; }
        @Override public void close() {
            closes++;
            if (closeFailure) throw new IllegalStateException("fixture retirement failure");
        }
    }

    private static final class Store implements ObjectStoreAccessor {
        private final StorageType type;
        private final boolean conditional;
        private final Map<String, FileStat> current = new HashMap<>();
        private final Map<String, byte[]> versions = new HashMap<>();
        private final List<String> ranges = new ArrayList<>();
        private int heads;
        private int createCalls;
        private boolean failCloseOnce;

        private Store(StorageType type, boolean conditional) {
            this.type = type;
            this.conditional = conditional;
        }

        private FileStat replace(String path, String version, byte[] bytes) {
            var stat = new FileStat(path, bytes.length, Instant.EPOCH, "etag", null, version, null, version);
            current.put(path, stat);
            versions.put(version, bytes.clone());
            return stat;
        }

        @Override public StorageType storageType() { return type; }
        @Override public FileStat head(ObjectLocation location, String path) {
            heads++;
            if (!current.containsKey(path)) {
                throw new PangrovaException(PangrovaErrorCode.FILE_OBJECT_NOT_FOUND, "missing");
            }
            return current.get(path);
        }
        @Override public InputStream openRange(ObjectLocation location, String path, long offset,
                long length, String expectedVersion) {
            throw new AssertionError("Mutable range path must not be used");
        }
        @Override public boolean supportsExactVersionReads() { return true; }
        @Override public InputStream openExactVersionRange(ObjectLocation location, FileStat admitted,
                long offset, long length) {
            throw new AssertionError("Untyped historical range must not be used");
        }
        @Override public InputStream openRevisionRange(ObjectLocation location, ExactObjectRevision admitted,
                long offset, long length) {
            location.requireRevisionPath(storageType(), admitted);
            String version = admitted.versionId();
            ranges.add(version + ":" + offset + ":" + length);
            return new ByteArrayInputStream(versions.get(version), Math.toIntExact(offset), Math.toIntExact(length)) {
                @Override public void close() throws IOException {
                    if (failCloseOnce) {
                        failCloseOnce = false;
                        throw new IOException("uncertain close");
                    }
                    super.close();
                }
            };
        }
        @Override public boolean supportsExactConditionalCreate(ObjectLocation location) { return conditional; }
        @Override public Optional<FileStat> createIfAbsent(ObjectLocation location, String path, InputStream data,
                long size, String contentType) throws IOException {
            createCalls++;
            if (current.containsKey(path)) return Optional.empty();
            byte[] bytes = data.readAllBytes();
            if (bytes.length != size) throw new AssertionError("Invalid fixture input size");
            return Optional.of(replace(path, "created-" + createCalls, bytes));
        }
        @Override public FileStat put(ObjectLocation location, String path, InputStream data, long size,
                String contentType) { throw new AssertionError("Mutable PUT must never be used"); }
        @Override public MultipartUpload beginMultipart(ObjectLocation location, String path, String contentType) {
            throw new AssertionError("Multipart unqualified");
        }
        @Override public UploadedPart uploadPart(MultipartUpload upload, int partNumber, InputStream data, long size) {
            throw new AssertionError("Multipart unqualified");
        }
        @Override public FileStat completeMultipart(MultipartUpload upload, List<UploadedPart> parts) {
            throw new AssertionError("Multipart unqualified");
        }
        @Override public void abortMultipart(MultipartUpload upload) { throw new AssertionError("Multipart unqualified"); }
        @Override public FileListing list(ObjectLocation location, String prefix, String token, int pageSize) {
            String directory = prefix.isEmpty() ? "" : prefix + "/";
            var result = current.values().stream().filter(stat -> stat.path().startsWith(directory))
                    .sorted(java.util.Comparator.comparing(FileStat::path)).toList();
            // A real provider may return an empty nonterminal page; caller must continue.
            if (token == null && !result.isEmpty()) return new FileListing(List.of(), "next");
            return new FileListing(result, null);
        }
        @Override public void delete(ObjectLocation location, String path, String expectedVersion) {
            throw new AssertionError("Unqualified physical deletion");
        }
    }
}
