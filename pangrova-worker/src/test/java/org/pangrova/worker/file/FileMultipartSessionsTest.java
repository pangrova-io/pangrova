package org.pangrova.worker.file;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.MultipartUpload;
import org.pangrova.filesystem.local.object.LocalObjectStoreAccessorProvider;

import static org.assertj.core.api.Assertions.assertThat;

class FileMultipartSessionsTest {
    private static final long EXPIRY = 2_000_000_000_000L;

    @TempDir Path root;

    @Test
    void idleMultipartMaintenanceProcessesBoundedExpiredSessionsAndKeepsFreshOne() throws IOException {
        var now = new AtomicLong(1_000L);
        try (FileSpaceFileResource clocked = clocked(now)) {
            var stale = new java.util.ArrayList<MultipartUpload>();
            int count = FileMultipartSessions.MAX_ABORTS_PER_TICK + 2;
            for (int i = 0; i < count; i++) {
                var upload = clocked.beginMultipart(writeGrant(EXPIRY), null);
                clocked.uploadPart(writeGrant(EXPIRY), upload.uploadId(), 1, 1, stream("x"));
                stale.add(upload);
            }
            now.set(1_001L);
            MultipartUpload fresh = clocked.beginMultipart(writeGrant(EXPIRY), null);
            now.set(1_000L + FileSpaceFileResource.MULTIPART_SESSION_MILLIS);

            var first = clocked.cleanupExpiredMultipartUploads();
            assertThat(first.attempted()).isEqualTo(FileMultipartSessions.MAX_ABORTS_PER_TICK);
            assertThat(first.settled()).isEqualTo(first.attempted());
            assertThat(first.scanned()).isLessThanOrEqualTo(FileMultipartSessions.MAX_SCAN_PER_TICK);
            var second = clocked.cleanupExpiredMultipartUploads();
            assertThat(second.attempted()).isEqualTo(2);
            assertThat(second.settled()).isEqualTo(2);
            Path parts = root.resolve(".pangrova-multipart");
            for (var retired : stale) assertThat(parts.resolve(retired.uploadId())).doesNotExist();
            assertThat(parts.resolve(fresh.uploadId())).exists();
            var empty = clocked.cleanupExpiredMultipartUploads();
            assertThat(empty.attempted()).isZero();
            clocked.close();
            assertThat(parts.resolve(fresh.uploadId())).exists();
        }
    }

    @Test
    void ordinaryClosePreservesCallerInterruptAndDoesNotRetireFreshUpload() throws Exception {
        var now = new AtomicLong(1_000L);
        try (FileSpaceFileResource clocked = clocked(now)) {
            var fresh = clocked.beginMultipart(writeGrant(EXPIRY), null);
            var outcome = new java.util.concurrent.CompletableFuture<Boolean>();
            var closer = new Thread(() -> {
                Thread.currentThread().interrupt();
                try {
                    clocked.close();
                    outcome.complete(Thread.currentThread().isInterrupted());
                } catch (RuntimeException failure) {
                    outcome.completeExceptionally(failure);
                }
            });
            closer.start();
            assertThat(outcome.get(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            closer.join();
            assertThat(root.resolve(".pangrova-multipart").resolve(fresh.uploadId())).exists();
        }
    }

    @Test
    void failedExpiredCleanupRetainsOwnershipForRetry() throws IOException {
        AtomicLong now = new AtomicLong(1_000L);
        try (FileSpaceFileResource origin = clocked(now)) {
            MultipartUpload stale = origin.beginMultipart(writeGrant(EXPIRY), null);
            origin.uploadPart(writeGrant(EXPIRY), stale.uploadId(), 1, 1, stream("x"));
            Path parts = root.resolve(".pangrova-multipart").resolve(stale.uploadId());
            Path saved = root.resolve("saved-parts");
            Files.move(parts, saved);
            Files.createSymbolicLink(parts, saved);
            now.set(1_000L + FileSpaceFileResource.MULTIPART_SESSION_MILLIS);
            var first = origin.cleanupExpiredMultipartUploads();
            assertThat(first.attempted()).isEqualTo(1);
            assertThat(first.failed()).isEqualTo(1);
            assertThat(saved.resolve("00001.part")).exists();
            Files.delete(parts);
            Files.move(saved, parts);
            var retry = origin.cleanupExpiredMultipartUploads();
            assertThat(retry.settled()).isEqualTo(1);
            assertThat(parts).doesNotExist();
        }
    }

    private FileSpaceFileResource clocked(AtomicLong now) {
        return new FileSpaceFileResource(new ObjectStoreAccessorFactory(List.of(new LocalObjectStoreAccessorProvider())),
                "file-plane-test-secret", JsonMapperFactory.create(), now::get, event -> {});
    }

    private FileAccessDescriptor writeGrant(long expiry) {
        return new FileAccessDescriptor("local", StorageType.LOCAL, root.toString(), "", "", "",
                false, "volumes/media/raw/landing", "videos/session.bin", "write", expiry,
                "00000000-0000-0000-0000-000000000001", "alice", "tenant-a",
                "00000000-0000-0000-0000-000000000002", 1L);
    }

    private static InputStream stream(String value) {
        return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
    }
}
