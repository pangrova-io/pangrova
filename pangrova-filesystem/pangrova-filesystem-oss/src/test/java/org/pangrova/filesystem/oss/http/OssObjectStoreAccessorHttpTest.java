package org.pangrova.filesystem.oss.http;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.blob.OssV1SdkClients;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual OSS SDK file-plane operations over the local verified TLS fixture. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OssObjectStoreAccessorHttpTest {
    @TempDir static Path directory;
    private OssHttpFixture http;

    @BeforeAll void start() throws Exception { http = new OssHttpFixture(directory); }
    @AfterAll void stop() throws Exception { if (http != null) http.close(); }

    @BeforeEach void reset() {
        http.reset();
        http.versionedMode = true;
        http.filePlaneMode = true;
        http.versioning = "Enabled";
    }

    @Test
    void v1SdkLegacyVirtualRouteCannotBeSilentlyReinterpretedAsCname() {
        String origin = "https://custom.example";
        var credentials = Map.of("access-key-id", "fixture-access", "secret-access-key", "fixture-secret");
        var profile = new StorageProfile("files", StorageType.OSS, "test-bucket", "files", origin,
                "cn-hangzhou", credentials, Map.of("path-style-access", "false"));
        var client = (com.aliyun.oss.OSSClient) OssV1SdkClients.explicit(profile).open();
        try {
            var actual = com.aliyun.oss.internal.OSSUtils.determineFinalEndpoint(
                    java.net.URI.create(origin), "test-bucket", client.getClientConfiguration());
            assertThat(actual.toString()).isEqualTo("https://test-bucket.custom.example");
            // Preserve the pinned builder's legacy false default; the base SDK configuration defaults true.
            var defaultRoute = com.aliyun.oss.internal.OSSUtils.determineFinalEndpoint(
                    java.net.URI.create(origin), "test-bucket", new com.aliyun.oss.ClientBuilderConfiguration());
            assertThat(defaultRoute).isEqualTo(actual);
            var baseRoute = com.aliyun.oss.internal.OSSUtils.determineFinalEndpoint(
                    java.net.URI.create(origin), "test-bucket", new com.aliyun.oss.ClientConfiguration());
            assertThat(baseRoute.toString()).isEqualTo(origin);
        } finally {
            client.shutdown();
        }
    }

    @Test
    void boundedReservedPutStatAndOpenUseOriginalOneAttemptAndNoLatestHead() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        var budget = java.time.Duration.ofSeconds(5);
        var shortBudget = java.time.Duration.ofMillis(600);
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            http.putVersion = "original-v1";
            var original = accessor.putReservedRevision(location, "original", new ByteArrayInputStream(new byte[]{3}),
                    1, null, budget);
            assertThat(original).isEqualTo(location.exactRevision("original", "original-v1", 1));
            assertThat(accessor.statReservedRevision(location, original, budget).size()).isOne();
            try (var bytes = accessor.openRevisionRange(location, original, 0, 1, budget)) {
                assertThat(bytes.readAllBytes()).containsExactly((byte) 3);
            }
            assertThat(http.puts).hasValue(1);
            assertThat(http.lastHeadVersion).isEqualTo("original-v1");

            try (var blocked = new OssHttpFixture.BodyBlock()) {
                http.controlBlock = blocked;
                assertThatThrownBy(() -> accessor.putReservedRevision(location, "new-attempt",
                        new ByteArrayInputStream(new byte[]{4}), 1, null, shortBudget))
                        .isInstanceOf(RuntimeException.class);
                assertThat(blocked.entered.getCount()).isZero();
                assertThat(http.puts).hasValue(1);
            } finally {
                http.controlBlock = null;
            }
            try (var blocked = new OssHttpFixture.BodyBlock()) {
                http.putAckBlock = blocked;
                assertThatThrownBy(() -> accessor.putReservedRevision(location, "unacknowledged",
                        new ByteArrayInputStream(new byte[]{4}), 1, null, shortBudget))
                        .isInstanceOf(RuntimeException.class);
                assertThat(blocked.entered.getCount()).isZero();
                assertThat(http.puts).hasValue(2);
            } finally {
                http.putAckBlock = null;
            }
            try (var blocked = new OssHttpFixture.BodyBlock()) {
                http.retentionHeadBlock = blocked;
                assertThatThrownBy(() -> accessor.statReservedRevision(location, original, shortBudget))
                        .isInstanceOf(RuntimeException.class);
                assertThat(blocked.entered.getCount()).isZero();
            } finally {
                http.retentionHeadBlock = null;
            }
            try (var blocked = new OssHttpFixture.BodyBlock()) {
                http.headerBlock = blocked;
                http.headerBlockPath = "/test-bucket/files/original";
                assertThatThrownBy(() -> accessor.openRevisionRange(location, original, 0, 1, shortBudget))
                        .isInstanceOf(RuntimeException.class);
                assertThat(blocked.entered.getCount()).isZero();
            } finally {
                http.headerBlock = null;
            }
            assertThat(accessor.statReservedRevision(location, original, budget).size()).isOne();
            assertThat(http.puts).hasValue(2);
        }
    }

    @Test
    void boundedAcknowledgedMetadataReadCancelsActualStalledRangeAndNeverReplaysPut() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        var budget = java.time.Duration.ofSeconds(5);
        var scheduled = new java.util.concurrent.atomic.AtomicInteger();
        var cancellation = new java.util.concurrent.ScheduledThreadPoolExecutor(1) {
            @Override
            public java.util.concurrent.ScheduledFuture<?> schedule(Runnable action, long delay,
                    java.util.concurrent.TimeUnit unit) {
                scheduled.incrementAndGet();
                return super.schedule(action, delay, unit);
            }
        };
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            byte[] data = new byte[]{3, 4};
            http.putVersion = "config-original";
            var target = location.exactTarget("catalog-config", data.length);
            assertThatThrownBy(() -> org.pangrova.filesystem.api.object.ReservedObjectTransfer.putOriginal(
                    accessor, location, "catalog-config", target, new ByteArrayInputStream(data), null,
                    java.time.Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
            assertThat(http.puts).hasValue(0);
            var original = org.pangrova.filesystem.api.object.ReservedObjectTransfer.putOriginal(
                    accessor, location, "catalog-config", target, new ByteArrayInputStream(data), null, budget);
            String sha = Sha256Digests.sha256Hex(data);
            var charged = new java.util.concurrent.atomic.AtomicLong();
            assertThat(ExactObjectRangeTransfer.readVerifiedReserved(accessor, location, original, sha,
                    data.length, charged::addAndGet, () -> budget, cancellation, () -> {})).isEqualTo(data);
            assertThat(charged.get()).isEqualTo(data.length);
            assertThat(http.lastHeadVersion).isEqualTo("config-original");
            assertThat(http.puts).hasValue(1);
            scheduled.set(0);
            try (var blocked = new OssHttpFixture.BodyBlock()) {
                http.rangeBodyBlock = blocked;
                long until = System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos();
                java.util.function.Supplier<java.time.Duration> remaining =
                        () -> java.time.Duration.ofNanos(until - System.nanoTime());
                Runnable checkpoint = () -> {
                    var time = remaining.get();
                    if (time.isNegative() || time.isZero()) throw new IllegalStateException("test deadline expired");
                };
                long opened = System.nanoTime();
                assertThatThrownBy(() -> ExactObjectRangeTransfer.readVerifiedReserved(accessor, location, original,
                        sha, data.length, charged::addAndGet, remaining, cancellation, checkpoint))
                        .isInstanceOfAny(java.io.IOException.class, RuntimeException.class);
                assertThat(blocked.entered.getCount()).isZero();
                assertThat(scheduled.get()).isOne(); // provider range actually opened, timer owns body close
                assertThat(java.time.Duration.ofNanos(System.nanoTime() - opened)).isLessThan(budget);
            } finally {
                http.rangeBodyBlock = null;
            }
            assertThat(ExactObjectRangeTransfer.readVerifiedReserved(accessor, location, original, sha,
                    data.length, charged::addAndGet, () -> budget, cancellation, () -> {})).isEqualTo(data);
            assertThat(http.puts).hasValue(1);
            assertThat(http.lastHeadVersion).isEqualTo("config-original");
        } finally {
            cancellation.shutdownNow();
        }
    }

    @Test
    void reservedPutRequiresItsOwnImmutableVersionAndNeverHeadsLatest() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            http.putVersion = "reserved-one";
            var receipt = accessor.putReservedRevision(location, "op1", new ByteArrayInputStream(new byte[]{3}),
                    1, null);
            assertThat(receipt).isEqualTo(location.exactRevision("op1", "reserved-one", 1));
            http.putVersion = null;
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "op2",
                    new ByteArrayInputStream(new byte[]{4}), 1, null)).isInstanceOf(PangrovaException.class);
            assertThat(http.puts).hasValue(2);
            assertThat(http.heads).hasValue(0);
        }
    }

    @Test
    void reservedPutValidatesTargetBeforeAnyProviderCall() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        http.putVersion = "authored-version";
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "/legacy",
                    new ByteArrayInputStream(new byte[]{1}), 1, null)).isInstanceOf(PangrovaException.class);
            assertThat(http.versions).hasValue(0);
            assertThat(http.puts).hasValue(0);
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "é".repeat(513),
                    new ByteArrayInputStream(new byte[]{1}), 1, null)).isInstanceOf(PangrovaException.class);
            // OSS has a stricter byte limit than the shared durable receipt format.
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "a".repeat(1018),
                    new ByteArrayInputStream(new byte[]{1}), 1, null)).isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "negative",
                    new ByteArrayInputStream(new byte[]{1}), -1, null)).isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "missing-input", null, 1, null))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "nested/key name",
                    new ByteArrayInputStream(new byte[]{1}), 1, null)).isInstanceOf(IllegalArgumentException.class);
            assertThat(http.versions).hasValue(0);
            assertThat(http.puts).hasValue(0);
            assertThat(http.heads).hasValue(0);

            var receipt = accessor.putReservedRevision(location, "nested/key-name",
                    new ByteArrayInputStream(new byte[]{1}), 1, null);
            assertThat(receipt).isEqualTo(location.exactRevision("nested/key-name", "authored-version", 1));
            assertThat(http.versions).hasValue(1);
            assertThat(http.puts).hasValue(1);
            assertThat(http.heads).hasValue(0);
        }
    }

    @Test
    void reservedPutRejectsNonPutSuccessStatus() throws Exception {
        http.putStatus = 201;
        assertRejectedReservedPut();
    }

    @Test
    void reservedPutRejectsDuplicateVersionAcknowledgement() throws Exception {
        http.duplicatePutVersion = "ambiguous-version";
        assertRejectedReservedPut();
    }

    @Test
    void reservedPutRejectsMissingEncryptionAcknowledgement() throws Exception {
        http.omitPutEncryption = true;
        assertRejectedReservedPut();
    }

    @Test
    void reservedPutDoesNotReplayAnUncertainSubmission() throws Exception {
        http.errorStatus = 503;
        http.errorCode = "ServiceUnavailable";
        assertRejectedReservedPut();
    }

    private void assertRejectedReservedPut() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        http.putVersion = "authored-version";
        try (var provider = provider()) {
            assertThatThrownBy(() -> provider.accessor(profile).putReservedRevision(location, "reserved",
                    new ByteArrayInputStream(new byte[]{1}), 1, null)).isInstanceOf(PangrovaException.class);
            assertThat(http.puts).hasValue(1);
            assertThat(http.heads).hasValue(0);
        }
    }

    @Test
    void kmsReservedPutReturnsOriginalAckBeforeIndependentlyVerifyingTheRetainedKey() throws Exception {
        var profile = new StorageProfile("files", StorageType.OSS, "test-bucket", "files",
                http.endpoint.toString(), "cn-hangzhou", Map.of(),
                Map.of("path-style-access", "true", "sse-type", "KMS", "sse-kms-key-id", "exact-key"));
        var location = new ObjectLocation(profile, "files");
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            http.putVersion = "kms-version";
            http.headErrorStatus = 503;
            var receipt = accessor.putReservedRevision(location, "encrypted",
                    new ByteArrayInputStream(new byte[]{1}), 1, null);
            assertThat(receipt).isEqualTo(location.exactRevision("encrypted", "kms-version", 1));
            assertThat(http.heads).hasValue(0);
            assertThat(http.puts).hasValue(1);
            assertThatThrownBy(() -> accessor.statReservedRevision(location, receipt))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.heads).hasValue(1);
            assertThat(http.lastHeadVersion).isEqualTo("kms-version");
            http.headErrorStatus = 0;
            assertThat(accessor.statReservedRevision(location, receipt).immutableVersionId()).isEqualTo("kms-version");
            assertThat(http.puts).hasValue(1);
            http.putVersion = "wrong-key-version";
            http.wrongStoredKmsKey = true;
            var wrongKey = accessor.putReservedRevision(location, "wrong-key",
                    new ByteArrayInputStream(new byte[]{2}), 1, null);
            assertThat(wrongKey.versionId()).isEqualTo("wrong-key-version");
            assertThat(http.heads).hasValue(2);
            assertThatThrownBy(() -> accessor.statReservedRevision(location, wrongKey))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.heads).hasValue(3);
            assertThat(http.lastHeadVersion).isEqualTo("wrong-key-version");
            assertThat(http.puts).hasValue(2);
        }
    }

    @Test
    void reservedPutStreamsLargeMarkableInputWithoutReplayOrOwningIt() throws Exception {
        // This also runs independently under -Xmx64m; the transfer is larger than the entire heap.
        long size = 96L * 1024 * 1024;
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        http.putVersion = "large-version";
        http.streamPut = true;
        var source = new RepeatedInput(size + 1);
        try (var provider = provider(); var input = new BufferedInputStream(source, 8192) {
            @Override public synchronized void mark(int readLimit) {
                throw new AssertionError("OSS SDK must not mark the caller's buffered stream");
            }
        }) {
            var receipt = provider.accessor(profile).putReservedRevision(location, "large",
                    input, size, null);
            assertThat(receipt).isEqualTo(location.exactRevision("large", "large-version", size));
            assertThat(http.streamedBytes).isEqualTo(size);
            assertThat(http.lastPut.length()).isEqualTo(Long.toString(size));
            assertThat(http.lastPut.authorization()).startsWith("OSS4-HMAC-SHA256");
            var digest = MessageDigest.getInstance("SHA-256");
            var chunk = new byte[64 * 1024];
            Arrays.fill(chunk, (byte) 42);
            for (long bytes = 0; bytes < size; bytes += chunk.length) digest.update(chunk);
            assertThat(http.streamedSha256).isEqualTo(HexFormat.of().formatHex(digest.digest()));
            assertThat(source.closed).isFalse();
            assertThat(input.read()).isEqualTo(42);
            assertThat(http.puts).hasValue(1);
            assertThat(http.heads).hasValue(0);
        }
        assertThat(source.closed).isTrue();
    }

    @Test
    void shortReservedPutCannotReturnAnExactReceipt() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        try (var provider = provider()) {
            http.putVersion = "unproved";
            var source = new RepeatedInput(1);
            assertThatThrownBy(() -> provider.accessor(profile).putReservedRevision(location, "short",
                    source, 2, null)).isInstanceOfAny(PangrovaException.class, java.io.IOException.class);
            assertThat(http.heads).hasValue(0);
            assertThat(source.closed).isFalse();
        }
    }

    private static final class RepeatedInput extends InputStream {
        private long remaining;
        private boolean closed;

        private RepeatedInput(long remaining) { this.remaining = remaining; }

        @Override public int read() {
            if (remaining == 0) return -1;
            remaining--;
            return 42;
        }

        @Override public int read(byte[] buffer, int offset, int length) {
            if (length == 0) return 0;
            if (remaining == 0) return -1;
            int count = (int) Math.min(remaining, length);
            Arrays.fill(buffer, offset, offset + count, (byte) 42);
            remaining -= count;
            return count;
        }

        @Override public void close() { closed = true; }
    }

    @Test
    void rangeAndReclaimUseAcknowledgedImmutableVersionsAfterReplacement() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        byte[] first = {1, 2, 3, 4};
        byte[] second = {9, 8, 7, 6};
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            http.putVersion = "first-version";
            var original = accessor.put(location, "part", new ByteArrayInputStream(first), first.length, null);
            assertThat(original.immutableVersionId()).isEqualTo("first-version");
            http.putVersion = "second-version";
            var replacement = accessor.put(location, "part", new ByteArrayInputStream(second), second.length, null);
            assertThat(replacement.immutableVersionId()).isEqualTo("second-version");
            try (var input = accessor.openRange(location, "part", 1, 2, original.immutableVersionId())) {
                assertThat(input.readAllBytes()).containsExactly(2, 3);
            }
            var revision = location.exactRevision(original.path(), original.immutableVersionId(), original.size());
            try (var input = accessor.openRevisionRange(location, revision, 1, 2)) {
                assertThat(input.readAllBytes()).containsExactly(2, 3);
            }
            int writes = http.puts.get();
            assertThat(accessor.supportsExactConditionalCreate(location)).isFalse();
            assertThatThrownBy(() -> accessor.createIfAbsent(location, "new", new ByteArrayInputStream(first),
                    first.length, null)).isInstanceOf(UnsupportedOperationException.class);
            assertThat(http.puts).hasValue(writes);
            assertThatThrownBy(() -> accessor.delete(location, "part", null)).isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> accessor.reclaimRevision(location, revision, digest(second)))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.deletes).hasValue(0);
            var deleted = accessor.reclaimRevisionWithEvidence(location, revision, digest(first));
            assertThat(deleted.revision()).isEqualTo(revision);
            assertThat(deleted.checksumSha256()).isEqualTo(digest(first));
            assertThat(deleted.observation()).isEqualTo(ExactObjectReclaimObservation.AFTER_DELETE_REQUEST);
            assertThat(deleted.absenceReason()).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_VERSION);
            http.missingVersionCode = "NoSuchKey";
            var retry = accessor.reclaimRevisionWithEvidence(location, revision, digest(first));
            assertThat(retry.observation()).isEqualTo(ExactObjectReclaimObservation.ALREADY_ABSENT);
            assertThat(retry.absenceReason()).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_KEY);
            assertThat(http.deletes).hasValue(1);
            assertThat(accessor.head(location, "part").immutableVersionId()).isEqualTo("second-version");
            try (var input = accessor.openRange(location, "part", 0, -1, replacement.immutableVersionId())) {
                assertThat(input.readAllBytes()).containsExactly(second);
            }
        }
    }

    @Test
    void reclaimRequiresExactAbsenceEvenAfterSuccessfulDeleteResponse() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        byte[] data = {};
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            http.putVersion = "first-version";
            accessor.put(location, "part", new ByteArrayInputStream(data), data.length, null);
            var receipt = accessor.headExactVersion(location, "part");
            var other = new ExactObjectRevision(StorageType.S3, receipt.scopeSha256(), receipt.objectKey(),
                    receipt.versionId(), receipt.sizeBytes());
            assertThatThrownBy(() -> accessor.reclaimRevision(location, other, digest(data)))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> accessor.reclaimRevision(
                    new ObjectLocation(profile, "files/other"), receipt, digest(data)))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.deletes).hasValue(0);
            assertThat(http.gets).hasValue(0);

            http.ignoreExactDelete = true;
            assertThatThrownBy(() -> accessor.reclaimRevision(location, receipt, digest(data)))
                    .hasMessageContaining("still present");
            assertThat(http.deletes).hasValue(1);
            http.ignoreExactDelete = false;
            http.missingVersionCode = "NoSuchBucket";
            assertThatThrownBy(() -> accessor.reclaimRevision(location, receipt, digest(data)))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.deletes).hasValue(2);
            http.missingVersionCode = "NoSuchKey";
            http.absentDeleteMarker = true;
            assertThatThrownBy(() -> accessor.reclaimRevision(location, receipt, digest(data)))
                    .isInstanceOf(PangrovaException.class);
            http.absentDeleteMarker = false;
            accessor.reclaimRevision(location, receipt, digest(data));
            http.missingVersionCode = "NoSuchVersion";
            accessor.reclaimRevision(location, receipt, digest(data));
            assertThat(http.deletes).hasValue(2);
        }
    }

    @Test
    void typedReceiptRemainsBoundToHistoricalVersionAndStorageRoute() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            assertThat(accessor.supportsExactVersionReads()).isTrue();
            http.putVersion = "first-version";
            accessor.put(location, "part", new ByteArrayInputStream(new byte[]{1, 2, 3, 4}), 4, null);
            var receipt = accessor.headExactVersion(location, "part");
            assertThat(receipt.provider()).isEqualTo(StorageType.OSS);
            assertThat(receipt.objectKey()).isEqualTo("files/part");
            http.putVersion = "second-version";
            accessor.put(location, "part", new ByteArrayInputStream(new byte[]{9, 8, 7, 6}), 4, null);
            int heads = http.heads.get();
            int gets = http.gets.get();
            var other = new ExactObjectRevision(StorageType.S3, receipt.scopeSha256(), receipt.objectKey(),
                    receipt.versionId(), receipt.sizeBytes());
            assertThatThrownBy(() -> accessor.openRevisionRange(location, other, 0, 0))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> accessor.openRevisionRange(
                    new ObjectLocation(profile, "files/nested"), receipt, 0, 0))
                    .isInstanceOf(PangrovaException.class);
            // The provider-specific 1023-byte OSS key bound remains in the OSS implementation.
            var oversized = new ExactObjectRevision(StorageType.OSS, receipt.scopeSha256(),
                    "files/" + "a".repeat(1018), receipt.versionId(), receipt.sizeBytes());
            assertThatThrownBy(() -> accessor.openRevisionRange(location, oversized, 0, 0))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.heads).hasValue(heads);
            assertThat(http.gets).hasValue(gets);
            var stat = accessor.statRevision(location, receipt);
            assertThat(stat.immutableVersionId()).isEqualTo("first-version");
            assertThat(stat.etag()).isNotBlank();
            assertThat(stat.size()).isEqualTo(4);
            try (var input = accessor.openRevisionRange(location, receipt, 1, 2)) {
                assertThat(input.readAllBytes()).containsExactly(2, 3);
            }
            assertThat(http.heads).hasValue(heads + 1);
            assertThat(http.gets).hasValue(gets + 1);
            http.forgedRangeStatus = true;
            assertThatThrownBy(() -> accessor.openRevisionRange(location, receipt, 1, 2))
                    .isInstanceOf(PangrovaException.class);
            http.forgedRangeStatus = false;
            var wrongSize = location.exactRevision("part", receipt.versionId(), 5);
            assertThatThrownBy(() -> accessor.statRevision(location, wrongSize)).isInstanceOf(PangrovaException.class);
            http.putVersion = "empty-version";
            accessor.put(location, "empty", new ByteArrayInputStream(new byte[0]), 0, null);
            var empty = location.exactRevision("empty", "empty-version", 0);
            int beforeEmpty = http.heads.get();
            assertThat(accessor.statRevision(location, empty).size()).isZero();
            assertThat(http.heads).hasValue(beforeEmpty + 1);
        }
    }

    @Test
    void multipartCompletionReturnsExactVersionAndAbortDoesNotPublish() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            var upload = accessor.beginMultipart(location, "part", null);
            var part = accessor.uploadPart(upload, 1, new ByteArrayInputStream(new byte[]{1, 2, 3}), 3);
            http.putVersion = "completed-version";
            var stat = accessor.completeMultipart(upload, List.of(part));
            assertThat(stat.immutableVersionId()).isEqualTo("completed-version");
            assertThat(stat.size()).isEqualTo(3);
            var aborted = accessor.beginMultipart(location, "part", null);
            accessor.uploadPart(aborted, 1, new ByteArrayInputStream(new byte[]{8, 9}), 2);
            accessor.abortMultipart(aborted);
            assertThat(http.abortedUploads).hasValue(1);
            assertThat(http.multipart).isEmpty();
            assertThat(accessor.head(location, "part").immutableVersionId()).isEqualTo("completed-version");
        }
    }

    @Test
    void multipartManifestValidationIsSharedAndCompletionRequiresExactAcknowledgedLength() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            var upload = accessor.beginMultipart(location, "multipart", null);
            var part = accessor.uploadPart(upload, 1, new ByteArrayInputStream(new byte[]{1, 2, 3}), 3);
            int versioningCalls = http.versions.get();
            for (var parts : List.of(List.of(new UploadedPart(2, part.etag(), 3)),
                    List.of(new UploadedPart(1, " ", 3)), List.of(new UploadedPart(1, part.etag(), Long.MAX_VALUE),
                            new UploadedPart(2, part.etag(), 1)))) {
                assertThatThrownBy(() -> accessor.completeMultipart(upload, parts))
                        .isInstanceOfSatisfying(PangrovaException.class, failure -> assertThat(failure.getErrorCode())
                                .isEqualTo(org.pangrova.common.enums.PangrovaErrorCode.FILE_UPLOAD_STATE_INVALID));
            }
            assertThat(http.versions).hasValue(versioningCalls);
            assertThat(http.multipart).containsKey(upload.uploadId());
            http.putVersion = "completed-unverified";
            assertThatThrownBy(() -> accessor.completeMultipart(upload, List.of(new UploadedPart(1, part.etag(), 4))))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("receipt differs");
            assertThat(http.abortedUploads).hasValue(0);
            assertThat(http.lastHeadVersion).isEqualTo("completed-unverified");
        }
    }

    @Test
    void listingDoesNotInventVersionAndProviderConfinesProfiles() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            assertThat(provider.accessor(profile)).isSameAs(accessor);
            http.putVersion = "listed-version";
            accessor.put(location, "folder/part", new ByteArrayInputStream(new byte[]{1}), 1, null);
            var listed = accessor.list(location, "folder", null, 100);
            assertThat(listed.files()).singleElement().satisfies(stat -> {
                assertThat(stat.path()).isEqualTo("folder/part");
                assertThat(stat.immutableVersionId()).isNull();
                assertThat(stat.providerVersion()).isNull();
            });
            assertThatThrownBy(() -> accessor.list(new ObjectLocation(profile, ""), "", null, 100))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> accessor.head(new ObjectLocation(profile("other"), "other"), "part"))
                    .isInstanceOf(PangrovaException.class);
        }
    }

    @Test
    void writesFailClosedWhenBucketVersioningIsUnavailable() throws Exception {
        var profile = profile("files");
        var location = new ObjectLocation(profile, "files");
        try (var provider = provider()) {
            var accessor = provider.accessor(profile);
            http.versioning = "Suspended";
            assertThatThrownBy(() -> accessor.put(location, "part", new ByteArrayInputStream(new byte[]{1}), 1, null))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> accessor.beginMultipart(location, "part", null))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.puts).hasValue(0);
            assertThat(http.multipart).isEmpty();
        }
    }

    @Test
    void serviceDiscoveryExposesOssWithoutAllocatingCredentialsUntilSelected() {
        var services = java.util.ServiceLoader.load(org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider.class);
        var oss = services.stream().filter(provider -> provider.type() == OssObjectStoreAccessorProvider.class)
                .findFirst().orElseThrow().get();
        try (oss) {
            assertThat(oss.storageType()).isEqualTo(StorageType.OSS);
        }
        assertThatThrownBy(() -> oss.accessor(profile("files"))).isInstanceOf(IllegalStateException.class);
    }

    private StorageProfile profile(String prefix) {
        return new StorageProfile(prefix, StorageType.OSS, "test-bucket", prefix, http.endpoint.toString(),
                "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
    }

    private OssObjectStoreAccessorProvider provider() throws Exception {
        return new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("test-id", "test-secret"),
                http.trustContext());
    }

    private static String digest(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
}
