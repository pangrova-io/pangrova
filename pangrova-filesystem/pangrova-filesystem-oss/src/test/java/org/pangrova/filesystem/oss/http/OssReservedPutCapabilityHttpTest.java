package org.pangrova.filesystem.oss.http;

import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Map;
import java.util.Random;
import java.util.ServiceLoader;
import java.util.concurrent.atomic.AtomicInteger;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.object.ExactMetadataObjectTransfer;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.blob.OssBlobStorageFactory;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Local adapter capability and original acknowledgement over the pinned OSS v2 SDK's real TLS transport. */
class OssReservedPutCapabilityHttpTest {
    @TempDir
    Path directory;

    @Test
    void capabilityIsScopedAndIsNotAProviderProbe() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            http.putVersion = "reserved-one";
            var profile = profile(http, "files");
            var location = new ObjectLocation(profile, "files");
            var accessor = provider.accessor(profile);
            assertThat(accessor.supportsExactVersionReads()).isTrue();
            assertThat(accessor.supportsReservedPut(location)).isTrue();
            var other = new ObjectLocation(profile(http, "other"), "other");
            assertThat(accessor.supportsReservedPut(other)).isFalse();
            long maxBytes = 5L * 1024 * 1024 * 1024;
            assertThat(accessor.requireReservedPutTarget(location, "a".repeat(1017), maxBytes))
                    .isEqualTo(location.exactTarget("a".repeat(1017), maxBytes));
            assertThatThrownBy(() -> accessor.requireReservedPutTarget(location, "a".repeat(1018), 1))
                    .isInstanceOf(PangrovaException.class).hasMessageContaining("byte limit");
            assertThatThrownBy(() -> accessor.requireReservedPutTarget(location, "op", maxBytes + 1))
                    .isInstanceOf(PangrovaException.class);
            assertThatThrownBy(() -> accessor.requireReservedPutTarget(other, "op", 1))
                    .isInstanceOf(PangrovaException.class);
            assertThat(http.versions).hasValue(0);
            assertThat(http.puts).hasValue(0);
            assertThat(http.heads).hasValue(0);
            var original = accessor.putReservedRevision(location, "op", new ByteArrayInputStream(new byte[]{3}),
                    1, null);
            assertThat(original).isEqualTo(location.exactRevision("op", "reserved-one", 1));
            assertThat(http.versions).hasValue(1);
            assertThat(http.puts).hasValue(1);
            assertThat(http.heads).hasValue(0);
            assertThat(accessor.statReservedRevision(location, original).immutableVersionId()).isEqualTo("reserved-one");
            assertThat(http.heads).hasValue(1);
            try (var read = accessor.openRevisionRange(location, original, 0, 1)) {
                assertThat(read.readAllBytes()).containsExactly(3);
            }
        }
    }

    @Test
    void unknownOriginalVersionOrDisabledVersioningCannotAuthorizePathCleanup() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            var profile = profile(http, "files");
            var location = new ObjectLocation(profile, "files");
            var accessor = provider.accessor(profile);
            byte[] bytes = {1, 2, 3};
            http.versioning = "Suspended";
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "first",
                    new ByteArrayInputStream(bytes), bytes.length, null)).isInstanceOf(PangrovaException.class);
            assertThat(http.puts).hasValue(0);
            http.versioning = "Enabled";
            http.putVersion = "null";
            assertThatThrownBy(() -> accessor.putReservedRevision(location, "second",
                    new ByteArrayInputStream(bytes), bytes.length, null)).isInstanceOf(PangrovaException.class);
            assertThat(http.puts).hasValue(1);
            assertThat(http.heads).hasValue(0);
            assertThat(http.exactGetRequests).hasValue(0);
            assertThat(http.deletes).hasValue(0);
        }
    }

    @Test
    void sharedMetadataTransferJoinsEachRealOssOwnerAndKeepsOneOriginal() throws Exception {
        try (var http = new OssHttpFixture(directory)) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            http.putVersion = "metadata-original";
            var profile = profile(http, "files");
            var location = new ObjectLocation(profile, "files");
            String uri = "oss://test-bucket/files/metadata";
            var owners = new AtomicInteger();
            var closed = new AtomicInteger();
            var trust = http.trustContext();
            var transfer = new ExactMetadataObjectTransfer("oss://test-bucket/files", location, () -> {
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), trust);
                owners.incrementAndGet();
                return new ObjectStoreAccessorProvider() {
                    @Override public StorageType storageType() { return StorageType.OSS; }
                    @Override public ObjectStoreAccessor accessor(StorageProfile selected) {
                        assertThat(selected).isEqualTo(profile);
                        return provider.accessor(selected);
                    }
                    @Override public void close() {
                        provider.close();
                        closed.incrementAndGet();
                    }
                };
            });
            byte[] payload = {1, 2, 3, 4};
            var intent = new ReservedObjectTransfer.Intent(location.exactTarget("metadata", payload.length),
                    Sha256Digests.sha256Hex(payload));
            transfer.requireTarget(uri, intent.target());
            assertThat(owners).hasValue(0);
            var transitions = new ArrayList<String>();
            var original = new ReservedObjectTransfer.OriginalReservation() {
                private ExactObjectRevision receipt;
                @Override public ReservedObjectTransfer.Intent intent() { return intent; }
                @Override public void requireCurrent() {}
                @Override public void start() { transitions.add("START"); }
                @Override public void acknowledge(ExactObjectRevision revision) {
                    assertThat(http.heads).hasValue(0);
                    assertThat(http.puts).hasValue(1);
                    transitions.add("ACK");
                    receipt = revision;
                }
                @Override public ExactObjectRevision acknowledged() { return receipt; }
                @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision revision, String digest) {
                    assertThat(revision).isEqualTo(receipt);
                    transitions.add("VERIFY");
                    return new ReservedObjectTransfer.Verified(revision, digest);
                }
            };
            var verified = transfer.submit(uri, payload, original);
            assertThat(verified.revision()).isEqualTo(location.exactRevision("metadata", "metadata-original", payload.length));
            assertThat(closed).hasValue(1);
            assertThat(transfer.recoverAcknowledged(uri, original)).isEqualTo(verified);
            assertThat(closed).hasValue(2);
            assertThat(transfer.read(uri, verified.revision(), verified.sha256(), payload.length, () -> {}))
                    .isEqualTo(payload);
            assertThat(owners).hasValue(3);
            assertThat(closed).hasValue(3);
            assertThat(transitions).containsExactly("START", "ACK", "VERIFY", "VERIFY");
            assertThat(http.puts).hasValue(1);
            assertThat(http.heads).hasValue(3);
            assertThat(http.lastHeadVersion).isEqualTo("metadata-original");
            assertThat(http.exactGetRequests).hasValue(3);
        }
    }

    @Test
    void preparedSpoolStreamsThroughOneOriginalOssPublicationAndFreshProviderReadback() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var spool = FileChannel.open(directory.resolve("prepared.bin"), StandardOpenOption.CREATE_NEW,
                        StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            http.putVersion = "prepared-original";
            var profile = profile(http, "files");
            var location = new ObjectLocation(profile, "files");
            int window = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
            long size = (long) window + 137;
            String digest = writePreparedSpool(spool, size);
            var intent = new ReservedObjectTransfer.Intent(location.exactTarget("artifact", size), digest);
            var reservation = new PreparedReservation(intent, http);
            var trust = http.trustContext();
            ReservedObjectTransfer.Verified original;
            try (var owner = new OssObjectStoreAccessorProvider(
                    new StaticCredentialsProvider("test-id", "test-secret"), trust)) {
                original = ReservedObjectTransfer.submitPrepared(owner.accessor(profile), location, "artifact",
                        reservation, spool, "application/octet-stream");
            }
            assertThat(spool.isOpen()).isTrue();
            assertThat(original.revision()).isEqualTo(location.exactRevision("artifact", "prepared-original", size));
            assertThat(original.sha256()).isEqualTo(digest);
            try (var restored = new OssObjectStoreAccessorProvider(
                    new StaticCredentialsProvider("test-id", "test-secret"), trust)) {
                assertThat(ReservedObjectTransfer.recoverAcknowledged(restored.accessor(profile),
                        location, "artifact", reservation)).isEqualTo(original);
            }
            assertThat(reservation.transitions).containsExactly("START", "ACK", "VERIFY", "VERIFY");
            assertThat(http.puts).hasValue(1);
            assertThat(http.heads).hasValue(2);
            var first = new OssHttpFixture.ExactGet("prepared-original", "bytes=0-" + (window - 1));
            var tail = new OssHttpFixture.ExactGet("prepared-original", "bytes=" + window + "-" + (size - 1));
            assertThat(http.exactGets).containsExactly(first, tail, first, tail);
            assertThat(http.lastHeadVersion).isEqualTo("prepared-original");
        }
    }

    @Test
    void transfersOnlyBoundedRangesFromTheOriginalSealedHandle() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var owner = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            http.putVersion = "sdk-original";
            var profile = profile(http, "files");
            var location = new ObjectLocation(profile, "files");
            var payload = new byte[3 * 64 * 1024 + 37];
            new Random(41).nextBytes(payload);
            var intent = new ReservedObjectTransfer.Intent(location.exactTarget("sdk-member", payload.length),
                    Sha256Digests.sha256Hex(payload));
            var reservation = new PreparedReservation(intent, http);
            var accessor = owner.accessor(profile);
            var incomplete = new SealedMember(payload, payload.length - 1);
            assertThatThrownBy(() -> ReservedObjectTransfer.submitPrepared(accessor, location, "sdk-member",
                    reservation, incomplete, "application/octet-stream"))
                    .isInstanceOf(java.io.IOException.class).hasMessageContaining("bounded bytes");
            assertThat(reservation.transitions).isEmpty();
            assertThat(http.puts).hasValue(0);

            var original = new SealedMember(payload, payload.length);
            var result = ReservedObjectTransfer.submitPrepared(accessor, location, "sdk-member",
                    reservation, original, "application/octet-stream");
            assertThat(result.revision()).isEqualTo(location.exactRevision("sdk-member", "sdk-original", payload.length));
            assertThat(result.sha256()).isEqualTo(intent.sha256());
            assertThat(original.rewinds).isEqualTo(2);
            assertThat(original.position()).isEqualTo(payload.length);
            assertThat(original.isOpen()).isTrue();
            assertThat(http.puts).hasValue(1);
            assertThat(http.exactGetRequests).hasValue(1);
            assertThat(reservation.transitions).containsExactly("START", "ACK", "VERIFY");
        }
    }

    /** Range-only, non-file handle: short reads are legal, speculative reads and writes are not. */
    private static final class SealedMember implements SeekableByteChannel {
        private final byte[] payload;
        private final int available;
        private int cursor;
        private int rewinds;
        private boolean open = true;

        SealedMember(byte[] payload, int available) {
            this.payload = payload;
            this.available = available;
        }

        @Override public int read(ByteBuffer window) {
            assertThat(window.remaining()).isBetween(1, 64 * 1024).isLessThanOrEqualTo(payload.length - cursor);
            if (cursor == available) return -1;
            int n = Math.min(Math.min(window.remaining(), available - cursor), 9983);
            window.put(payload, cursor, n);
            cursor += n;
            return n;
        }
        @Override public long size() { return payload.length; }
        @Override public long position() { return cursor; }
        @Override public SeekableByteChannel position(long offset) {
            assertThat(offset).isZero();
            rewinds++;
            cursor = 0;
            return this;
        }
        @Override public int write(ByteBuffer value) { throw new NonWritableChannelException(); }
        @Override public SeekableByteChannel truncate(long size) { throw new NonWritableChannelException(); }
        @Override public boolean isOpen() { return open; }
        @Override public void close() { open = false; }
    }

    private static String writePreparedSpool(FileChannel spool, long size) throws java.io.IOException {
        var hash = Sha256Digests.sha256();
        byte[] bytes = new byte[64 * 1024];
        var pattern = new Random(37);
        for (long remaining = size; remaining > 0;) {
            pattern.nextBytes(bytes);
            int count = (int) Math.min(bytes.length, remaining);
            var window = ByteBuffer.wrap(bytes, 0, count);
            while (window.hasRemaining()) spool.write(window);
            hash.update(bytes, 0, count);
            remaining -= count;
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    /** Test owner only; durable production transitions are not replaced or activated by this fixture. */
    private static final class PreparedReservation implements ReservedObjectTransfer.OriginalReservation {
        private final ReservedObjectTransfer.Intent intent;
        private final OssHttpFixture http;
        private final ArrayList<String> transitions = new ArrayList<>();
        private ExactObjectRevision receipt;

        private PreparedReservation(ReservedObjectTransfer.Intent intent, OssHttpFixture http) {
            this.intent = intent;
            this.http = http;
        }

        @Override public ReservedObjectTransfer.Intent intent() { return intent; }
        @Override public void requireCurrent() {}
        @Override public void start() { transitions.add("START"); }
        @Override public void acknowledge(ExactObjectRevision revision) {
            assertThat(http.heads).hasValue(0);
            assertThat(http.puts).hasValue(1);
            transitions.add("ACK");
            receipt = revision;
        }
        @Override public ExactObjectRevision acknowledged() { return receipt; }
        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision revision, String digest) {
            assertThat(revision).isEqualTo(receipt);
            transitions.add("VERIFY");
            return new ReservedObjectTransfer.Verified(revision, digest);
        }
    }

    @Test
    void boundedVerifiedMetadataReadsTheOriginalOssOwnerReceipt() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            http.putVersion = "metadata-original";
            var profile = profile(http, "files");
            var location = new ObjectLocation(profile, "files");
            var accessor = provider.accessor(profile);
            byte[] payload = {1, 2, 3, 4};
            var original = accessor.putReservedRevision(location, "metadata", new ByteArrayInputStream(payload),
                    payload.length, "application/octet-stream");
            assertThat(original).isEqualTo(location.exactRevision("metadata", "metadata-original", payload.length));
            assertThat(ExactObjectRangeTransfer.readVerified(accessor, location, original,
                    Sha256Digests.sha256Hex(payload), payload.length, () -> {})).isEqualTo(payload);
            var target = ByteBuffer.allocateDirect(6).position(2).limit(4);
            int candidate = ExactObjectRangeTransfer.copy(accessor, location, original, 1, 2, target, () -> {});
            assertThat(candidate).isEqualTo(4);
            assertThat(target.position()).isEqualTo(2);
            assertThat(target.get(2)).isEqualTo((byte) 2);
            assertThat(target.get(3)).isEqualTo((byte) 3);
            assertThat(http.puts).hasValue(1);
            assertThat(http.heads).hasValue(1);
            assertThat(http.lastHeadVersion).isEqualTo("metadata-original");
            assertThat(http.exactGetRequests).hasValue(2);
        }
    }

    @Test
    void sharedTransferRetainsOriginalOssAckAcrossIndependentVerification() throws Exception {
        try (var http = new OssHttpFixture(directory);
                var provider = new OssObjectStoreAccessorProvider(
                        new StaticCredentialsProvider("test-id", "test-secret"), http.trustContext())) {
            http.versionedMode = true;
            http.filePlaneMode = true;
            http.versioning = "Enabled";
            http.putVersion = "artifact-original";
            var profile = profile(http, "files");
            var location = new ObjectLocation(profile, "files");
            var accessor = provider.accessor(profile);
            byte[] payload = {1, 2, 3, 4};
            var intent = ReservedObjectTransfer.preflight(accessor, location, "artifact", payload.length,
                    Sha256Digests.sha256Hex(payload));
            assertThat(http.puts).hasValue(0);
            assertThat(http.heads).hasValue(0);
            var transitions = new java.util.ArrayList<String>();
            // Test-only owner oracle; no production durable reservation is activated here.
            var reservation = new ReservedObjectTransfer.OriginalReservation() {
                private ExactObjectRevision original;
                @Override public ReservedObjectTransfer.Intent intent() { return intent; }
                @Override public void requireCurrent() {}
                @Override public void start() {
                    assertThat(transitions).isEmpty();
                    transitions.add("START");
                }
                @Override public void acknowledge(ExactObjectRevision revision) {
                    assertThat(http.heads).hasValue(0);
                    assertThat(transitions).containsExactly("START");
                    original = revision;
                    transitions.add("ACK");
                }
                @Override public ExactObjectRevision acknowledged() { return original; }
                @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision revision, String digest) {
                    assertThat(revision).isEqualTo(original);
                    transitions.add("VERIFY");
                    return new ReservedObjectTransfer.Verified(revision, digest);
                }
            };
            http.headErrorStatus = 503;
            assertThatThrownBy(() -> ReservedObjectTransfer.submit(accessor, location, "artifact", reservation,
                    new ByteArrayInputStream(payload), "application/octet-stream"))
                    .isInstanceOf(PangrovaException.class);
            assertThat(transitions).containsExactly("START", "ACK");
            assertThat(reservation.acknowledged()).isEqualTo(
                    location.exactRevision("artifact", "artifact-original", payload.length));
            assertThat(http.puts).hasValue(1);
            http.headErrorStatus = 0;
            var verified = ReservedObjectTransfer.recoverAcknowledged(accessor, location, "artifact", reservation);
            assertThat(verified).isEqualTo(new ReservedObjectTransfer.Verified(
                    reservation.acknowledged(), intent.sha256()));
            assertThat(transitions).containsExactly("START", "ACK", "VERIFY");
            assertThat(http.puts).hasValue(1);
            assertThat(http.lastHeadVersion).isEqualTo("artifact-original");
            assertThat(http.exactGetRequests).hasValue(1);
        }
    }

    @Test
    void registeredOssFactoriesRemainAvailableWithoutThePrototype() {
        assertThat(ServiceLoader.load(ObjectStoreAccessorProvider.class).stream().map(ServiceLoader.Provider::type)
                .toList()).contains(OssObjectStoreAccessorProvider.class);
        assertThat(ServiceLoader.load(BlobStorageFactory.class).stream().map(ServiceLoader.Provider::type).toList())
                .contains(OssBlobStorageFactory.class);
    }

    private static StorageProfile profile(OssHttpFixture http, String prefix) {
        return new StorageProfile(prefix, StorageType.OSS, "test-bucket", prefix, http.endpoint.toString(),
                "cn-hangzhou", Map.of(), Map.of("path-style-access", "true"));
    }
}
