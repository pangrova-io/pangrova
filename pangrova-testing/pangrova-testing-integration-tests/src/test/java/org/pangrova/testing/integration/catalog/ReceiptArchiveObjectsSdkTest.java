package org.pangrova.testing.integration.catalog;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.coordinator.maintenance.ReceiptArchiveObjects;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual official provider SDK through local TLS; reservation state is fixture-only. */
@Isolated
class ReceiptArchiveObjectsSdkTest {
    @TempDir Path directory;
    private static final String ARCHIVE = "receipts/chunk-one";
    private static final String UNKNOWN = "receipts/chunk-unknown";
    private static final int BOUND = 64 * 1024;

    @Test
    void s3OriginalImmutableArchiveAndUnknownAck() throws Exception {
        S3SdkWireFixture.exercise(directory, "fixture-bucket", wire -> {
            try (var provider = wire.provider()) {
                exercise(provider, location(StorageType.S3, wire.wire().endpoint(), "archive-test"),
                        wire.wire()::omitPutVersion, () -> wire.wire().requests().stream()
                                .map(r -> new Request(r.method(), r.path(), r.query())).toList());
            }
        });
    }

    @Test
    void ossOriginalImmutableArchiveAndUnknownAck() throws Exception {
        OssSdkWireFixture.exercise(directory, "archive-oss", wire -> {
            try (var provider = wire.provider()) {
                exercise(provider, location(StorageType.OSS, wire.wire().endpoint(), "archive-test"),
                        wire.wire()::omitPutVersion, () -> wire.wire().requests().stream()
                                .map(r -> new Request(r.method(), r.path(), r.query())).toList());
            }
        });
    }

    private void exercise(ObjectStoreAccessorProvider provider, ObjectLocation location,
            Consumer<Boolean> omitPutVersion, Supplier<List<Request>> requests) throws Exception {
        var accessor = provider.accessor(location.profile());
        byte[] chunk = "prefix:exact-original-receipt:suffix".getBytes(StandardCharsets.UTF_8);
        byte[] selected = "exact-original-receipt".getBytes(StandardCharsets.UTF_8);
        Path path = directory.resolve("immutable-archive-source");
        Files.write(path, chunk);
        String digest = Sha256Digests.sha256Hex(chunk);
        var budget = new AtomicLong();
        var reservation = new FixtureReservation(ReceiptArchiveObjects.preflight(
                accessor, location, ARCHIVE, chunk.length, digest, BOUND));
        ReservedObjectTransfer.Verified verified;
        try (var source = Files.newByteChannel(path)) {
            verified = ReceiptArchiveObjects.submitPrepared(accessor, location, ARCHIVE, reservation,
                    source, BOUND, budget::addAndGet);
        }
        assertThat(verified.revision()).isEqualTo(reservation.original);
        assertThat(verified.sha256()).isEqualTo(digest);
        assertThat(reservation.phase).isEqualTo(Phase.VERIFIED);
        assertThat(budget.get()).isEqualTo(chunk.length);
        assertThat(puts(requests, ARCHIVE)).isOne();

        // Simulate an unrelated later object version. Exact archive read is
        // still bound to the independently acknowledged original revision.
        var replacement = accessor.put(location, ARCHIVE, new ByteArrayInputStream(new byte[chunk.length]),
                chunk.length, null);
        assertThat(replacement.immutableVersionId()).isNotEqualTo(verified.revision().versionId());
        var range = new ReceiptArchiveObjects.ReceiptRange(verified, 7, selected.length,
                Sha256Digests.sha256Hex(selected));
        budget.set(0);
        int before = requests.get().size();
        assertThat(ReceiptArchiveObjects.readReceipt(accessor, location, range, BOUND, BOUND,
                budget::addAndGet, reservation::requireCurrent)).isEqualTo(selected);
        assertThat(budget.get()).isEqualTo(chunk.length); // full immutable chunk, no uncharged bytes
        var observed = requests.get().subList(before, requests.get().size()).stream()
                .filter(r -> r.path().endsWith(ARCHIVE)).toList();
        assertThat(observed).isNotEmpty().allSatisfy(r -> {
            assertThat(r.method()).isIn("HEAD", "GET");
            assertThat(r.query()).isEqualTo("versionId=" + verified.revision().versionId());
        });
        assertThat(observed.stream().filter(r -> r.method().equals("GET"))).hasSize(1);
        var badRange = new ReceiptArchiveObjects.ReceiptRange(verified, 7, selected.length, "f".repeat(64));
        assertThatThrownBy(() -> ReceiptArchiveObjects.readReceipt(accessor, location, badRange, BOUND, BOUND,
                budget::addAndGet, reservation::requireCurrent)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> new ReceiptArchiveObjects.ReceiptRange(verified,
                Long.MAX_VALUE, 1, digest)).isInstanceOf(IllegalArgumentException.class);

        var other = location(location.profile().type(), location.profile().endpoint(), "different-archive-scope");
        before = requests.get().size();
        budget.set(0);
        assertThatThrownBy(() -> ReceiptArchiveObjects.readReceipt(accessor, other, range, BOUND, BOUND,
                budget::addAndGet, reservation::requireCurrent)).isInstanceOf(RuntimeException.class);
        assertThat(requests.get()).hasSize(before);
        assertThat(budget.get()).isZero();
        reservation.current = false;
        assertThatThrownBy(() -> ReceiptArchiveObjects.readReceipt(accessor, location, range, BOUND, BOUND,
                budget::addAndGet, reservation::requireCurrent)).isInstanceOf(IllegalStateException.class);
        assertThat(requests.get()).hasSize(before);
        assertThat(budget.get()).isZero();
        reservation.current = true;
        long putCount = puts(requests, ARCHIVE);
        assertThat(ReceiptArchiveObjects.recoverAcknowledged(accessor, location, ARCHIVE, reservation, BOUND,
                budget::addAndGet)).isEqualTo(verified);
        assertThat(puts(requests, ARCHIVE)).isEqualTo(putCount);

        var uncertain = new FixtureReservation(ReceiptArchiveObjects.preflight(
                accessor, location, UNKNOWN, chunk.length, digest, BOUND));
        omitPutVersion.accept(true);
        try (var source = Files.newByteChannel(path)) {
            assertThatThrownBy(() -> ReceiptArchiveObjects.submitPrepared(accessor, location, UNKNOWN, uncertain,
                    source, BOUND, budget::addAndGet)).isInstanceOf(Exception.class);
        } finally {
            omitPutVersion.accept(false);
        }
        assertThat(uncertain.phase).isEqualTo(Phase.STARTED);
        assertThat(uncertain.original).isNull();
        assertThat(puts(requests, UNKNOWN)).isOne();
        before = requests.get().size();
        assertThatThrownBy(() -> ReceiptArchiveObjects.recoverAcknowledged(accessor, location, UNKNOWN,
                uncertain, BOUND, budget::addAndGet)).isInstanceOf(IOException.class);
        assertThat(requests.get()).hasSize(before);
        try (var source = Files.newByteChannel(path)) {
            assertThatThrownBy(() -> ReceiptArchiveObjects.submitPrepared(accessor, location, UNKNOWN, uncertain,
                    source, BOUND, budget::addAndGet)).isInstanceOf(IOException.class);
        }
        assertThat(puts(requests, UNKNOWN)).isOne();
    }

    private static ObjectLocation location(StorageType provider, String endpoint, String scope) {
        return ObjectLocation.forRoot(scope, provider, provider.name().toLowerCase(java.util.Locale.ROOT)
                + "://fixture-bucket/protected-root", endpoint,
                provider == StorageType.S3 ? "us-west-1" : "cn-hangzhou",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                provider == StorageType.S3 ? Map.of("path-style-access", "true",
                        "expected-bucket-owner", "123456789012") : Map.of("path-style-access", "true"));
    }

    private static long puts(Supplier<List<Request>> requests, String path) {
        return requests.get().stream().filter(r -> r.method().equals("PUT") && r.path().endsWith(path)).count();
    }

    private record Request(String method, String path, String query) {}

    private enum Phase { RESERVED, STARTED, ACKNOWLEDGED, VERIFIED }

    /** Explicitly synthetic fixture; no product reservation is implemented here. */
    private static final class FixtureReservation implements ReservedObjectTransfer.OriginalReservation {
        private final ReservedObjectTransfer.Intent intent;
        private Phase phase = Phase.RESERVED;
        private ExactObjectRevision original;
        private boolean current = true;

        private FixtureReservation(ReservedObjectTransfer.Intent intent) { this.intent = intent; }
        @Override public ReservedObjectTransfer.Intent intent() { return intent; }
        @Override public void requireCurrent() {
            if (!current) throw new IllegalStateException("Original fixture reservation not current");
        }
        @Override public void start() throws IOException {
            requireCurrent();
            if (phase != Phase.RESERVED) throw new IOException("Original reservation already entered");
            phase = Phase.STARTED;
        }
        @Override public void acknowledge(ExactObjectRevision revision) throws IOException {
            if (phase != Phase.STARTED || !intent.target().acknowledged(revision.versionId()).equals(revision)) {
                throw new IOException("Original acknowledgment differs");
            }
            original = revision;
            phase = Phase.ACKNOWLEDGED;
        }
        @Override public ExactObjectRevision acknowledged() throws IOException {
            if (original == null) throw new IOException("Original acknowledgment absent");
            return original;
        }
        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision revision, String sha256)
                throws IOException {
            requireCurrent();
            if (!acknowledged().equals(revision) || !intent.sha256().equals(sha256)) {
                throw new IOException("Original archive verification differs");
            }
            phase = Phase.VERIFIED;
            return new ReservedObjectTransfer.Verified(revision, sha256);
        }
    }
}
