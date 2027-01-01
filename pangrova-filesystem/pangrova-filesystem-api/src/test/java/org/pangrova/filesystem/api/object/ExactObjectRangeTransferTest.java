package org.pangrova.filesystem.api.object;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactObjectRangeTransferTest {
    private static final long SIZE = 100L * 1024 * 1024 * 1024;
    private static final ExactObjectRevision REVISION = new ExactObjectRevision(StorageType.S3,
            "a".repeat(64), "objects/file", "original", SIZE);

    @Test
    void reusesOneBoundedWindowAndTransfersCompleteLargeOffsetInterval() throws IOException {
        var offsets = new ArrayList<Long>();
        var sizes = new ArrayList<Integer>();
        var retained = new AtomicReference<ByteBuffer>();
        long offset = SIZE - 7;
        var sink = new ObservedSink();
        long copied = ExactObjectRangeTransfer.copyTo(REVISION, offset, 7, 3, (start, length, window) -> {
            offsets.add(start);
            sizes.add(length);
            if (retained.get() != null) assertThat(window).isSameAs(retained.get());
            retained.set(window);
            assertThat(window.capacity()).isEqualTo(3);
            for (int i = 0; i < length; i++) window.put((byte) (start + i - offset));
        }, sink, () -> {});
        assertThat(copied).isEqualTo(7);
        assertThat(offsets).containsExactly(offset, offset + 3, offset + 6);
        assertThat(sizes).containsExactly(3, 3, 1);
        assertThat(sink.toByteArray()).containsExactly(0, 1, 2, 3, 4, 5, 6);
        assertThat(sink.closes).hasValue(0);
        assertThat(sink.flushes).hasValue(0);
    }

    @Test
    void validatesLongRangeAndWindowBeforeReadAndAllowsEmptyAtEnd() throws IOException {
        var checks = new AtomicInteger();
        ExactObjectRangeTransfer.RangeReader noRead = (start, length, window) -> {
            throw new AssertionError("No read is admitted");
        };
        var sink = new ObservedSink();
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, SIZE, 1, 1,
                noRead, sink, checks::incrementAndGet)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, 1, Long.MAX_VALUE, 1,
                noRead, sink, checks::incrementAndGet)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, -1, 0, 1,
                noRead, sink, checks::incrementAndGet)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, 0, 1,
                ExactObjectRangeTransfer.MAX_RANGE_BYTES + 1, noRead, sink, checks::incrementAndGet))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(checks).hasValue(0);
        assertThat(ExactObjectRangeTransfer.copyTo(REVISION, SIZE, 0, 1,
                noRead, sink, checks::incrementAndGet)).isZero();
        assertThat(checks).hasValue(1);
        assertThat(sink.size()).isZero();
        assertThat(sink.closes).hasValue(0);
    }

    @Test
    void incompleteReadNeverReachesBorrowedSink() {
        var reads = new AtomicInteger();
        var sink = new ObservedSink();
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, 0, 9, 3,
                (start, length, buffer) -> {
                    reads.incrementAndGet();
                    buffer.put((byte) 7);
                }, sink, () -> {})).isInstanceOf(IOException.class).hasMessageContaining("bounded window");
        assertThat(reads).hasValue(1);
        assertThat(sink.size()).isZero();
    }

    @Test
    void failedOrCancelledSinkStopsWithoutReopeningOrClosing() {
        var reads = new AtomicInteger();
        var sink = new OutputStream() {
            @Override public void write(int value) { throw new AssertionError("Expected window write"); }
            @Override public void write(byte[] bytes, int offset, int length) throws IOException {
                throw new IOException("Borrowed consumer failed");
            }
            @Override public void close() { throw new AssertionError("Borrowed sink must not close"); }
            @Override public void flush() { throw new AssertionError("Borrowed sink must not flush"); }
        };
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, 0, 9, 3,
                (start, length, buffer) -> {
                    reads.incrementAndGet();
                    buffer.put(new byte[length]);
                }, sink, () -> {})).isInstanceOf(IOException.class).hasMessageContaining("consumer failed");
        assertThat(reads).hasValue(1);
        var cancelled = new AtomicBoolean();
        var completed = new ArrayList<Integer>();
        var stoppingSink = new OutputStream() {
            @Override public void write(int value) { throw new AssertionError("Expected window write"); }
            @Override public void write(byte[] bytes, int offset, int length) {
                completed.add(length);
                cancelled.set(true);
            }
        };
        reads.set(0);
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, 0, 9, 3,
                (start, length, buffer) -> {
                    reads.incrementAndGet();
                    buffer.put(new byte[length]);
                }, stoppingSink, () -> {
                    if (cancelled.get()) throw new IllegalStateException("Cancelled");
                })).isInstanceOf(IllegalStateException.class).hasMessage("Cancelled");
        assertThat(reads).hasValue(1);
        assertThat(completed).containsExactly(3);
    }

    @Test
    void blockedConsumerPreventsAnyFurtherWindowFromOpening() throws Exception {
        var reads = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var sink = new OutputStream() {
            @Override public void write(int value) { throw new AssertionError("Expected window write"); }
            @Override public void write(byte[] bytes, int offset, int length) throws IOException {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new IOException("Consumer wait exceeded");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Consumer interrupted", failure);
                }
            }
        };
        var pool = Executors.newSingleThreadExecutor();
        try {
            var result = pool.submit(() -> ExactObjectRangeTransfer.copyTo(REVISION, 0, 9, 3,
                    (start, length, buffer) -> {
                        reads.incrementAndGet();
                        buffer.put(new byte[length]);
                    }, sink, () -> {}));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(reads).hasValue(1);
            release.countDown();
            assertThat(result.get(5, TimeUnit.SECONDS)).isEqualTo(9L);
            assertThat(reads).hasValue(3);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void exactWindowRejectsAnUnqualifiedAccessorBeforeOpeningTheResponse() {
        var fixture = new Readback(new byte[]{1});
        fixture.exactReads = false;
        assertThatThrownBy(() -> ExactObjectRangeWindow.open(fixture, fixture.location, fixture.receipt, 0, 1))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(fixture.offsets).isEmpty();
    }

    @Test
    void exactWindowSupportsBothBufferedAndStreamedConsumersWithoutChangingOwnership() throws IOException {
        var fixture = new Readback(new byte[]{1, 2, 3, 4, 5, 6});
        byte[] buffer = new byte[5];
        try (var window = ExactObjectRangeWindow.open(fixture, fixture.location, fixture.receipt, 1, 3)) {
            window.readFully(buffer, 1, 3);
            assertThat(buffer).containsExactly(0, 2, 3, 4, 0);
            assertThat(window.complete()).isTrue();
            assertThat(fixture.closes).isZero();
        }
        assertThat(fixture.closes).isOne();
        try (var window = ExactObjectRangeWindow.open(fixture, fixture.location, fixture.receipt, 3, 2)) {
            assertThat(window.read(buffer, 1, 1)).isOne();
            assertThat(window.complete()).isFalse();
            assertThat(window.read(buffer, 2, 3)).isOne();
            assertThat(window.complete()).isTrue();
            assertThat(window.read(buffer, 0, buffer.length)).isEqualTo(-1);
            assertThat(buffer).containsExactly(0, 4, 5, 4, 0);
        }
        assertThat(fixture.offsets).containsExactly(1L, 3L);
        assertThat(fixture.closes).isEqualTo(2);
    }

    @Test
    void bufferedWindowChecksCancellationBeforeReadingTheNextChunkOrEndMarker() throws IOException {
        for (int size : List.of(32, 128 * 1024)) {
            var fixture = new Readback(new byte[size]);
            var stopped = new java.util.concurrent.CancellationException("cancelled during a read");
            try (var window = ExactObjectRangeWindow.open(fixture, fixture.location, fixture.receipt, 0, size)) {
                assertThatThrownBy(() -> window.readFully(new byte[size], 0, size, () -> {
                    if (fixture.largestRead != 0) throw stopped;
                })).isSameAs(stopped);
                assertThat(fixture.largestRead).isEqualTo(Math.min(size, 64 * 1024));
                assertThat(window.complete()).isEqualTo(size <= 64 * 1024);
                assertThat(fixture.terminalReads).isZero();
            }
            assertThat(fixture.closes).isOne();
        }
    }

    @Test
    void verifiesBoundedMetadataBeforeReturningItsOriginalBytes() throws IOException {
        byte[] payload = new byte[ExactObjectRangeTransfer.MAX_RANGE_BYTES];
        for (int i = 0; i < payload.length; i++) payload[i] = (byte) i;
        var fixture = new Readback(payload);
        var observed = ExactObjectRangeTransfer.readVerified(fixture, fixture.location, fixture.receipt,
                Sha256Digests.sha256Hex(payload), payload.length, () -> {});
        assertThat(observed).isEqualTo(payload).isNotSameAs(payload);
        assertThat(fixture.stats).isOne();
        assertThat(fixture.offsets).containsExactly(0L);
        assertThat(fixture.closes).isOne();
        assertThat(fixture.largestRead).isLessThanOrEqualTo(64 * 1024);
        var empty = new Readback(new byte[0]);
        assertThat(ExactObjectRangeTransfer.readVerified(empty, empty.location, empty.receipt,
                Sha256Digests.sha256Hex(empty.bytes), 0, () -> {})).isEmpty();
        assertThat(empty.stats).isOne();
        assertThat(empty.offsets).isEmpty();
        assertThat(empty.closes).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void boundedRangeCopiesIntoSlicedHeapAndDirectBuffersWithoutAdvancingTheCaller(boolean direct) throws IOException {
        int length = 2 * 64 * 1024 + 137;
        byte[] payload = new byte[length + 41];
        for (int i = 0; i < payload.length; i++) payload[i] = (byte) (i % 251);
        var fixture = new Readback(payload);

        int sliceStart = 11;
        int prefix = 7;
        int suffix = 19;
        int first = sliceStart + prefix;
        ByteBuffer backing = direct ? ByteBuffer.allocateDirect(first + length + suffix)
                : ByteBuffer.allocate(first + length + suffix);
        for (int i = 0; i < backing.capacity(); i++) backing.put(i, (byte) 127);
        ByteBuffer slice = backing.duplicate().position(sliceStart).slice();
        slice.position(prefix).limit(prefix + length);
        int candidate = ExactObjectRangeTransfer.copy(fixture, fixture.location, fixture.receipt, 41, length, slice,
                () -> {});

        assertThat(candidate).isEqualTo(prefix + length);
        assertThat(slice.position()).isEqualTo(prefix);
        assertThat(slice.limit()).isEqualTo(prefix + length);
        assertThat(backing.position()).isZero();
        byte[] actual = new byte[backing.capacity()];
        backing.duplicate().get(actual);
        byte[] expected = new byte[actual.length];
        Arrays.fill(expected, (byte) 127);
        System.arraycopy(payload, 41, expected, first, length);
        assertThat(actual).isEqualTo(expected);
        assertThat(fixture.offsets).containsExactly(41L);
        assertThat(fixture.largestRead).isEqualTo(64 * 1024);
        assertThat(fixture.closes).isOne();
        if (direct) {
            assertThat(fixture.lastReadBuffer).hasSize(64 * 1024);
        } else {
            assertThat(fixture.lastReadBuffer).isSameAs(backing.array());
        }
    }

    @Test
    void joinedRangeStopsBeforeTheTerminalProviderReadWhenTheOwnerCancelsAfterTheBody() {
        var fixture = new Readback(new byte[]{1, 2, 3});
        var destination = ByteBuffer.allocateDirect(6).position(2);
        var cancelled = new java.util.concurrent.CancellationException("Range owner closed");
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copy(fixture, fixture.location, fixture.receipt,
                0, 3, destination, () -> {
                    if (fixture.largestRead != 0) throw cancelled;
                })).isSameAs(cancelled);
        assertThat(fixture.offsets).containsExactly(0L);
        assertThat(fixture.terminalReads).isZero();
        assertThat(fixture.closes).isOne();
        assertThat(destination.position()).isEqualTo(2);
    }

    @Test
    void joinedRangeRechecksTheOwnerAfterTheProviderResponseCloses() {
        var fixture = new Readback(new byte[]{1, 2, 3});
        var destination = ByteBuffer.allocate(4).position(1);
        var cancelled = new java.util.concurrent.CancellationException("Range owner closed");
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copy(fixture, fixture.location, fixture.receipt,
                0, 3, destination, () -> {
                    if (fixture.closes != 0) throw cancelled;
                })).isSameAs(cancelled);
        assertThat(fixture.terminalReads).isOne();
        assertThat(fixture.closes).isOne();
        assertThat(destination.position()).isOne();
    }

    @Test
    void reservedReadbackHashesOnlyTheAcknowledgedVersionWithBoundedJoinedWindows() throws IOException {
        int window = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
        byte[] bytes = new byte[window + 3];
        Arrays.fill(bytes, (byte) 73);
        assertReadback(new Readback(bytes), bytes.length, Sha256Digests.sha256Hex(bytes), List.of(0L, (long) window));
        assertReadback(new Readback(new byte[0]), 0, Sha256Digests.sha256Hex(new byte[0]), List.of());
        var small = new Readback(new byte[137]);
        assertReadback(small, small.bytes.length, Sha256Digests.sha256Hex(small.bytes), List.of(0L));
        assertThat(small.lastReadBuffer.length).isEqualTo(small.bytes.length);
    }

    @ParameterizedTest
    @ValueSource(ints = {4096, 96 * 1024})
    void chargesEachStreamedWindowBeforeOpeningAndAfterJoiningThePreviousOne(int window) throws IOException {
        var fixture = new Readback(new byte[2 * window + 17]);
        var sizes = new ArrayList<Long>();
        String digest = ExactObjectRangeTransfer.digestReservedRevision(fixture, fixture.location, fixture.receipt,
                "file", window, length -> {
                    assertThat(fixture.stats).isOne();
                    assertThat(fixture.offsets).hasSize(sizes.size());
                    assertThat(fixture.closes).isEqualTo(sizes.size());
                    sizes.add(length);
                }, () -> {});
        assertThat(digest).isEqualTo(Sha256Digests.sha256Hex(fixture.bytes));
        assertThat(sizes).containsExactly((long) window, (long) window, 17L);
        assertThat(fixture.closes).isEqualTo(3);
        assertThat(fixture.lastReadBuffer.length).isEqualTo(Math.min(window, 64 * 1024));
        assertThat(fixture.largestRead).isEqualTo(Math.min(window, 64 * 1024));
    }

    @Test
    void streamsExactSourceToBorrowedSinkWithOneScratchAndIndependentByteAdmissions() throws IOException {
        int window = 96 * 1024;
        byte[] content = new byte[2 * window + 17];
        for (int i = 0; i < content.length; i++) content[i] = (byte) (i % 251);
        var fixture = new Readback(content);
        var received = new ObservedSink();
        var scratch = new AtomicReference<byte[]>();
        var readAdmission = new ArrayList<Long>();
        var outputAdmission = new java.util.concurrent.atomic.AtomicLong();
        var sink = new OutputStream() {
            @Override public void write(int value) { throw new AssertionError("Expected bounded body chunk"); }
            @Override public void write(byte[] bytes, int offset, int length) {
                if (scratch.get() == null) scratch.set(bytes);
                assertThat(bytes).isSameAs(scratch.get()).isSameAs(fixture.lastReadBuffer);
                assertThat(bytes.length).isLessThanOrEqualTo(64 * 1024);
                assertThat(outputAdmission).hasValue((long) received.size() + length);
                received.write(bytes, offset, length);
            }
            @Override public void close() { received.close(); }
            @Override public void flush() { received.flush(); }
        };
        String digest = ExactObjectRangeTransfer.streamRevisionTo(fixture, fixture.location, fixture.receipt,
                window, sink, length -> {
                    assertThat(fixture.closes).isEqualTo(readAdmission.size());
                    readAdmission.add(length);
                }, outputAdmission::addAndGet, () -> {});
        assertThat(digest).isEqualTo(Sha256Digests.sha256Hex(content));
        assertThat(received.toByteArray()).containsExactly(content);
        assertThat(received.closes).hasValue(0);
        assertThat(received.flushes).hasValue(0);
        assertThat(fixture.stats).isZero(); // The caller already selected the immutable metadata.
        assertThat(readAdmission).containsExactly((long) window, (long) window, 17L);
        assertThat(outputAdmission).hasValue(content.length);
        assertThat(fixture.closes).isEqualTo(3);
    }

    private static void assertReadback(Readback fixture, long size, String digest, List<Long> offsets) throws IOException {
        assertThat(ExactObjectRangeTransfer.digestReservedRevision(fixture, fixture.location, fixture.receipt,
                "file", size)).isEqualTo(digest);
        assertThat(fixture.stats).isOne();
        assertThat(fixture.offsets).isEqualTo(offsets);
        assertThat(fixture.closes).isEqualTo(offsets.size());
        assertThat(fixture.largestRead).isLessThanOrEqualTo(64 * 1024);
    }

    @Test
    void originalReservedReadbackChecksTheLiveOwnerThroughoutItsJoinedWindows() throws IOException {
        int window = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
        var fixture = new Readback(new byte[window + 3]);
        List<Integer> closedWindows = new ArrayList<>();
        String observed = ExactObjectRangeTransfer.digestReservedRevision(fixture, fixture.location, fixture.receipt,
                "file", fixture.bytes.length, () -> closedWindows.add(fixture.closes));
        assertThat(observed).isEqualTo(Sha256Digests.sha256Hex(fixture.bytes));
        assertThat(fixture.offsets).containsExactly(0L, (long) window);
        assertThat(closedWindows).contains(0, 1, 2);
        assertThat(closedWindows.get(closedWindows.size() - 1)).isEqualTo(2);
        assertThat(fixture.closes).isEqualTo(2);
    }

    @Test
    void reservedReadbackRejectsIdentityDriftBeforeAnyPayloadAndDoesNotReadLatest() {
        var fixture = new Readback(new byte[] {1, 2, 3});
        assertThatThrownBy(() -> ExactObjectRangeTransfer.digestReservedRevision(fixture, fixture.location,
                fixture.receipt, "different", 3)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> ExactObjectRangeTransfer.digestReservedRevision(fixture, fixture.location,
                fixture.receipt, "file", 4)).isInstanceOf(IOException.class);
        assertThat(fixture.stats).isZero();
        fixture.observedVersion = "other";
        assertThatThrownBy(() -> ExactObjectRangeTransfer.digestReservedRevision(fixture, fixture.location,
                fixture.receipt, "file", 3)).isInstanceOf(IOException.class);
        assertThat(fixture.stats).isOne();
        assertThat(fixture.offsets).isEmpty();
    }

    @Test
    void incompleteOrUnjoinedReservedResponseNeverStartsTheNextWindow() {
        for (boolean closeFails : List.of(false, true)) {
            var fixture = new Readback(new byte[ExactObjectRangeTransfer.MAX_RANGE_BYTES + 3]);
            fixture.closeFails = closeFails;
            fixture.shortBody = !closeFails;
            assertThatThrownBy(() -> ExactObjectRangeTransfer.digestReservedRevision(fixture, fixture.location,
                    fixture.receipt, "file", fixture.bytes.length)).isInstanceOf(IOException.class);
            assertThat(fixture.stats).isOne();
            assertThat(fixture.offsets).containsExactly(0L);
            assertThat(fixture.closes).isOne();
        }
    }

    @Test
    void reservedWholeFrameChargesOnceAndUsesOnlyJoinedExactWindows() throws IOException {
        int window = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
        byte[] content = new byte[window + 3];
        content[window] = 19;
        content[window + 2] = 31;
        var fixture = new Readback(content);
        var charges = new ArrayList<Long>();
        var timer = Executors.newSingleThreadScheduledExecutor();
        try {
            assertThatThrownBy(() -> ExactObjectRangeTransfer.readVerifiedReserved(fixture, fixture.location,
                    fixture.receipt, Sha256Digests.sha256Hex(content), content.length, charges::add,
                    () -> java.time.Duration.ofSeconds(15), timer, () -> {})).isInstanceOf(IllegalArgumentException.class);
            assertThat(charges).isEmpty();
            assertThat(fixture.stats).isZero();
            byte[] raw = ExactObjectRangeTransfer.readVerifiedReservedWhole(fixture, fixture.location, fixture.receipt,
                    Sha256Digests.sha256Hex(content), content.length, bytes -> {
                        assertThat(fixture.stats).isZero();
                        charges.add(bytes);
                    }, () -> java.time.Duration.ofSeconds(15), timer, () -> {});
            assertThat(raw).containsExactly(content);
            assertThat(charges).containsExactly((long) content.length);
            assertThat(fixture.stats).isOne();
            assertThat(fixture.offsets).containsExactly(0L, (long) window);
            assertThat(fixture.closes).isEqualTo(2);
        } finally {
            timer.shutdownNow();
        }
    }

    @Test
    void reservedWholeFrameFailsBeforeAnyNextWindowOrUnadmittedAllocation() {
        int window = ExactObjectRangeTransfer.MAX_RANGE_BYTES;
        var timer = Executors.newSingleThreadScheduledExecutor();
        try {
            for (boolean budgetDenied : List.of(true, false)) {
                var fixture = new Readback(new byte[window + 3]);
                fixture.closeFails = !budgetDenied;
                assertThatThrownBy(() -> ExactObjectRangeTransfer.readVerifiedReservedWhole(fixture, fixture.location,
                        fixture.receipt, Sha256Digests.sha256Hex(fixture.bytes), fixture.bytes.length,
                        bytes -> { if (budgetDenied) throw new IllegalStateException("Original budget denied"); },
                        () -> java.time.Duration.ofSeconds(15), timer, () -> {}))
                        .isInstanceOf(budgetDenied ? IllegalStateException.class : IOException.class);
                assertThat(fixture.offsets).hasSize(budgetDenied ? 0 : 1);
                assertThat(fixture.stats).isEqualTo(budgetDenied ? 0 : 1);
                assertThat(fixture.closes).isEqualTo(budgetDenied ? 0 : 1);
            }
        } finally {
            timer.shutdownNow();
        }
    }

    /** Pure body/window oracle; actual provider SDK regressions exercise the same physical helper. */
    @Test
    void boundedExactSubrangeDoesNotOpenAfterExpiryOrReturnOnCancelledClose() throws Exception {
        var timer = Executors.newSingleThreadScheduledExecutor();
        try {
            var fixture = new Readback(new byte[]{0, 1, 2, 3, 4});
            var target = ByteBuffer.allocate(2);
            assertThat(ExactObjectRangeTransfer.copyBounded(fixture, fixture.location, fixture.receipt, 1, 2,
                    target, () -> java.time.Duration.ofSeconds(5), timer, () -> {})).isEqualTo(2);
            assertThat(target.array()).containsExactly(1, 2);
            assertThat(fixture.offsets).containsExactly(1L);
            assertThat(fixture.closes).isOne();
            assertThatThrownBy(() -> ExactObjectRangeTransfer.copyBounded(fixture, fixture.location, fixture.receipt,
                    0, 1, ByteBuffer.allocate(1), () -> java.time.Duration.ZERO, timer, () -> {}))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(fixture.offsets).containsExactly(1L);
            fixture.closeFails = true;
            assertThatThrownBy(() -> ExactObjectRangeTransfer.copyBounded(fixture, fixture.location, fixture.receipt,
                    2, 1, ByteBuffer.allocate(1), () -> java.time.Duration.ofSeconds(5), timer, () -> {}))
                    .isInstanceOf(IOException.class);
            assertThat(fixture.offsets).containsExactly(1L, 2L);
        } finally {
            timer.shutdownNow();
        }
    }

    private static final class Readback implements ObjectStoreAccessor {
        private final ObjectLocation location = new ObjectLocation(new StorageProfile("fixture", StorageType.S3,
                "bucket", "objects", "https://fixture.invalid", "us-east-1", Map.of(), Map.of()), "objects");
        private final byte[] bytes;
        private final ExactObjectRevision receipt;
        private final List<Long> offsets = new ArrayList<>();
        private String observedVersion = "original";
        private int stats;
        private int closes;
        private int largestRead;
        private int terminalReads;
        private byte[] lastReadBuffer;
        private boolean exactReads = true;
        private boolean shortBody;
        private boolean closeFails;

        private Readback(byte[] bytes) {
            this.bytes = bytes;
            receipt = location.exactRevision("file", "original", bytes.length);
        }

        @Override public StorageType storageType() { return StorageType.S3; }
        @Override public boolean supportsExactVersionReads() { return exactReads; }
        @Override public FileStat statRevision(ObjectLocation selected, ExactObjectRevision original) {
            return statReservedRevision(selected, original);
        }
        @Override public FileStat statReservedRevision(ObjectLocation selected, ExactObjectRevision original) {
            assertThat(selected).isEqualTo(location);
            assertThat(original).isEqualTo(receipt);
            stats++;
            return new FileStat("file", bytes.length, Instant.EPOCH, null, null, observedVersion, null,
                    observedVersion);
        }
        @Override public FileStat statReservedRevision(ObjectLocation selected, ExactObjectRevision original, java.time.Duration remaining) {
            assertThat(remaining).isPositive();
            return statReservedRevision(selected, original);
        }
        @Override public InputStream openRevisionRange(ObjectLocation selected, ExactObjectRevision original,
                long offset, long length, java.time.Duration remaining) {
            assertThat(remaining).isPositive();
            var body = openRevisionRange(selected, original, offset, length);
            return new ExactObjectReadStream(body, body::close, length);
        }
        @Override public InputStream openRevisionRange(ObjectLocation selected, ExactObjectRevision original,
                long offset, long length) {
            assertThat(selected).isEqualTo(location);
            assertThat(original).isEqualTo(receipt);
            assertThat(length).isBetween(1L, (long) ExactObjectRangeTransfer.MAX_RANGE_BYTES);
            offsets.add(offset);
            int count = Math.toIntExact(length) - (shortBody ? 1 : 0);
            return new ByteArrayInputStream(bytes, Math.toIntExact(offset), count) {
                @Override public synchronized int read(byte[] buffer, int start, int length) {
                    largestRead = Math.max(largestRead, length);
                    lastReadBuffer = buffer;
                    return super.read(buffer, start, length);
                }
                @Override public synchronized int read() {
                    terminalReads++;
                    return super.read();
                }
                @Override public void close() throws IOException {
                    closes++;
                    if (closeFails) throw new IOException("Incomplete joined response close");
                }
            };
        }
        @Override public FileStat head(ObjectLocation selected, String path) { throw unwanted(); }
        @Override public InputStream openRange(ObjectLocation selected, String path, long offset, long length,
                String version) { throw unwanted(); }
        @Override public FileStat put(ObjectLocation selected, String path, InputStream data, long size,
                String contentType) { throw unwanted(); }
        @Override public MultipartUpload beginMultipart(ObjectLocation selected, String path, String contentType) {
            throw unwanted();
        }
        @Override public UploadedPart uploadPart(MultipartUpload upload, int part, InputStream data, long size) {
            throw unwanted();
        }
        @Override public FileStat completeMultipart(MultipartUpload upload, List<UploadedPart> parts) { throw unwanted(); }
        @Override public void abortMultipart(MultipartUpload upload) { throw unwanted(); }
        @Override public FileListing list(ObjectLocation selected, String prefix, String token, int pageSize) {
            throw unwanted();
        }
        @Override public void delete(ObjectLocation selected, String path, String version) { throw unwanted(); }
        private static AssertionError unwanted() { return new AssertionError("Unexpected non-historical operation"); }
    }

    private static final class ObservedSink extends ByteArrayOutputStream {
        private final AtomicInteger closes = new AtomicInteger();
        private final AtomicInteger flushes = new AtomicInteger();

        @Override public void close() { closes.incrementAndGet(); }
        @Override public void flush() { flushes.incrementAndGet(); }
    }
}
