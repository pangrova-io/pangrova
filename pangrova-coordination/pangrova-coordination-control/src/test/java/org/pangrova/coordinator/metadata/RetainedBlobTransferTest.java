package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.LanceBlobReadResult;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedBlobTransferTest {
    private static final byte[] PAYLOAD = {0, 1, 2, 3, 4, 5, 6};

    private static long transfer(long size, long offset, long length, int window,
            RetainedBlobTransfer.RangeReader reader, OutputStream sink) throws IOException {
        var releases = new AtomicInteger();
        var checkpoints = new AtomicLong();
        try (var stream = RetainedBlobTransfer.open(size, offset, length, window, reader,
                checkpoints::incrementAndGet, releases::incrementAndGet)) {
            long delivered = stream.transferTo(sink);
            long pages = Math.max(1, (length + window - 1) / window);
            assertThat(checkpoints.get()).isEqualTo(pages * 2 + (length == 0 ? 0 : 1));
            return delivered;
        } finally {
            assertThat(releases).hasValue(1);
        }
    }

    @Test
    void reentrantConsumerCloseCannotCompleteTheTransfer() throws Exception {
        var releases = new AtomicInteger();
        var ranges = new AtomicInteger();
        var checks = new AtomicInteger();
        var reader = (RetainedBlobTransfer.RangeReader) (offset, count) -> {
            ranges.incrementAndGet();
            return page(offset, count);
        };
        try (var stream = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, PAYLOAD.length,
                reader, checks::incrementAndGet, releases::incrementAndGet)) {
            var sink = new OutputStream() {
                @Override
                public void write(int value) throws IOException {
                    stream.close();
                }
            };
            assertThatThrownBy(() -> stream.transferTo(sink)).isInstanceOf(IOException.class)
                    .hasMessage("Retained Blob stream is closed");
            assertThat(ranges).hasValue(1);
            assertThat(checks).hasValue(2);
            assertThat(releases).hasValue(1);
        }
        assertThat(releases).hasValue(1);
    }

    @Test
    void streamAndChannelPreserveOriginalFailureWhenTheSameFailureRecursDuringClose() throws Exception {
        var failure = new IllegalStateException("Original Blob owner no longer holds the read");
        Runnable check = () -> { throw failure; };
        var reader = (RetainedBlobTransfer.RangeReader) (offset, count) -> {
            throw new AssertionError("A failed checkpoint must not read the backing object");
        };
        try (var stream = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, reader, check, check)) {
            assertThatThrownBy(stream::read).isSameAs(failure);
        }
        try (var channel = RetainedBlobTransfer.openChannel(PAYLOAD.length, 0, PAYLOAD.length, 3,
                reader, check, check)) {
            assertThatThrownBy(() -> channel.read(ByteBuffer.allocate(1))).isSameAs(failure);
            assertThat(channel.isOpen()).isFalse();
        }
    }

    @Test
    void finalSinkWriteCannotCompleteAfterTheRetainedOwnerCloses() throws Exception {
        var current = new java.util.concurrent.atomic.AtomicBoolean(true);
        var releases = new AtomicInteger();
        var payload = ByteString.copyFromUtf8("abcd");
        try (var stream = RetainedBlobTransfer.open(payload.size(), 0, payload.size(), payload.size(),
                (offset, count) -> LanceBlobReadResult.newBuilder().setSdkJoined(true).setBlobSize(payload.size())
                        .setRangeOffset(offset).setData(payload.substring(0, count)).setEof(true).build(),
                () -> {
                    if (!current.get()) throw new IllegalStateException("Original retained owner is closed");
                }, releases::incrementAndGet)) {
            var sink = new java.io.OutputStream() {
                @Override public void write(int data) {
                    current.set(false);
                }
            };
            assertThatThrownBy(() -> stream.transferTo(sink))
                    .hasMessage("Original retained owner is closed");
            assertThat(releases).hasValue(1);
        }
        assertThat(releases).hasValue(1);
    }

    @Test
    void transfersJoinedPagesInOrderAndSupportsExactTailAndEof() throws Exception {
        var ranges = new ArrayList<String>();
        var sink = new ByteArrayOutputStream();
        var reader = (RetainedBlobTransfer.RangeReader) (offset, length) -> {
            ranges.add(offset + ":" + length);
            return page(offset, length);
        };
        assertThat(transfer(PAYLOAD.length, 0, PAYLOAD.length, 3, reader, sink))
                .isEqualTo(PAYLOAD.length);
        assertThat(sink.toByteArray()).isEqualTo(PAYLOAD);
        assertThat(ranges).containsExactly("0:3", "3:3", "6:1");
        ranges.clear();
        sink.reset();
        assertThat(transfer(PAYLOAD.length, 4, 2, 3, reader, sink)).isEqualTo(2);
        assertThat(sink.toByteArray()).containsExactly(4, 5);
        assertThat(transfer(PAYLOAD.length, PAYLOAD.length, 0, 3, reader, sink)).isZero();
        assertThat(ranges).containsExactly("4:2", "7:0");
    }

    @Test
    void sinkFailureStopsTheTransferWithoutRereadingAnAcknowledgedRange() {
        List<Long> starts = new ArrayList<>();
        var sink = new OutputStream() {
            @Override public void write(int value) throws IOException {
                throw new IOException("fixture consumer closed");
            }
        };
        assertThatThrownBy(() -> transfer(PAYLOAD.length, 0, PAYLOAD.length, 2,
                (offset, length) -> {
                    starts.add(offset);
                    return page(offset, length);
                }, sink)).isInstanceOf(IOException.class);
        assertThat(starts).containsExactly(0L);
    }

    @Test
    void largePayloadUsesFixedPageWorkingSetRatherThanRetainingWholeMedia() throws Exception {
        int window = 64 * 1024;
        long total = 128L * 1024 * 1024;
        var bytes = ByteString.copyFrom(new byte[window]);
        var received = new AtomicLong();
        var requests = new AtomicLong();
        var sink = new OutputStream() {
            @Override public void write(int value) {
                received.incrementAndGet();
            }
            @Override public void write(byte[] data, int offset, int length) {
                received.addAndGet(length);
            }
        };
        long copied = transfer(total, 0, total, window, (offset, length) -> {
            assertThat(offset).isEqualTo(received.get());
            assertThat(length).isEqualTo(window);
            requests.incrementAndGet();
            return LanceBlobReadResult.newBuilder().setSdkJoined(true).setBlobSize(total)
                    .setRangeOffset(offset).setData(bytes).setEof(offset + length == total).build();
        }, sink);
        assertThat(copied).isEqualTo(total);
        assertThat(received).hasValue(total);
        assertThat(requests).hasValue(total / window);
    }

    @Test
    void pullStreamRetainsOneRangeAndReleasesTheOriginalPermitOnEof() throws Exception {
        var ranges = new ArrayList<String>();
        var releases = new AtomicInteger();
        var reader = (RetainedBlobTransfer.RangeReader) (offset, length) -> {
            ranges.add(offset + ":" + length);
            return page(offset, length);
        };
        try (var stream = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, reader,
                () -> {}, releases::incrementAndGet)) {
            assertThat(ranges).isEmpty();
            assertThat(stream.available()).isZero();
            assertThat(stream.read(new byte[1], 0, 0)).isZero();
            assertThat(ranges).isEmpty();

            assertThat(stream.read()).isZero();
            assertThat(stream.available()).isEqualTo(2);
            byte[] target = new byte[8];
            assertThat(stream.read(target, 2, 6)).isEqualTo(2);
            assertThat(java.util.Arrays.copyOfRange(target, 2, 4)).containsExactly(1, 2);
            assertThat(ranges).containsExactly("0:3");
            assertThat(releases).hasValue(0);

            assertThat(stream.read(target, 0, target.length)).isEqualTo(3);
            assertThat(java.util.Arrays.copyOfRange(target, 0, 3)).containsExactly(3, 4, 5);
            assertThat(stream.read()).isEqualTo(6);
            assertThat(releases).hasValue(1);
            assertThat(stream.read()).isEqualTo(-1);
            assertThat(stream.read(target, 0, 0)).isZero();
            assertThat(ranges).containsExactly("0:3", "3:3", "6:1");
        }
        assertThat(releases).hasValue(1);
    }

    @Test
    void transferToDeliversJoinedPagesDirectlyAndRetainsOperationThroughTheFinalSinkWrite() throws Exception {
        int window = 64 * 1024;
        long size = 64L * 1024 * 1024 + 137;
        byte[] block = new byte[window];
        for (int i = 0; i < block.length; i++) block[i] = (byte) (i % 251);
        var bytes = ByteString.copyFrom(block);
        var expected = java.security.MessageDigest.getInstance("SHA-256");
        var actual = java.security.MessageDigest.getInstance("SHA-256");
        expected.update(block, 1, window - 1);
        for (long remaining = size - window; remaining > 0; remaining -= window) {
            expected.update(block, 0, (int) Math.min(window, remaining));
        }

        var releases = new AtomicInteger();
        var requests = new AtomicLong();
        var writes = new AtomicLong();
        var sinkCloses = new AtomicInteger();
        var delivered = new AtomicLong(1);
        var reader = (RetainedBlobTransfer.RangeReader) (position, count) -> {
            assertThat(position).isEqualTo(requests.get() * window);
            assertThat(count).isEqualTo((int) Math.min(window, size - position));
            assertThat(delivered.get()).isEqualTo(Math.max(1, position));
            requests.incrementAndGet();
            return LanceBlobReadResult.newBuilder().setSdkJoined(true).setBlobSize(size)
                    .setRangeOffset(position).setData(bytes.substring(0, count))
                    .setEof(position + count == size).build();
        };
        var sink = new OutputStream() {
            @Override public void write(int value) {
                throw new AssertionError("Expected direct joined page delivery");
            }

            @Override public void write(byte[] data, int offset, int count) {
                assertThat(releases).hasValue(0);
                assertThat(count).isEqualTo(
                        (int) Math.min(size - delivered.get(), window - delivered.get() % window));
                actual.update(data, offset, count);
                delivered.addAndGet(count);
                writes.incrementAndGet();
            }

            @Override public void close() {
                sinkCloses.incrementAndGet();
            }
        };
        try (var stream = RetainedBlobTransfer.open(size, 0, size, window, reader,
                () -> {}, releases::incrementAndGet)) {
            assertThat(stream.read()).isZero();
            assertThat(stream.transferTo(sink)).isEqualTo(size - 1);
            assertThat(stream.transferTo(sink)).isZero();
            assertThat(releases).hasValue(1);
        }
        assertThat(requests).hasValue(1025);
        assertThat(writes).hasValue(1025);
        assertThat(sinkCloses).hasValue(0);
        assertThat(delivered).hasValue(size);
        assertThat(actual.digest()).isEqualTo(expected.digest());
        assertThat(releases).hasValue(1);
    }

    @Test
    void transferToReleasesOperationOnOrdinarySinkCloseWithoutRereadingOrClosingTheSink() throws Exception {
        var requests = new AtomicInteger();
        var releases = new AtomicInteger();
        var sinkCloses = new AtomicInteger();
        var sink = new OutputStream() {
            @Override public void write(int value) throws IOException {
                throw new IOException("Consumer output closed");
            }

            @Override public void close() {
                sinkCloses.incrementAndGet();
            }
        };
        try (var stream = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, (offset, length) -> {
            requests.incrementAndGet();
            return page(offset, length);
        }, () -> {}, releases::incrementAndGet)) {
            assertThatThrownBy(() -> stream.transferTo(sink)).isInstanceOf(IOException.class)
                    .hasMessage("Consumer output closed");
            assertThat(releases).hasValue(1);
            assertThat(requests).hasValue(1);
        }
        assertThat(releases).hasValue(1);
        assertThat(sinkCloses).hasValue(0);
    }

    @Test
    void earlyCloseAndExplicitResumeDoNotReadUnconsumedRanges() throws Exception {
        var ranges = new ArrayList<String>();
        var releases = new AtomicInteger();
        var reader = (RetainedBlobTransfer.RangeReader) (offset, length) -> {
            ranges.add(offset + ":" + length);
            return page(offset, length);
        };
        var initial = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, reader,
                () -> {}, releases::incrementAndGet);
        assertThat(initial.read()).isZero();
        assertThat(initial.read()).isEqualTo(1);
        initial.close();
        assertThatThrownBy(initial::read).isInstanceOf(IOException.class);
        assertThat(ranges).containsExactly("0:3");
        assertThat(releases).hasValue(1);

        try (var resumed = RetainedBlobTransfer.open(PAYLOAD.length, 2, 5, 3, reader,
                () -> {}, releases::incrementAndGet)) {
            var sink = new ByteArrayOutputStream();
            assertThat(resumed.transferTo(sink)).isEqualTo(5);
            assertThat(sink.toByteArray()).containsExactly(2, 3, 4, 5, 6);
        }
        assertThat(ranges).containsExactly("0:3", "2:3", "5:2");
        assertThat(releases).hasValue(2);
    }

    @Test
    void standardSkipDiscardsLargeMediaSpansAndTransfersOnlyTheExactRemainingBytes() throws Exception {
        long size = 128L * 1024 * 1024 + 137;
        long start = 123;
        int window = 64 * 1024;
        long jumped = start + 18 + 96L * 1024 * 1024;
        long tail = size - 31;
        var reads = new ArrayList<String>();
        var releases = new AtomicInteger();
        var reader = (RetainedBlobTransfer.RangeReader) (offset, count) -> {
            reads.add(offset + ":" + count);
            byte[] actual = new byte[count];
            for (int i = 0; i < count; ++i) actual[i] = (byte) ((offset + i) % 251);
            return LanceBlobReadResult.newBuilder().setSdkJoined(true).setBlobSize(size)
                    .setRangeOffset(offset).setData(ByteString.copyFrom(actual)).setEof(offset + count == size)
                    .build();
        };
        try (var stream = RetainedBlobTransfer.open(size, start, size - start, window, reader,
                () -> {}, releases::incrementAndGet)) {
            assertThat(stream.read()).isEqualTo((int) (start % 251));
            assertThat(stream.skip(17)).isEqualTo(17);
            assertThat(stream.available()).isEqualTo(window - 18);
            stream.skipNBytes(96L * 1024 * 1024);
            assertThat(stream.available()).isZero();
            assertThat(reads).containsExactly(start + ":" + window);
            assertThat(stream.read()).isEqualTo((int) (jumped % 251));
            assertThat(reads).containsExactly(start + ":" + window, jumped + ":" + window);
            stream.skipNBytes(tail - jumped - 1);
            assertThat(stream.available()).isZero();

            var output = new ByteArrayOutputStream();
            assertThat(stream.transferTo(output)).isEqualTo(31);
            byte[] expected = new byte[31];
            for (int i = 0; i < expected.length; ++i) expected[i] = (byte) ((tail + i) % 251);
            assertThat(output.toByteArray()).isEqualTo(expected);
            assertThat(reads).containsExactly(start + ":" + window, jumped + ":" + window, tail + ":31");
            assertThat(stream.skip(10)).isZero();
            assertThat(stream.read()).isEqualTo(-1);
            assertThat(releases).hasValue(1);
        }
        assertThat(releases).hasValue(1);

        reads.clear();
        try (var stream = RetainedBlobTransfer.open(size, start, size - start, window, reader,
                () -> {}, releases::incrementAndGet)) {
            // Logical EOF after an intentional discard is not an actual SDK
            // read. It releases the original operation without fetching media.
            assertThat(stream.skip(size)).isEqualTo(size - start);
            assertThat(stream.read()).isEqualTo(-1);
            assertThat(reads).isEmpty();
            assertThat(releases).hasValue(2);
        }
    }

    @Test
    void emptyExtentRechecksTheOwnerAfterJoiningTheNativeResponse() throws Exception {
        var active = new AtomicBoolean(true);
        var releases = new AtomicInteger();
        var calls = new AtomicInteger();
        try (var stream = RetainedBlobTransfer.open(PAYLOAD.length, PAYLOAD.length, 0, 3,
                (offset, count) -> {
                    calls.incrementAndGet();
                    assertThat(offset).isEqualTo(PAYLOAD.length);
                    assertThat(count).isZero();
                    active.set(false);
                    return page(offset, count);
                }, () -> {
                    if (!active.get()) throw new IllegalStateException("Original owner changed before EOF joined");
                }, releases::incrementAndGet)) {
            assertThatThrownBy(stream::read).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Original owner changed");
            assertThatThrownBy(stream::read).isInstanceOf(IOException.class);
        }
        assertThat(calls).hasValue(1);
        assertThat(releases).hasValue(1);
    }

    @Test
    void cancellationAndRangeFailureReleaseThePermitWithoutAutomaticReplay() throws Exception {
        var cancelled = new AtomicBoolean();
        var releases = new AtomicInteger();
        var starts = new ArrayList<Long>();
        var stream = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, (offset, length) -> {
            starts.add(offset);
            return page(offset, length);
        }, () -> {
            if (cancelled.get()) throw new IllegalStateException("fixture owner closed");
        }, releases::incrementAndGet);
        assertThat(stream.read()).isZero();
        cancelled.set(true);
        assertThatThrownBy(stream::read).hasMessageContaining("fixture owner closed");
        assertThatThrownBy(stream::read).isInstanceOf(IOException.class);
        stream.close();
        assertThat(starts).containsExactly(0L);
        assertThat(releases).hasValue(1);

        try (var failed = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, (offset, length) -> {
            starts.add(offset);
            return page(offset, length).toBuilder().setSdkJoined(false).build();
        }, () -> {}, releases::incrementAndGet)) {
            assertThatThrownBy(failed::read).hasMessageContaining("Joined Blob page differs");
            assertThatThrownBy(failed::read).isInstanceOf(IOException.class);
        }
        assertThat(starts).containsExactly(0L, 0L);
        assertThat(releases).hasValue(2);
    }

    @Test
    void zeroExtentRequiresOneActualSdkEofAndNeverFetchesBeforeRead() throws Exception {
        var requests = new AtomicInteger();
        var releases = new AtomicInteger();
        try (var stream = RetainedBlobTransfer.open(PAYLOAD.length, PAYLOAD.length, 0, 3, (offset, length) -> {
            requests.incrementAndGet();
            assertThat(offset).isEqualTo(PAYLOAD.length);
            assertThat(length).isZero();
            return page(offset, length);
        }, () -> {}, releases::incrementAndGet)) {
            assertThat(stream.skip(1)).isZero();
            assertThat(requests).hasValue(0);
            assertThat(stream.read()).isEqualTo(-1);
            assertThat(stream.read()).isEqualTo(-1);
            assertThat(requests).hasValue(1);
        }
        assertThat(releases).hasValue(1);
    }

    @Test
    void closeJoinsTheEnteredRangeBeforeReleasingThePermit() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var allow = new java.util.concurrent.CountDownLatch(1);
        var closing = new java.util.concurrent.CountDownLatch(1);
        var releases = new AtomicInteger();
        var stream = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, (offset, length) -> {
            entered.countDown();
            try {
                if (!allow.await(5, java.util.concurrent.TimeUnit.SECONDS)) {
                    throw new AssertionError("fixture timed out");
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(error);
            }
            return page(offset, length);
        }, () -> {}, releases::incrementAndGet);
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var read = executor.submit(() -> stream.read());
            assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            var close = executor.submit(() -> {
                closing.countDown();
                stream.close();
                return null;
            });
            assertThat(closing.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(releases).hasValue(0);
            allow.countDown();
            assertThat(read.get(5, java.util.concurrent.TimeUnit.SECONDS)).isZero();
            close.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(releases).hasValue(1);
        } finally {
            allow.countDown();
            stream.close();
            executor.shutdownNow();
        }
        assertThat(releases).hasValue(1);
    }

    @Test
    void seekableChannelReadsOrdinaryOutOfOrderWindowsWithinItsOriginalFetchBudget() throws Exception {
        var ranges = new ArrayList<String>();
        var fetched = new AtomicLong();
        var releases = new AtomicInteger();
        var reader = (RetainedBlobTransfer.RangeReader) (offset, length) -> {
            ranges.add(offset + ":" + length);
            fetched.addAndGet(length);
            return page(offset, length);
        };
        try (var channel = RetainedBlobTransfer.openChannel(PAYLOAD.length, 1, 6, 2, reader,
                () -> {}, releases::incrementAndGet)) {
            assertThat(channel.size()).isEqualTo(6);
            assertThat(channel.position()).isZero();
            channel.position(3);
            assertThat(ranges).isEmpty();
            var first = ByteBuffer.allocate(2);
            assertThat(channel.read(first)).isEqualTo(2);
            assertThat(first.array()).containsExactly(4, 5);
            // Rewind inside the retained page without an extra SDK range.
            channel.position(4);
            var one = ByteBuffer.allocate(1);
            assertThat(channel.read(one)).isOne();
            assertThat(one.array()).containsExactly(5);
            assertThat(ranges).containsExactly("4:2");

            channel.position(0);
            first.clear();
            assertThat(channel.read(first)).isEqualTo(2);
            assertThat(first.array()).containsExactly(1, 2);
            channel.position(5);
            one.clear();
            assertThat(channel.read(one)).isOne();
            assertThat(one.array()).containsExactly(6);
            one.clear();
            assertThat(channel.read(one)).isEqualTo(-1);
            assertThat(releases).hasValue(0);

            // An ordinary re-fetch spends the remaining original byte grant;
            // a subsequent read inside that same retained page is local.
            channel.position(3);
            one.clear();
            assertThat(channel.read(one)).isOne();
            assertThat(one.array()).containsExactly(4);
            channel.position(3);
            one.clear();
            assertThat(channel.read(one)).isOne();
            assertThat(one.array()).containsExactly(4);
            assertThat(ranges).containsExactly("4:2", "1:2", "6:1", "4:1");
            assertThat(fetched).hasValue(6);
            channel.position(channel.size() + 11);
            one.clear();
            assertThat(channel.read(one)).isEqualTo(-1);
            assertThat(channel.isOpen()).isTrue();
            channel.position(3);
            assertThat(channel.read(one)).isOne();
            assertThat(one.array()).containsExactly(4);
            assertThat(fetched).hasValue(6);
            assertThat(releases).hasValue(0);
        }
        assertThat(releases).hasValue(1);
    }

    @Test
    void seekableEmptyTailVerifiesActualEofOnceAndReleasesOnClose() throws Exception {
        var ranges = new ArrayList<String>();
        var releases = new AtomicInteger();
        try (var channel = RetainedBlobTransfer.openChannel(PAYLOAD.length, PAYLOAD.length, 0, 3,
                (offset, length) -> {
                    ranges.add(offset + ":" + length);
                    return page(offset, length);
                }, () -> {}, releases::incrementAndGet)) {
            assertThat(channel.read(ByteBuffer.allocate(0))).isZero();
            assertThat(ranges).isEmpty();
            assertThat(channel.read(ByteBuffer.allocate(1))).isEqualTo(-1);
            channel.position(0);
            assertThat(channel.read(ByteBuffer.allocate(1))).isEqualTo(-1);
            assertThat(ranges).containsExactly("7:0");
            assertThat(releases).hasValue(0);
        }
        assertThat(releases).hasValue(1);
    }

    private static LanceBlobReadResult page(long offset, int length) {
        return LanceBlobReadResult.newBuilder().setSdkJoined(true).setBlobSize(PAYLOAD.length)
                .setRangeOffset(offset).setData(ByteString.copyFrom(PAYLOAD, (int) offset, length))
                .setEof(offset + length == PAYLOAD.length).build();
    }
}
