package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Objects;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Shared synchronous exact range body transfer; callers own authorization, budget and provider lifetime. */
@Internal
public final class ExactObjectRangeTransfer {
    public static final int MAX_RANGE_BYTES = 8 * 1024 * 1024;
    // A streamed verification range does not allocate its full transport window.
    private static final long MAX_STREAMED_RANGE_BYTES = 64L * 1024 * 1024;
    private static final int BUFFER_BYTES = 64 * 1024;

    private ExactObjectRangeTransfer() {}

    /** Caller-owned, authorized synchronous read; commits the buffer position only on complete success. */
    @FunctionalInterface
    public interface RangeReader {
        void read(long offset, int length, ByteBuffer destination) throws IOException;
    }

    /**
     * Streams one exact interval through a reusable bounded window. The reader must own authorization,
     * byte accounting and joined provider responses. The borrowed sink must consume each write before
     * returning; its backpressure stops all further reads. The caller owns the sink's blocking and
     * cancellation policy: checkpoints cannot interrupt an entered sink write. No retries, flush or close.
     * A failed transfer may have delivered a prefix: callers must discard any incomplete output.
     * Returns the requested length only after every complete window and final checkpoint succeed.
     */
    public static long copyTo(ExactObjectRevision revision, long offset, long length, int windowBytes,
            RangeReader reader, OutputStream sink, Runnable checkpoint) throws IOException {
        Objects.requireNonNull(revision);
        Objects.requireNonNull(reader);
        Objects.requireNonNull(sink);
        Objects.requireNonNull(checkpoint);
        long size = revision.sizeBytes();
        if (offset < 0 || length < 0 || offset > size || length > size - offset
                || windowBytes <= 0 || windowBytes > MAX_RANGE_BYTES) {
            throw new IllegalArgumentException("Exact object transfer exceeds its admitted revision or window");
        }
        checkpoint.run();
        if (length == 0) return 0;
        ByteBuffer window = ByteBuffer.allocate((int) Math.min(windowBytes, length));
        long copied = 0;
        while (copied < length) {
            int count = (int) Math.min(window.capacity(), length - copied);
            window.clear().limit(count);
            reader.read(offset + copied, count, window);
            if (window.position() != count) {
                throw new IOException("Exact object transfer did not complete its bounded window");
            }
            checkpoint.run();
            sink.write(window.array(), 0, count);
            checkpoint.run();
            copied += count;
        }
        return copied;
    }

    /**
     * Loads a small immutable metadata object, never an unbounded data file. The calling domain
     * owns the already admitted exact revision, expected complete content digest and live budget.
     * Returns a private byte array only after positive exact-version stat, complete joined read
     * and digest verification. Uses the existing bounded range copy, independently of latest.
     */
    public static byte[] readVerified(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision revision, String expectedSha256, long maximumBytes, Runnable checkpoint)
            throws IOException {
        Objects.requireNonNull(accessor);
        Objects.requireNonNull(location);
        Objects.requireNonNull(revision);
        Objects.requireNonNull(checkpoint);
        if (maximumBytes < 0 || maximumBytes > MAX_RANGE_BYTES || revision.sizeBytes() > maximumBytes
                || !Sha256Digests.isSha256Hex(expectedSha256) || !accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Verified metadata exceeds the admitted exact read contract");
        }
        String path = location.requireRevisionPath(accessor.storageType(), revision);
        checkpoint.run();
        var stat = accessor.statRevision(location, revision);
        checkpoint.run();
        if (!matchesObservation(stat, path, revision)) {
            throw new IOException("Provider did not verify the exact metadata revision");
        }
        byte[] bytes = new byte[Math.toIntExact(revision.sizeBytes())];
        if (bytes.length > 0 && copy(accessor, location, revision, 0, bytes.length,
                ByteBuffer.wrap(bytes), checkpoint) != bytes.length) {
            throw new IOException("Verified metadata range did not complete its bounded object");
        }
        checkpoint.run();
        if (!Sha256Digests.equalSha256(expectedSha256, Sha256Digests.sha256Hex(bytes))) {
            throw new IOException("Verified metadata content differs from its original digest");
        }
        checkpoint.run();
        return bytes;
    }

    /**
     * Loads one small, durably acknowledged reserved metadata object using
     * the original exact provider version, encryption and complete content
     * digest. The domain caller owns selected authority and the monotonic
     * absolute deadline. Charge before entering either provider operation.
     * No current-key resolution, retry, unbounded open or late success.
     */
    public static byte[] readVerifiedReserved(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision revision, String expectedSha256, long maximumBytes, LongConsumer reserveRead,
            Supplier<Duration> remaining, ScheduledExecutorService cancellation, Runnable checkpoint)
            throws IOException {
        if (maximumBytes <= 0 || maximumBytes > MAX_RANGE_BYTES) {
            throw new IllegalArgumentException("Reserved metadata exceeds single-window exact read contract");
        }
        return readVerifiedReservedWhole(accessor, location, revision, expectedSha256, maximumBytes,
                reserveRead, remaining, cancellation, checkpoint);
    }

    /**
     * Same original reserved exact read path, across bounded 8 MiB windows.
     * Caller must reserve the complete independently qualified heap/decoder
     * budget and original bytes before entering any provider I/O. This
     * method does not enlarge the legacy single-window entrypoint's limit.
     */
    public static byte[] readVerifiedReservedWhole(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision revision, String expectedSha256, long maximumBytes, LongConsumer reserveRead,
            Supplier<Duration> remaining, ScheduledExecutorService cancellation, Runnable checkpoint)
            throws IOException {
        Objects.requireNonNull(reserveRead);
        Objects.requireNonNull(remaining);
        Objects.requireNonNull(cancellation);
        Objects.requireNonNull(checkpoint);
        if (maximumBytes <= 0 || maximumBytes > Integer.MAX_VALUE || revision.sizeBytes() <= 0
                || revision.sizeBytes() > maximumBytes || !Sha256Digests.isSha256Hex(expectedSha256)
                || !accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Reserved metadata exceeds admitted exact read contract");
        }
        String path = location.requireRevisionPath(accessor.storageType(), revision);
        checkpoint.run();
        reserveRead.accept(revision.sizeBytes());
        checkpoint.run();
        var stat = accessor.statReservedRevision(location, revision, positiveRemaining(remaining));
        checkpoint.run();
        if (!matchesObservation(stat, path, revision)) {
            throw new IOException("Provider did not verify exact acknowledged metadata revision");
        }
        byte[] bytes = new byte[Math.toIntExact(revision.sizeBytes())];
        int offset = 0;
        while (offset < bytes.length) {
            checkpoint.run();
            int start = offset;
            int count = Math.min(MAX_RANGE_BYTES, bytes.length - start);
            // Slice the admitted destination: the original copyFrom returns
            // the candidate relative position after exact EOF/close.
            var destination = ByteBuffer.wrap(bytes, start, count).slice();
            int copied = copyFrom(revision, start, count, destination, checkpoint,
                    () -> openBounded(accessor, location, revision, start, count, remaining, cancellation));
            if (copied != count) throw new IOException("Original exact metadata range proof differs");
            offset = Math.addExact(offset, copied);
        }
        if (!Sha256Digests.equalSha256(expectedSha256, Sha256Digests.sha256Hex(bytes))) {
            throw new IOException("Reserved metadata differs from its exact acknowledged content");
        }
        checkpoint.run();
        return bytes;
    }

    private static Duration positiveRemaining(Supplier<Duration> remaining) {
        var duration = Objects.requireNonNull(remaining.get());
        if (duration.isZero() || duration.isNegative()) {
            throw new IllegalStateException("Exact reserved metadata deadline expired");
        }
        return duration;
    }

    private static InputStream openBounded(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision revision, long offset, int length, Supplier<Duration> remaining,
            ScheduledExecutorService cancellation) throws IOException {
        var raw = accessor.openRevisionRange(location, revision, offset, length, positiveRemaining(remaining));
        // Only the original exact provider stream promises concurrent close
        // triggers and joins its sole terminal action. Do not invent this
        // guarantee for arbitrary InputStream implementations.
        if (!(raw instanceof ExactObjectReadStream body)) {
            raw.close();
            throw new IOException("Provider does not expose original cancellable exact read");
        }
        try {
            var timeout = cancellation.schedule(() -> {
                try {
                    body.close();
                } catch (IOException ignored) {
                    // ExactObjectReadStream retains this terminal failure; the
                    // synchronous close below joins and rethrows it, never success.
                }
            }, positiveRemaining(remaining).toNanos(), TimeUnit.NANOSECONDS);
            return new FilterInputStream(body) {
                @Override
                public void close() throws IOException {
                    timeout.cancel(false);
                    body.close();
                }
            };
        } catch (RuntimeException failure) {
            try {
                body.close();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /**
     * Reads back an already acknowledged reserved object, independently of latest. The caller owns
     * the durable original acknowledgement, verification lease and expected checksum comparison.
     * Verifies positive exact metadata even for an empty object, streams every bounded historical
     * window through one scratch buffer, and returns a digest only after all responses close.
     */
    public static String digestReservedRevision(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision revision, String expectedPath, long expectedSize) throws IOException {
        return digestReservedRevision(accessor, location, revision, expectedPath, expectedSize, () -> {});
    }

    /** Same original readback, with the calling domain's live owner/deadline checkpoint. */
    public static String digestReservedRevision(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision revision, String expectedPath, long expectedSize, Runnable checkpoint)
            throws IOException {
        if (expectedSize != revision.sizeBytes()) {
            throw new IOException("Reserved object receipt differs from its admitted size");
        }
        return digestReservedRevision(accessor, location, revision, expectedPath, MAX_RANGE_BYTES,
                ignored -> {}, checkpoint);
    }

    /**
     * Verifies the complete original revision using the caller's transport window and read budget.
     * Each nonempty window is charged exactly once before opening the provider response. A range
     * can be larger than a materialized buffer: only one 64 KiB scratch array is needed per scan.
     */
    public static String digestReservedRevision(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision revision, String expectedPath, long windowBytes,
            LongConsumer reserveRead, Runnable checkpoint) throws IOException {
        Objects.requireNonNull(reserveRead);
        if (windowBytes <= 0 || windowBytes > MAX_STREAMED_RANGE_BYTES) {
            throw new IllegalArgumentException("Invalid verification range window");
        }
        Objects.requireNonNull(expectedPath);
        Objects.requireNonNull(checkpoint);
        if (!expectedPath.equals(location.requireRevisionPath(accessor.storageType(), revision))) {
            throw new IOException("Reserved object receipt differs from its admitted identity");
        }
        checkpoint.run();
        var stat = accessor.statReservedRevision(location, revision);
        checkpoint.run();
        if (!matchesObservation(stat, expectedPath, revision)) {
            throw new IOException("Provider did not verify exact submission identity");
        }
        return streamRevisionTo(accessor, location, revision, windowBytes, OutputStream.nullOutputStream(),
                reserveRead, ignored -> {}, checkpoint::run);
    }

    /** Caller may keep an existing checked deadline/ownership failure without converting it to a runtime error. */
    @FunctionalInterface
    public interface StreamCheckpoint {
        void run() throws IOException;
    }

    /** Opens one already authorized exact response; provider owns version and framing verification. */
    @FunctionalInterface
    public interface RangeInput {
        InputStream open(long offset, long length) throws IOException;
    }

    /**
     * Streams an already admitted immutable source to its borrowed, synchronous private sink and
     * returns the complete SHA-256. The caller still owns original metadata selection, authority,
     * budgets, provider ownership and sink lifecycle; this method neither selects latest nor
     * flushes/closes the sink. Each response joins before another range is opened. A single
     * 64 KiB scratch buffer spans all transport windows; byte admissions occur before provider
     * entry and before each output write. Partial output must be discarded on failure.
     */
    public static String streamRevisionTo(ObjectStoreAccessor accessor, ObjectLocation location,
            ExactObjectRevision revision, long windowBytes, OutputStream sink,
            LongConsumer reserveRead, LongConsumer reserveOutput, StreamCheckpoint checkpoint) throws IOException {
        location.requireRevisionPath(accessor.storageType(), revision);
        return streamRangesTo(revision.sizeBytes(), windowBytes,
                (offset, length) -> accessor.openRevisionRange(location, revision, offset, length),
                sink, reserveRead, reserveOutput, checkpoint);
    }

    // Shared physical window reader for the exact-revision copy and owner-checked provider
    // reclamation. Both callers retain their own scope, initial observation and lifecycle.
    static String streamRangesTo(long expectedSize, long windowBytes, RangeInput reader, OutputStream sink,
            LongConsumer reserveRead, LongConsumer reserveOutput, StreamCheckpoint checkpoint) throws IOException {
        Objects.requireNonNull(reader);
        Objects.requireNonNull(sink);
        Objects.requireNonNull(reserveRead);
        Objects.requireNonNull(reserveOutput);
        Objects.requireNonNull(checkpoint);
        if (expectedSize < 0 || windowBytes <= 0 || windowBytes > MAX_STREAMED_RANGE_BYTES) {
            throw new IllegalArgumentException("Invalid exact object streaming range");
        }
        var digest = Sha256Digests.sha256();
        int bufferSize = (int) Math.min(BUFFER_BYTES, Math.min(expectedSize, windowBytes));
        byte[] buffer = new byte[bufferSize];
        for (long offset = 0; offset < expectedSize;) {
            long range = Math.min(windowBytes, expectedSize - offset);
            checkpoint.run();
            reserveRead.accept(range);
            checkpoint.run();
            try (var input = reader.open(offset, range)) {
                long remaining = range;
                while (remaining > 0) {
                    checkpoint.run();
                    int limit = (int) Math.min(remaining, buffer.length);
                    int count = input.read(buffer, 0, limit);
                    checkpoint.run();
                    if (count == 0) throw new IOException("Exact object range stream made no progress");
                    if (count < 0 || count > limit) throw new IOException("Incomplete exact object range");
                    digest.update(buffer, 0, count);
                    reserveOutput.accept(count);
                    sink.write(buffer, 0, count);
                    checkpoint.run();
                    remaining -= count;
                }
                checkpoint.run();
                if (input.read() != -1) throw new IOException("Exact object range exceeded its admitted size");
                checkpoint.run();
            }
            checkpoint.run();
            offset += range;
        }
        checkpoint.run();
        return HexFormat.of().formatHex(digest.digest());
    }

    private static boolean matchesObservation(FileStat stat, String path, ExactObjectRevision revision) {
        return path.equals(stat.path()) && stat.size() == revision.sizeBytes()
                && revision.versionId().equals(stat.immutableVersionId());
    }

    /** Pure validation before a caller may reserve bytes or enter the provider. */
    public static void requireRange(ExactObjectRevision revision, long offset, int length, ByteBuffer destination) {
        Objects.requireNonNull(revision);
        Objects.requireNonNull(destination);
        long size = revision.sizeBytes();
        if (offset < 0 || length <= 0 || length > MAX_RANGE_BYTES || offset > size
                || length > size - offset || destination.isReadOnly() || destination.remaining() < length) {
            throw new IllegalArgumentException("Exact object range exceeds its admitted revision or buffer");
        }
    }

    /**
     * Copies one already admitted and charged range in at most 64 KiB transport reads. Heap buffers
     * use their backing array directly; other buffers use bounded scratch. Closes the exact response
     * before returning the candidate position; the caller commits it only after its own final checkpoint.
     */
    public static int copy(ObjectStoreAccessor accessor, ObjectLocation location, ExactObjectRevision revision,
            long offset, int length, ByteBuffer destination, Runnable checkpoint) throws IOException {
        return copy(accessor, location, revision, offset, length, destination, checkpoint, null);
    }

    /** Reads only an already authorized range of the acknowledged version. Deadline covers body and close. */
    public static int copyBounded(ObjectStoreAccessor accessor, ObjectLocation location, ExactObjectRevision revision,
            long offset, int length, ByteBuffer destination, Supplier<Duration> remaining,
            ScheduledExecutorService cancellation, Runnable checkpoint) throws IOException {
        Objects.requireNonNull(remaining);
        Objects.requireNonNull(cancellation);
        location.requireRevisionPath(accessor.storageType(), revision);
        var copied = copyFrom(revision, offset, length, destination, checkpoint,
                () -> openBounded(accessor, location, revision, offset, length, remaining, cancellation));
        positiveRemaining(remaining);
        return copied;
    }

    /** Records the actual response close independently of a successful body or final checkpoint. */
    public static int copy(ObjectStoreAccessor accessor, ObjectLocation location, ExactObjectRevision revision,
            long offset, int length, ByteBuffer destination, Runnable checkpoint, ExactReadDrain drain)
            throws IOException {
        return copyFrom(revision, offset, length, destination, checkpoint,
                () -> drain == null ? accessor.openRevisionRange(location, revision, offset, length)
                        : drain.body(() -> accessor.openRevisionRange(location, revision, offset, length)));
    }

    private static int copyFrom(ExactObjectRevision revision, long offset, int length, ByteBuffer destination,
            Runnable checkpoint, ExactReadDrain.BodyOpen opener) throws IOException {
        requireRange(revision, offset, length, destination);
        Objects.requireNonNull(checkpoint);
        checkpoint.run();
        ByteBuffer target = destination.duplicate();
        boolean heapBacked = target.hasArray();
        byte[] buffer = heapBacked ? target.array() : new byte[Math.min(BUFFER_BYTES, length)];
        int remaining = length;
        try (var input = opener.open()) {
            while (remaining > 0) {
                checkpoint.run();
                int start = heapBacked ? target.arrayOffset() + target.position() : 0;
                int limit = Math.min(BUFFER_BYTES, remaining);
                int read = input.read(buffer, start, limit);
                if (read <= 0 || read > remaining) {
                    throw new IOException("Exact object range body is truncated or invalid");
                }
                if (heapBacked) {
                    target.position(target.position() + read);
                } else {
                    target.put(buffer, 0, read);
                }
                remaining -= read;
            }
            checkpoint.run();
            if (input.read() != -1) {
                throw new IOException("Exact object range body exceeds its admitted window");
            }
        }
        checkpoint.run();
        return target.position();
    }
}
