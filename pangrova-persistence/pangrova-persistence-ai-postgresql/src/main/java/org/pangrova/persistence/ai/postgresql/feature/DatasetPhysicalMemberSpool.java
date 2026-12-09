package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.generation.api.page.GenerationSplit;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;

/**
 * Bounded transient local metadata only. Connector enumeration never holds a JDBC connection.
 * Independent local replay segments keep the original per-segment bound. A larger durable root
 * has an aggregate byte/member limit and no unbounded list of descriptors or file handles.
 */
final class DatasetPhysicalMemberSpool implements AutoCloseable {
    // Two independently bounded roots: at most 2 GiB encoded temporary storage per Coordinator process.
    private static final Semaphore SLOTS = new Semaphore(2);
    // A closed segment is full by member count, retained bytes, or encoded bytes. There
    // are at most five count-full, sixteen near-full segments for each byte bound, and a tail.
    private static final int MAX_SEGMENTS = 40;
    // Only the active segment owns a write buffer; a replay owns one read buffer.
    private static final int IO_BUFFER_BYTES = 64 * 1024;
    private final List<Segment> segments = new ArrayList<>();
    private long retainedBytes;
    private long encodedBytes;
    private int members;
    private boolean started;
    private boolean captured;
    private boolean failed;
    private boolean closed;

    private DatasetPhysicalMemberSpool() {}

    static DatasetPhysicalMemberSpool open() {
        if (!SLOTS.tryAcquire()) {
            throw new IllegalStateException("Physical Dataset metadata staging capacity exhausted; retry later");
        }
        try {
            return new DatasetPhysicalMemberSpool();
        } catch (RuntimeException | Error failure) {
            SLOTS.release();
            throw failure;
        }
    }

    void capture(DatasetPhysicalManifest.Members source, DatasetPhysicalManifest.MemberVerifier verifier) {
        if (started || closed) throw new IllegalStateException("Physical Dataset spool already used");
        Objects.requireNonNull(source);
        Objects.requireNonNull(verifier);
        started = true;
        source.visit(member -> {
            if (failed) throw new IllegalStateException("Physical Dataset spool is aborted");
            try {
                append(verifier, member);
            } catch (RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        });
        if (failed) throw new IllegalStateException("Physical Dataset spool is aborted");
        try {
            for (var segment : segments) segment.verifySize();
            captured = true;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot finish physical Dataset metadata staging", failure);
        }
    }

    private void append(DatasetPhysicalManifest.MemberVerifier verifier, DatasetPhysicalManifest.Member member) {
        var locator = verifier.require(member);
        long cost = locator.retainedBytes(member.split());
        byte[] id = member.memberId().getBytes(StandardCharsets.US_ASCII);
        byte[] objectId = member.split().dataObjectId().getBytes(StandardCharsets.UTF_8);
        byte[] descriptor = member.split().canonicalSplitBytes();
        long bytes = 3L * Integer.BYTES + id.length + objectId.length + descriptor.length;
        if (members >= DatasetPhysicalManifest.MAX_ROOT_MEMBERS
                || objectId.length > DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES
                || descriptor.length > DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES
                || cost <= 0 || cost > DatasetPhysicalManifest.MAX_PAGE_BYTES
                || cost > DatasetPhysicalManifest.MAX_ROOT_BYTES - retainedBytes
                || bytes > DatasetPhysicalManifest.MAX_ROOT_BYTES - encodedBytes) {
            throw new IllegalStateException("Physical Dataset member staging exceeds its configured root budget");
        }
        try {
            writableSegment(cost, bytes).append(id, objectId, descriptor, cost, bytes);
            retainedBytes += cost;
            encodedBytes += bytes;
            members++;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot stage physical Dataset descriptor", failure);
        }
    }

    private Segment writableSegment(long cost, long bytes) throws IOException {
        var segment = segments.isEmpty() ? null : segments.get(segments.size() - 1);
        if (segment != null && segment.fits(cost, bytes)) return segment;
        if (segment != null) segment.verifySize();
        if (segments.size() == MAX_SEGMENTS) {
            throw new IllegalStateException("Physical Dataset staging segment capacity exhausted");
        }
        segment = Segment.open();
        try {
            segments.add(segment);
        } catch (RuntimeException | Error failure) {
            try {
                segment.channel.close();
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        return segment;
    }

    /** Number of local bounded replay segments; no payload inventory or handle escapes. */
    int segmentCount() { return segments.size(); }

    void visit(Consumer<DatasetPhysicalManifest.Member> visitor) {
        if (!captured || closed) throw new IllegalStateException("Physical Dataset spool is unavailable");
        try {
            for (var segment : segments) segment.visit(visitor);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot replay exact physical Dataset staging", failure);
        }
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        IOException failure = null;
        try {
            for (var segment : segments) {
                try {
                    segment.channel.close();
                } catch (IOException cleanup) {
                    if (failure == null) failure = cleanup;
                    else failure.addSuppressed(cleanup);
                }
            }
            if (failure != null) throw new UncheckedIOException("Cannot release physical Dataset staging", failure);
        } finally {
            SLOTS.release();
        }
    }

    private static final class Segment {
        private final FileChannel channel;
        private DataOutputStream output;
        private long retainedBytes;
        private long encodedBytes;
        private int members;

        private Segment(FileChannel channel) {
            this.channel = channel;
            output = new DataOutputStream(new BufferedOutputStream(Channels.newOutputStream(channel),
                    IO_BUFFER_BYTES));
        }

        static Segment open() throws IOException {
            // The generated private path is never persisted or reopened by this process.
            var path = Files.createTempFile("pangrova-dataset-members-", ".tmp");
            try {
                return new Segment(FileChannel.open(path,
                        StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.DELETE_ON_CLOSE));
            } catch (IOException | RuntimeException | Error failure) {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        boolean fits(long cost, long bytes) {
            return members < DatasetPhysicalManifest.MAX_MEMBERS
                    && cost <= DatasetPhysicalManifest.MAX_PLAN_BYTES - retainedBytes
                    && bytes <= DatasetPhysicalManifest.MAX_PLAN_BYTES - encodedBytes;
        }

        void append(byte[] id, byte[] objectId, byte[] descriptor, long cost, long bytes) throws IOException {
            if (output == null || !fits(cost, bytes)) {
                throw new IllegalStateException("Physical Dataset staging segment exceeds its bound");
            }
            writeFrame(id);
            writeFrame(objectId);
            writeFrame(descriptor);
            retainedBytes += cost;
            encodedBytes += bytes;
            members++;
        }

        void verifySize() throws IOException {
            if (output != null) {
                // Seal the exact byte sequence and release this segment's buffer.
                // Closing the wrapper here would also close the retained channel.
                output.flush();
                output = null;
            }
            if (channel.size() != encodedBytes) throw new IOException("Physical Dataset spool size differs");
        }

        void visit(Consumer<DatasetPhysicalManifest.Member> visitor) throws IOException {
            channel.position(0);
            // Keep ownership with the segment: each replay gets an independent
            // bounded reader, and closing the spool closes the actual channel.
            var input = new DataInputStream(new BufferedInputStream(Channels.newInputStream(channel),
                    IO_BUFFER_BYTES));
            for (int index = 0; index < members; index++) {
                String memberId = new String(readFrame(input, 64), StandardCharsets.US_ASCII);
                String objectId = new String(readFrame(input, DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES),
                        StandardCharsets.UTF_8);
                visitor.accept(new DatasetPhysicalManifest.Member(memberId, GenerationSplit.of(objectId,
                        readFrame(input, DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES))));
            }
            // Buffered reads may have consumed trailing data from the channel
            // already, so prove EOF on the wrapper as well as the physical extent.
            if (input.read() != -1 || channel.position() != channel.size()) {
                throw new IOException("Unexpected physical Dataset staging bytes");
            }
        }

        private void writeFrame(byte[] bytes) throws IOException {
            output.writeInt(bytes.length);
            output.write(bytes);
        }

        private byte[] readFrame(DataInputStream input, int maxBytes) throws IOException {
            int length = input.readInt();
            if (length <= 0 || length > maxBytes) throw new IOException("Invalid physical Dataset staging frame");
            byte[] frame = new byte[length];
            input.readFully(frame);
            return frame;
        }
    }
}
