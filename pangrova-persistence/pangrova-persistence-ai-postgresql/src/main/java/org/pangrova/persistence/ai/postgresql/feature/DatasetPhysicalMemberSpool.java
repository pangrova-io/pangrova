package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.generation.api.page.GenerationSplit;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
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
        var revision = verifier.require(member);
        long cost = DatasetPhysicalManifest.retainedBytes(revision, member.split());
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
            var segment = segments.isEmpty() ? null : segments.get(segments.size() - 1);
            if (segment == null || !segment.fits(cost, bytes)) {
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
            }
            segment.append(id, objectId, descriptor, cost, bytes);
            retainedBytes += cost;
            encodedBytes += bytes;
            members++;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot stage physical Dataset descriptor", failure);
        }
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
        private long retainedBytes;
        private long encodedBytes;
        private int members;

        private Segment(FileChannel channel) { this.channel = channel; }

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
            if (!fits(cost, bytes)) {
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
            if (channel.size() != encodedBytes) throw new IOException("Physical Dataset spool size differs");
        }

        void visit(Consumer<DatasetPhysicalManifest.Member> visitor) throws IOException {
            channel.position(0);
            for (int index = 0; index < members; index++) {
                String memberId = new String(readFrame(64), StandardCharsets.US_ASCII);
                String objectId = new String(readFrame(DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES),
                        StandardCharsets.UTF_8);
                visitor.accept(new DatasetPhysicalManifest.Member(memberId, GenerationSplit.of(objectId,
                        readFrame(DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES))));
            }
            if (channel.position() != channel.size()) {
                throw new IOException("Unexpected physical Dataset staging bytes");
            }
        }

        private void writeFrame(byte[] bytes) throws IOException {
            var length = ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length);
            length.flip();
            writeFully(length);
            writeFully(ByteBuffer.wrap(bytes));
        }

        private void writeFully(ByteBuffer buffer) throws IOException {
            while (buffer.hasRemaining()) channel.write(buffer);
        }

        private void readFully(ByteBuffer buffer) throws IOException {
            while (buffer.hasRemaining()) {
                if (channel.read(buffer) < 0) throw new IOException("Truncated physical Dataset staging frame");
            }
        }

        private byte[] readFrame(int maxBytes) throws IOException {
            var prefix = ByteBuffer.allocate(Integer.BYTES);
            readFully(prefix);
            prefix.flip();
            int length = prefix.getInt();
            if (length <= 0 || length > maxBytes) throw new IOException("Invalid physical Dataset staging frame");
            byte[] frame = new byte[length];
            readFully(ByteBuffer.wrap(frame));
            return frame;
        }
    }
}
