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
import java.util.Objects;
import java.util.concurrent.Semaphore;
import java.util.function.Consumer;

/**
 * Bounded transient local metadata only. Connector enumeration never holds a JDBC connection.
 * This private qualification staging is neither a Dataset publication nor a durable object.
 */
final class DatasetPhysicalMemberSpool implements AutoCloseable {
    // Bound concurrently staged local data per Coordinator process independently of metadata pool size.
    private static final Semaphore SLOTS = new Semaphore(2);
    private static final int BUFFER_BYTES = 8192;
    private final FileChannel channel;
    private long retainedBytes;
    private long encodedBytes;
    private int members;
    private boolean captured;
    private boolean failed;
    private boolean closed;

    private DatasetPhysicalMemberSpool(FileChannel channel) {
        this.channel = channel;
    }

    static DatasetPhysicalMemberSpool open() {
        if (!SLOTS.tryAcquire()) {
            throw new IllegalStateException("Physical Dataset metadata staging capacity exhausted; retry later");
        }
        try {
            // A unique restrictive temporary file, automatically released on close. Its path is
            // never persisted or reopened: only this handle can supply the bounded replay.
            var path = Files.createTempFile("pangrova-dataset-members-", ".tmp");
            try {
                return new DatasetPhysicalMemberSpool(FileChannel.open(path,
                        StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.DELETE_ON_CLOSE));
            } catch (IOException | RuntimeException | Error failure) {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        } catch (IOException failure) {
            SLOTS.release();
            throw new UncheckedIOException("Cannot open physical Dataset metadata staging", failure);
        } catch (RuntimeException | Error failure) {
            SLOTS.release();
            throw failure;
        }
    }

    void capture(DatasetPhysicalManifest.Members source, DatasetPhysicalManifest.MemberVerifier verifier) {
        if (captured || closed || members != 0) throw new IllegalStateException("Physical Dataset spool already used");
        Objects.requireNonNull(source);
        Objects.requireNonNull(verifier);
        // The wrapper is deliberately not closed here; the same owned channel supplies replay.
        var writer = new DataOutputStream(new BufferedOutputStream(Channels.newOutputStream(channel), BUFFER_BYTES));
        source.visit(member -> {
            if (failed) throw new IllegalStateException("Physical Dataset spool is aborted");
            try {
                append(writer, verifier, member);
            } catch (RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        });
        if (failed) throw new IllegalStateException("Physical Dataset spool is aborted");
        try {
            writer.flush();
            if (channel.size() != encodedBytes) throw new IllegalStateException("Physical Dataset spool size differs");
            captured = true;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot finish physical Dataset metadata staging", failure);
        }
    }

    private void append(DataOutputStream writer, DatasetPhysicalManifest.MemberVerifier verifier,
            DatasetPhysicalManifest.Member member) {
        var revision = verifier.require(member);
        long cost = DatasetPhysicalManifest.retainedBytes(revision, member.split());
        byte[] id = member.memberId().getBytes(StandardCharsets.US_ASCII);
        byte[] objectId = member.split().dataObjectId().getBytes(StandardCharsets.UTF_8);
        byte[] descriptor = member.split().canonicalSplitBytes();
        long bytes = 3L * Integer.BYTES + id.length + objectId.length + descriptor.length;
        if (members >= DatasetPhysicalManifest.MAX_MEMBERS
                || objectId.length > DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES
                || descriptor.length > DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES
                || cost > DatasetPhysicalManifest.MAX_PAGE_BYTES
                || cost > DatasetPhysicalManifest.MAX_PLAN_BYTES - retainedBytes
                || bytes > DatasetPhysicalManifest.MAX_PLAN_BYTES - encodedBytes) {
            throw new IllegalStateException("Physical Dataset member staging exceeds its configured budget");
        }
        try {
            writeFrame(writer, id);
            writeFrame(writer, objectId);
            writeFrame(writer, descriptor);
            retainedBytes += cost;
            encodedBytes += bytes;
            members++;
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot stage physical Dataset descriptor", failure);
        }
    }

    private static void writeFrame(DataOutputStream writer, byte[] bytes) throws IOException {
        writer.writeInt(bytes.length);
        writer.write(bytes);
    }

    private static byte[] readFrame(DataInputStream reader, int maxBytes) throws IOException {
        int length = reader.readInt();
        if (length <= 0 || length > maxBytes) throw new IOException("Invalid physical Dataset staging frame");
        byte[] frame = new byte[length];
        reader.readFully(frame);
        return frame;
    }

    void visit(Consumer<DatasetPhysicalManifest.Member> visitor) {
        if (!captured || closed) throw new IllegalStateException("Physical Dataset spool is unavailable");
        try {
            channel.position(0);
            var reader = new DataInputStream(new BufferedInputStream(Channels.newInputStream(channel), BUFFER_BYTES));
            for (int index = 0; index < members; index++) {
                String memberId = new String(readFrame(reader, 64), StandardCharsets.US_ASCII);
                String objectId = new String(readFrame(reader, DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES),
                        StandardCharsets.UTF_8);
                visitor.accept(new DatasetPhysicalManifest.Member(memberId, GenerationSplit.of(objectId,
                        readFrame(reader, DatasetPhysicalManifest.MAX_DESCRIPTOR_BYTES))));
            }
            if (reader.read() != -1) throw new IOException("Unexpected physical Dataset staging bytes");
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot replay exact physical Dataset staging", failure);
        }
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        try {
            channel.close();
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot release physical Dataset staging", failure);
        } finally {
            SLOTS.release();
        }
    }
}
