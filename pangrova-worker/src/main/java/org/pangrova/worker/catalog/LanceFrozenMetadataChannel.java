package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin.RemappedIndex;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority.Output;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.util.Objects;

/** Borrowed random-access view of one already frozen SDK metadata output. */
final class LanceFrozenMetadataChannel implements SeekableByteChannel {
    private static final int CHUNK_BYTES = 64 * 1024;
    private final CatalogLanceFinalizationOwner.FrozenReader reader;
    private final int index;
    private final long length;
    private byte[] window;
    private long position;
    private boolean open = true;

    LanceFrozenMetadataChannel(CatalogLanceFinalizationOwner.FrozenReader reader, int index, long length) {
        this(reader, index, length, 2, LanceCompactionAuthority.MAX_FINAL_METADATA_BYTES);
    }

    /** A Native index ordinal is valid only for that exact frozen member after the metadata pair. */
    static LanceFrozenMetadataChannel indexed(CatalogLanceFinalizationOwner.FrozenReader reader,
            int ordinal, Output output, RemappedIndex roster) {
        int end = 2 + roster.members().size();
        if (ordinal < 2 || ordinal >= end || !roster.members().get(ordinal - 2).equals(output)) {
            throw new IllegalArgumentException("Lance index ordinal differs from the frozen remap");
        }
        return new LanceFrozenMetadataChannel(reader, ordinal, output.bytes(), end,
                LanceScalarIndexProposal.MAX_INDEX_BYTES);
    }

    private LanceFrozenMetadataChannel(CatalogLanceFinalizationOwner.FrozenReader reader, int index, long length,
            int files, long byteLimit) {
        if (index < 0 || index >= files || length <= 0 || length > byteLimit) {
            throw new IllegalArgumentException("Invalid original frozen Lance metadata member");
        }
        this.reader = Objects.requireNonNull(reader);
        this.index = index;
        this.length = length;
    }

    @Override
    public int read(ByteBuffer output) throws IOException {
        requireOpen();
        if (!output.hasRemaining()) return 0;
        if (position >= length) return -1;
        int count = (int) Math.min(Math.min(length - position, output.remaining()), CHUNK_BYTES);
        if (window == null || window.length != count) window = new byte[count];
        reader.read(index, position, window);
        output.put(window);
        position += count;
        return count;
    }

    @Override public int write(ByteBuffer source) { throw new NonWritableChannelException(); }
    @Override public SeekableByteChannel truncate(long bytes) { throw new NonWritableChannelException(); }

    @Override
    public long position() throws IOException {
        requireOpen();
        return position;
    }

    @Override
    public SeekableByteChannel position(long next) throws IOException {
        requireOpen();
        if (next < 0 || next > length) throw new IllegalArgumentException("Invalid original Lance metadata position");
        position = next;
        return this;
    }

    @Override
    public long size() throws IOException {
        requireOpen();
        return length;
    }

    @Override public boolean isOpen() { return open; }
    @Override
    public void close() {
        open = false;
        window = null;
    }

    private void requireOpen() throws ClosedChannelException {
        if (!open) throw new ClosedChannelException();
    }
}
