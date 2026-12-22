package org.pangrova.connector.iceberg;

import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.FrozenRangeReader;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

import java.io.EOFException;
import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Exact SDK planning ranges from a live host lease; no list, write, latest fallback or credentials. */
final class IcebergExternalPlanningFileIO implements FileIO {
    @Serial private static final long serialVersionUID = 1L;
    private static final int WINDOW_BYTES = 64 * 1024;
    private final transient java.util.Map<String, MetadataReceipt> members;
    private final transient FrozenRangeReader reader;

    IcebergExternalPlanningFileIO(ExternalIcebergReadSnapshot frozen, FrozenRangeReader reader) {
        this.reader = Objects.requireNonNull(reader);
        this.members = frozen.members().stream().collect(Collectors.toUnmodifiableMap(
                MetadataReceipt::uri, Function.identity()));
    }

    ExactReceipt receipt(String uri) {
        var member = members.get(uri);
        return member == null ? null : new ExactReceipt(uri, member.revision(), member.sha256());
    }

    void requireRevision(String uri, ExactObjectRevision revision) {
        var member = members.get(uri);
        if (member == null || !revision.equals(member.revision())) {
            throw new IllegalArgumentException("External Iceberg object differs from the exact frozen receipt");
        }
    }

    @Override
    public InputFile newInputFile(String path) {
        var member = members.get(path);
        if (member == null) throw new IllegalArgumentException("Iceberg object absent from its original roster");
        return new InputFile() {
            @Override public long getLength() { return member.revision().sizeBytes(); }
            @Override public String location() { return path; }
            @Override public boolean exists() { return true; }
            @Override public SeekableInputStream newStream() { return new RangeStream(member); }
        };
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        var file = newInputFile(path);
        if (file.getLength() != length) throw new IllegalArgumentException("External Iceberg object length changed");
        return file;
    }

    @Override public OutputFile newOutputFile(String path) {
        throw new UnsupportedOperationException("External Iceberg planning is read-only");
    }

    @Override public void deleteFile(String path) {
        throw new UnsupportedOperationException("External Iceberg planning is read-only");
    }

    private final class RangeStream extends SeekableInputStream {
        private final MetadataReceipt member;
        private long position;
        private long start;
        private byte[] window = new byte[0];
        private boolean closed;

        private RangeStream(MetadataReceipt member) { this.member = member; }

        private void requireOpen() throws IOException {
            if (closed) throw new IOException("External Iceberg stream is closed");
        }

        @Override public long getPos() throws IOException {
            requireOpen();
            return position;
        }

        @Override public void seek(long next) throws IOException {
            requireOpen();
            if (next < 0 || next > member.revision().sizeBytes()) throw new EOFException("Seek outside exact file");
            position = next;
        }

        @Override public int read() throws IOException {
            var single = new byte[1];
            return read(single, 0, 1) < 0 ? -1 : Byte.toUnsignedInt(single[0]);
        }

        @Override public int read(byte[] bytes, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            requireOpen();
            if (length == 0) return 0;
            long remaining = member.revision().sizeBytes() - position;
            if (remaining == 0) return -1;
            if (position < start || position - start >= window.length) {
                int take = (int) Math.min(remaining, WINDOW_BYTES);
                var next = reader.read(member, position, take);
                if (next.length != take) throw new EOFException("Truncated external Iceberg range");
                window = next;
                start = position;
            }
            int from = (int) (position - start);
            int count = Math.min(length, window.length - from);
            System.arraycopy(window, from, bytes, offset, count);
            position += count;
            return count;
        }

        @Override public void close() {
            closed = true;
            window = new byte[0];
        }
    }

    @Serial private void writeObject(ObjectOutputStream ignored) throws IOException {
        throw new NotSerializableException("External Iceberg planning authority is local only");
    }

    @Serial private void readObject(ObjectInputStream ignored) throws IOException {
        throw new InvalidObjectException("External Iceberg planning authority is local only");
    }
}
