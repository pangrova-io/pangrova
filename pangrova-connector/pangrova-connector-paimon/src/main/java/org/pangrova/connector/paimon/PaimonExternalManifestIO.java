package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReader;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;

import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/** Only the exact SDK-requested manifest names in the verified read roster can be opened. */
final class PaimonExternalManifestIO implements FileIO {
    private static final long serialVersionUID = 1L;
    private final transient MetadataReader reader;
    private final transient Map<String, MetadataReceipt> receipts;

    PaimonExternalManifestIO(List<MetadataReceipt> manifests, MetadataReader reader) {
        this.reader = Objects.requireNonNull(reader);
        receipts = manifests.stream().collect(Collectors.toUnmodifiableMap(MetadataReceipt::uri, r -> r));
    }

    @Serial private void writeObject(ObjectOutputStream out) throws IOException {
        throw new NotSerializableException("External Paimon metadata is confined to its original query");
    }

    @Serial
    private void readObject(ObjectInputStream ignored) throws InvalidObjectException {
        throw new InvalidObjectException("External Paimon metadata requires its original query authority");
    }

    @Serial
    private void readObjectNoData() throws InvalidObjectException {
        throw new InvalidObjectException("External Paimon metadata requires its original query authority");
    }

    private MetadataReceipt receipt(Path path) throws IOException {
        var member = receipts.get(path.toString());
        if (member == null) throw new IOException("Paimon requested an unregistered manifest");
        return member;
    }

    @Override public SeekableInputStream newInputStream(Path path) throws IOException {
        var expected = receipt(path);
        var body = reader.read(expected.uri(), expected.revision().sizeBytes());
        if (!expected.equals(body.receipt())) throw new IOException("Paimon manifest revision changed");
        return new Input(body.bytes());
    }

    private static final class Input extends SeekableInputStream {
        private final byte[] bytes;
        private int position;

        Input(byte[] bytes) { this.bytes = bytes; }

        @Override public void seek(long offset) throws IOException {
            if (offset < 0 || offset > bytes.length) throw new IOException("Outside the exact Paimon manifest");
            position = (int) offset;
        }

        @Override public long getPos() { return position; }

        @Override public void close() { position = bytes.length; }

        @Override public int read() {
            return position == bytes.length ? -1 : Byte.toUnsignedInt(bytes[position++]);
        }

        @Override public int read(byte[] target, int offset, int length) {
            Objects.checkFromIndexSize(offset, length, target.length);
            if (length == 0) return 0;
            if (position == bytes.length) return -1;
            int count = Math.min(length, bytes.length - position);
            System.arraycopy(bytes, position, target, offset, count);
            position += count;
            return count;
        }
    }

    @Override public FileStatus getFileStatus(Path path) throws IOException {
        return new Status(path, receipt(path).revision().sizeBytes());
    }

    private record Status(Path getPath, long getLen) implements FileStatus {
        @Override public boolean isDir() { return false; }
        @Override public long getModificationTime() { return -1; }
    }

    @Override public boolean exists(Path path) { return receipts.containsKey(path.toString()); }
    @Override public boolean isObjectStore() { return true; }
    @Override public void close() {}
    @Override public FileStatus[] listStatus(Path path) { throw rejected(); }
    @Override public void configure(CatalogContext context) { throw rejected(); }
    @Override public PositionOutputStream newOutputStream(Path path, boolean overwrite) { throw rejected(); }
    @Override public boolean delete(Path path, boolean recursive) { throw rejected(); }
    @Override public boolean mkdirs(Path path) { throw rejected(); }
    @Override public boolean rename(Path source, Path target) { throw rejected(); }

    private static UnsupportedOperationException rejected() {
        return new UnsupportedOperationException("External Paimon reads cannot discover or modify provider keys");
    }
}
