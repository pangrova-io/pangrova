package org.pangrova.connector.iceberg;

import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReader;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.Selection;

import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.io.UncheckedIOException;
import java.util.Map;

/** Iceberg SDK view over the host's already verified exact inventory. It cannot discover or mutate objects. */
final class IcebergExternalClosureFileIO implements IcebergOriginalFileIO {
    @Serial
    private static final long serialVersionUID = 1L;

    private final transient Selection selection;
    private final transient Map<String, MetadataReceipt> roster;
    private final transient MetadataReader reader;

    IcebergExternalClosureFileIO(Selection selection, Map<String, MetadataReceipt> roster, MetadataReader reader) {
        this.selection = selection;
        this.roster = roster;
        this.reader = reader;
    }

    @Override
    public InputFile newInputFile(String path) {
        var receipt = roster.get(path);
        if (receipt == null || !path.equals(receipt.uri())) {
            throw new IllegalArgumentException("Iceberg object is absent from the verified external roster");
        }
        return new InputFile() {
            @Override public long getLength() { return receipt.revision().sizeBytes(); }
            @Override public String location() { return path; }
            @Override public boolean exists() { return true; }

            @Override public SeekableInputStream newStream() {
                try {
                    var metadata = selection.read(reader, path, getLength());
                    if (!receipt.equals(metadata.receipt())) {
                        throw new IOException("Iceberg metadata differs from its original verified receipt");
                    }
                    return new InMemoryInputFile(path, metadata.bytes()).newStream();
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }
        };
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        var file = newInputFile(path);
        if (file.getLength() != length) {
            throw new IllegalArgumentException("Iceberg received a different original external object length");
        }
        return file;
    }

    @Override public OutputFile newOutputFile(String path) {
        throw new UnsupportedOperationException("External Iceberg closure is read-only");
    }

    @Override public void deleteFile(String path) {
        throw new UnsupportedOperationException("External Iceberg closure is read-only");
    }

    @Serial
    private void writeObject(ObjectOutputStream ignored) throws IOException {
        throw new NotSerializableException("External Iceberg transport authority is local only");
    }

    @Serial
    private void readObject(ObjectInputStream ignored) throws IOException {
        throw new InvalidObjectException("External Iceberg transport authority is local only");
    }
}
