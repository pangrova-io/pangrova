package org.pangrova.connector.iceberg;

import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration.NativeReadMembers;

import java.io.IOException;
import java.io.NotSerializableException;
import java.io.ObjectOutputStream;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** A bounded SDK traversal selects exact original archive members on demand.
 * Metadata bytes are verified by the authority-owned provider callback; data
 * leaves expose only their exact immutable receipt to the planner. */
final class IcebergArchiveClosureFileIO implements IcebergOriginalFileIO {
    static final int MAX_MEMBERS = 512;
    private static final long MAX_DATA_BYTES = 128L * 1024 * 1024;
    private final transient String root;
    private final transient MetadataObject primary;
    private final transient NativeReadMembers original;
    private final transient Map<String, MetadataReceipt> receipts = new LinkedHashMap<>();
    private final transient Map<String, MetadataObject> metadata = new LinkedHashMap<>();
    private transient Set<String> dataUris = Set.of();
    private transient long remaining = org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES;

    IcebergArchiveClosureFileIO(String root, MetadataObject primary, NativeReadMembers original) {
        this.root = java.util.Objects.requireNonNull(root);
        this.primary = java.util.Objects.requireNonNull(primary);
        this.original = java.util.Objects.requireNonNull(original);
        if (original.memberCount() < 2 || original.memberCount() > MAX_MEMBERS
                || primary.receipt().revision().sizeBytes() > remaining) {
            throw new IllegalArgumentException("Original Iceberg closure exceeds its bounded scan scope");
        }
    }

    MetadataReceipt selected(String uri) {
        var known = receipts.get(uri);
        if (known != null) return known;
        if (receipts.size() >= original.memberCount()) {
            throw new IllegalArgumentException("Iceberg SDK requested more than its accepted native roster");
        }
        try {
            var member = java.util.Objects.requireNonNull(original.member(uri));
            var provider = StorageObjectScope.requireRemoteProvider(root);
            String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
            StorageObjectScope.object(scheme, root, uri);
            if (!member.uri().equals(uri) || member.revision().provider() != provider
                    || !member.revision().scopeSha256().equals(primary.receipt().revision().scopeSha256())
                    || uri.equals(primary.receipt().uri()) && !member.equals(primary.receipt())) {
                throw new IllegalArgumentException("Original archive receipt differs from the selected Iceberg member");
            }
            receipts.put(uri, member);
            return member;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    MetadataObject metadata(String uri) {
        var known = metadata.get(uri);
        if (known != null) return known;
        var receipt = selected(uri);
        var provider = StorageObjectScope.requireRemoteProvider(root);
        StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT), root + "/metadata", uri);
        if (receipt.revision().sizeBytes() <= 0 || receipt.revision().sizeBytes() > remaining) {
            throw new IllegalArgumentException("Original Iceberg metadata exceeds the bounded observation");
        }
        try {
            var body = uri.equals(primary.receipt().uri()) ? primary : original.metadata(receipt, remaining);
            if (!body.receipt().equals(receipt)) {
                throw new IOException("Original Iceberg metadata differs from its archive receipt");
            }
            remaining -= receipt.revision().sizeBytes();
            metadata.put(uri, body);
            return body;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    /** Mark the exact live data/delete leaves discovered by the original closure traversal. */
    void markData(Set<String> uris) {
        dataUris = Set.copyOf(Objects.requireNonNull(uris));
        for (var uri : dataUris) {
            if (!StorageObjectScope.object(StorageObjectScope.requireRemoteProvider(root).name()
                    .toLowerCase(java.util.Locale.ROOT), root, uri).equals(uri)) {
                throw new IllegalArgumentException("Archive data leaf is outside its selected table root");
            }
        }
    }

    private byte[] data(MetadataReceipt receipt) {
        if (!dataUris.contains(receipt.uri()) || !receipt.equals(selected(receipt.uri()))) {
            throw new IllegalArgumentException("Archive data leaf differs from its selected member");
        }
        long size = receipt.revision().sizeBytes();
        if (size <= 0 || size > MAX_DATA_BYTES) {
            throw new IllegalArgumentException("Original Iceberg data leaf exceeds its bounded read");
        }
        try {
            var body = original.data(receipt, size);
            if (body == null || body.length != size
                    || !org.pangrova.common.crypto.Sha256Digests.sha256Hex(body).equals(receipt.sha256())) {
                throw new IllegalArgumentException("Original archive data leaf differs from its exact receipt");
            }
            return body;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    void requireComplete() {
        if (receipts.size() != original.memberCount()) {
            throw new IllegalArgumentException("Original native archive and actual SDK snapshot closure differ");
        }
    }

    @Override public InputFile newInputFile(String uri) {
        var receipt = selected(uri);
        return new InputFile() {
            @Override public long getLength() { return receipt.revision().sizeBytes(); }
            @Override public String location() { return uri; }
            @Override public boolean exists() { return true; }
            @Override public SeekableInputStream newStream() {
                var body = dataUris.contains(uri) ? data(receipt) : metadata(uri).bytes();
                return new InMemoryInputFile(uri, body).newStream();
            }
        };
    }

    @Override public InputFile newInputFile(String uri, long size) {
        var file = newInputFile(uri);
        if (file.getLength() != size) throw new IllegalArgumentException("Different original Iceberg member size");
        return file;
    }

    @Override public OutputFile newOutputFile(String path) { throw new UnsupportedOperationException("Read-only archive"); }

    @Override public void deleteFile(String path) { throw new UnsupportedOperationException("Read-only archive"); }

    @java.io.Serial private void writeObject(ObjectOutputStream ignored) throws IOException {
        throw new NotSerializableException("Original Iceberg archive authority is local only");
    }
}
