package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;

/** Independent official SDK oracle over the exact original Meta receipts and provider object versions. */
final class ProcessManagedIcebergOracle implements AutoCloseable {
    private static final long MAX_OBJECT_BYTES = 64L * 1024 * 1024;
    private final ProcessMetaAuthority.IcebergHead original;
    private final OriginalFiles files;
    private final Table table;

    static ProcessManagedIcebergOracle open(IndependentLocalProcesses processes, String name) throws Exception {
        String[] parts = name.split("[.]", -1);
        if (parts.length != 3 || java.util.Arrays.stream(parts).anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("Expected the original qualified managed table name");
        }
        var authority = processes.stageAuthority();
        var original = authority.meta().iceberg(authority.coordinator(), parts[0], parts[1], parts[2]);
        if (!original.deployment().equals(processes.sourceDeclaration(parts[0]).deployment())
                || original.snapshot() <= 0 || original.revision() <= 0 || original.members().isEmpty()
                || !Sha256Digests.isSha256Hex(original.digest())) {
            throw new IOException("Missing original published Iceberg source");
        }
        var opened = new ProcessManagedIcebergOracle(processes, original, name);
        var after = authority.meta().iceberg(authority.coordinator(), parts[0], parts[1], parts[2]);
        if (!original.equals(after)) {
            opened.close();
            throw new IOException("Original source changed during SDK oracle acquisition");
        }
        return opened;
    }

    private ProcessManagedIcebergOracle(IndependentLocalProcesses processes,
            ProcessMetaAuthority.IcebergHead original, String name) {
        this.original = original;
        this.files = new OriginalFiles(processes, original);
        try {
            var metadata = TableMetadataParser.read(files, original.metadata().uri());
            if (!metadata.uuid().equals(original.table().toString())
                    || !metadata.location().equals(original.root())
                    || !metadata.metadataFileLocation().equals(original.metadata().uri())
                    || metadata.currentSnapshot() == null
                    || metadata.currentSnapshot().snapshotId() != original.snapshot()) {
                throw new IllegalStateException("Original SDK table differs from accepted Meta snapshot");
            }
            this.table = new BaseTable(new StaticTableOperations(metadata, files), name);
        } catch (RuntimeException failure) {
            files.close();
            throw failure;
        }
    }

    Table table() { return table; }
    long snapshot() { return original.snapshot(); }
    String manifestSha256() {
        var path = table.currentSnapshot().manifestListLocation();
        return Sha256Digests.sha256Hex(files.read(path));
    }

    @Override public void close() { files.close(); }

    private static final class OriginalFiles implements FileIO {
        private final transient IndependentLocalProcesses processes;
        private final transient Map<String, ExactReceipt> receipts = new HashMap<>();
        private final transient Map<String, byte[]> cache = new HashMap<>();
        OriginalFiles(IndependentLocalProcesses processes, ProcessMetaAuthority.IcebergHead original) {
            this.processes = processes;
            for (var item : original.members()) {
                accept(original.root(), item);
            }
            accept(original.root(), original.metadata());
        }
        private void accept(String root, ExactReceipt item) {
            var rev = item.revision();
            if (rev.provider() != StorageType.S3 || rev.sizeBytes() <= 0 || rev.sizeBytes() > MAX_OBJECT_BYTES
                    || !StorageObjectScope.object("s3", root, item.uri()).equals(item.uri())
                    || !rev.matchesLocation(item.uri(), rev.sizeBytes()) || !Sha256Digests.isSha256Hex(item.sha256())) {
                throw new IllegalArgumentException("Foreign or unbounded original SDK object");
            }
            var prior = receipts.putIfAbsent(item.uri(), item);
            if (prior != null && !prior.equals(item)) {
                throw new IllegalArgumentException("Two different original receipts for an SDK object");
            }
        }
        byte[] read(String path) {
            return cache.computeIfAbsent(path, key -> {
                var receipt = receipts.get(key);
                if (receipt == null) throw new IllegalArgumentException("SDK requested outside its original exact object roster");
                try {
                    var bytes = processes.readMaterializationObject(key, receipt.revision(), receipt.sha256());
                    if (bytes.length != receipt.revision().sizeBytes()
                            || !Sha256Digests.sha256Hex(bytes).equals(receipt.sha256())) {
                        throw new IOException("Original SDK object differed from its receipt");
                    }
                    return bytes;
                } catch (IOException failure) { throw new UncheckedIOException(failure); }
            });
        }
        @Override public InputFile newInputFile(String path) { return new InMemoryInputFile(path, read(path)); }
        @Override public InputFile newInputFile(String path,long length) {
            var file = newInputFile(path);
            if (file.getLength() != length) throw new IllegalArgumentException("Changed original SDK object length");
            return file;
        }
        @Override public OutputFile newOutputFile(String path) { throw new UnsupportedOperationException("Read-only original SDK oracle"); }
        @Override public void deleteFile(String path) { throw new UnsupportedOperationException("Read-only original SDK oracle"); }
        @Override public void close() { cache.clear(); receipts.clear(); }
    }
}
