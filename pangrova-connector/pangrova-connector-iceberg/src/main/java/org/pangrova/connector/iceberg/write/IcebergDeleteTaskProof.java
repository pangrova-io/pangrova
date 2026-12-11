package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Official SDK task descriptors omit sequence metadata from ScanTaskParser JSON; preserve it beside the wire. */
@Internal
public record IcebergDeleteTaskProof(FileIdentity data, Set<FileIdentity> deletes) {
    public IcebergDeleteTaskProof {
        Objects.requireNonNull(data);
        deletes = Set.copyOf(deletes);
    }

    /** Exact logical file descriptor plus the original manifest-assigned sequences. */
    public record FileIdentity(String uri, FileContent content, int spec, Long offset, Long length,
            long dataSequence, long fileSequence, String descriptorSha256) {
        public FileIdentity {
            Objects.requireNonNull(uri);
            Objects.requireNonNull(content);
            if (dataSequence < 0 || fileSequence < 0) {
                throw new IllegalArgumentException("Original Iceberg sequence is unavailable");
            }
            Sha256Digests.requireSha256(descriptorSha256, "Iceberg original file descriptor");
        }
    }

    static int wireBytes(FileScanTask task) {
        return Math.addExact(Integer.BYTES, Math.multiplyExact(2 * Long.BYTES, Math.addExact(1,
                task.deletes().size())));
    }

    static void write(DataOutputStream output, FileScanTask task) throws IOException {
        writeFile(output, task.file());
        output.writeInt(task.deletes().size());
        for (var delete : task.deletes()) writeFile(output, delete);
    }

    private static void writeFile(DataOutputStream output, ContentFile<?> file) throws IOException {
        output.writeLong(requiredSequence(file.dataSequenceNumber()));
        output.writeLong(requiredSequence(file.fileSequenceNumber()));
    }

    static IcebergDeleteTaskProof decode(DataInputStream input, FileScanTask task) throws IOException {
        var data = readFile(input, task.file(), task.spec());
        int count = input.readInt();
        if (count != task.deletes().size()) {
            throw new IOException("Iceberg original delete sequence census differs from SDK task");
        }
        var deletes = new ArrayList<FileIdentity>(count);
        for (var delete : task.deletes()) deletes.add(readFile(input, delete, task.spec()));
        return new IcebergDeleteTaskProof(data, distinct(deletes));
    }

    static IcebergDeleteTaskProof fromOriginal(FileScanTask task) {
        return new IcebergDeleteTaskProof(original(task.file(), task.spec()), distinct(task.deletes().stream()
                .map(delete -> original(delete, task.spec())).toList()));
    }

    static FileIdentity original(ContentFile<?> file, PartitionSpec spec) {
        return identity(file, spec, requiredSequence(file.dataSequenceNumber()),
                requiredSequence(file.fileSequenceNumber()));
    }

    private static FileIdentity readFile(DataInputStream input, ContentFile<?> file, PartitionSpec spec)
            throws IOException {
        return identity(file, spec, input.readLong(), input.readLong());
    }

    private static FileIdentity identity(ContentFile<?> file, PartitionSpec spec, long data, long sequence) {
        ContentFile<?> core = switch (file.content()) {
            case DATA -> ((DataFile) file).copyWithoutStats();
            case POSITION_DELETES, EQUALITY_DELETES -> ((DeleteFile) file).copyWithoutStats();
            default -> throw new IllegalArgumentException("Original Iceberg task descriptor is not a content file");
        };
        String digest = Sha256Digests.sha256Hex(ContentFileParser.toJson(core, spec));
        var delete = file instanceof DeleteFile value ? value : null;
        return new FileIdentity(file.location(), file.content(), file.specId(),
                delete == null ? null : delete.contentOffset(), delete == null ? null : delete.contentSizeInBytes(),
                data, sequence, digest);
    }

    private static Set<FileIdentity> distinct(List<FileIdentity> files) {
        var result = new HashSet<>(files);
        if (result.size() != files.size()) {
            throw new IllegalArgumentException("Iceberg original task repeats its attached delete descriptor");
        }
        return Set.copyOf(result);
    }

    private static long requiredSequence(Long value) {
        if (value == null || value < 0) {
            throw new IllegalArgumentException("Original Iceberg manifest sequence is required");
        }
        return value;
    }
}
