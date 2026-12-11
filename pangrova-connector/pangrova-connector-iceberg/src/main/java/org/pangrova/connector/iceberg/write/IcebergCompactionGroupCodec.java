package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.ScanTaskParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.compaction.CompactionPlan;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;

/**
 * Bounded metadata-only representation of one plain Iceberg SDK compaction input.
 * Shared execution transports an immutable reference and digest, not SDK objects.
 * The original trusted host must prove its membership and exact accepted SDK source
 * before encoding; a wire digest never creates catalog or physical authority.
 */
@Internal
public final class IcebergCompactionGroupCodec {
    private static final int WIRE_VERSION = 1;
    private static final int SORTED_WIRE_VERSION = 2;

    private static final int SHA256_BYTES = 32;
    private static final int MAX_TASK_BYTES = 1024 * 1024;
    static final int MAX_WIRE_BYTES = 8 * 1024 * 1024;
    static final int HEADER_BYTES = Integer.BYTES + Long.BYTES + Integer.BYTES;

    private IcebergCompactionGroupCodec() {}

    /** Pure ordinary wire recognition before opening any SDK or source authority. */
    public static boolean isOrdinaryReference(CompactionPlan.Group group) {
        return isReference(group, WIRE_VERSION, HEADER_BYTES);
    }

    /** Pure sorted wire recognition; the original SDK metadata still verifies the exact sort order. */
    public static boolean isSortedReference(CompactionPlan.Group group) {
        return isReference(group, SORTED_WIRE_VERSION, HEADER_BYTES + SHA256_BYTES);
    }

    private static boolean isReference(CompactionPlan.Group group, int version, int headerBytes) {
        byte[] wire;
        try {
            wire = Base64.getDecoder().decode(group.inputReference());
        } catch (IllegalArgumentException malformed) {
            // A group reference is bounded text that the plan record never proves to be Base64, so an
            // undecodable reference is simply another format's group rather than a recognition failure.
            return false;
        }
        return wire.length > headerBytes && wire.length <= MAX_WIRE_BYTES
                && ByteBuffer.wrap(wire).getInt() == version
                && Sha256Digests.equalSha256(group.inputInventorySha256(), Sha256Digests.sha256Hex(wire));
    }

    /** Original encoded metadata and content SHA, detached from caller buffers. */
    public record Encoded(byte[] bytes, String sha256) {
        public Encoded {
            bytes = bytes.clone();
        }

        @Override
        public byte[] bytes() {
            return bytes.clone();
        }
    }

    /**
     * Encode actual host-selected SDK tasks in canonical URI order. Size bounds
     * cover the framed wire; independently bound input metadata before SDK serialization.
     * @param table verified immutable source
     * @param sourceSnapshot original exact snapshot
     * @param tasks admitted plain full-file tasks
     * @param limits admitted group bounds
     * @return canonical framed SDK metadata and its digest
     * @throws IOException encoding or metadata footprint failure
     */
    public static Encoded encode(Table table, long sourceSnapshot, List<FileScanTask> tasks,
            IcebergCompactionDataStage.Limits limits) throws IOException {
        return encode(table, sourceSnapshot, tasks, limits, IcebergCompactionOrder.UNSORTED);
    }

    static int headerBytes(IcebergCompactionOrder order) {
        return HEADER_BYTES + (order.sorted() ? SHA256_BYTES : 0);
    }

    static Encoded encode(Table table, long sourceSnapshot, List<FileScanTask> tasks,
            IcebergCompactionDataStage.Limits limits, IcebergCompactionOrder order) throws IOException {
        return encode(table, sourceSnapshot, tasks, limits, order, false);
    }

    /** Distinct format-private wire; the original plain and sorted authorities do not recognize it. */
    static Encoded encodeDeleteAware(Table table, long sourceSnapshot, List<FileScanTask> tasks,
            IcebergCompactionDataStage.Limits limits) throws IOException {
        return encode(table, sourceSnapshot, tasks, limits, IcebergCompactionOrder.UNSORTED, true);
    }

    private static Encoded encode(Table table, long sourceSnapshot, List<FileScanTask> tasks,
            IcebergCompactionDataStage.Limits limits, IcebergCompactionOrder order, boolean deleteAware)
            throws IOException {
        order.requireTable(table);
        verifyInput(table, sourceSnapshot, tasks, limits, deleteAware);
        var identity = SourceSchema.from(table);
        var sorted = tasks.stream().sorted(Comparator.comparing(task -> task.file().location(),
                Utf8Order::compareUnsigned)).toList();
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(version(order, deleteAware));
            out.writeLong(sourceSnapshot);
            if (order.sorted()) out.write(order.digest());
            out.writeInt(sorted.size());
            for (var task : sorted) {
                identity.requireTask(task);
                byte[] sdk = ScanTaskParser.toJson(task).getBytes(StandardCharsets.UTF_8);
                int sequences = deleteAware ? IcebergDeleteTaskProof.wireBytes(task) : 0;
                if (sdk.length > MAX_TASK_BYTES
                        || (long) sdk.length + sequences > MAX_WIRE_BYTES - bytes.size() - Integer.BYTES) {
                    throw new IOException("Iceberg compaction task metadata exceeds its immutable wire budget");
                }
                out.writeInt(sdk.length);
                out.write(sdk);
                if (deleteAware) IcebergDeleteTaskProof.write(out, task);
            }
        }
        byte[] wire = bytes.toByteArray();
        return new Encoded(wire, Sha256Digests.sha256Hex(wire));
    }

    /**
     * Restore the exact bounded SDK task metadata from the trusted immutable reference.
     * Physical object revisions and complete input membership are independently admitted.
     * @param table verified immutable source
     * @param sourceSnapshot original exact snapshot
     * @param wire bytes from the host's admitted reference
     * @param expectedSha256 independently bound original wire digest
     * @param limits admitted group bounds
     * @return detached full-file SDK tasks in canonical URI order
     * @throws IOException metadata decoding or group scope failure
     */
    public static List<FileScanTask> decode(Table table, long sourceSnapshot, byte[] wire,
            String expectedSha256, IcebergCompactionDataStage.Limits limits) throws IOException {
        return decode(table, sourceSnapshot, wire, expectedSha256, limits, IcebergCompactionOrder.UNSORTED);
    }

    static List<FileScanTask> decode(Table table, long sourceSnapshot, byte[] wire, String expectedSha256,
            IcebergCompactionDataStage.Limits limits, IcebergCompactionOrder order) throws IOException {
        return decode(table, sourceSnapshot, wire, expectedSha256, limits, order, false).tasks();
    }

    /** Reopens the exact official SDK task descriptors, including attached delete files. */
    static List<FileScanTask> decodeDeleteAware(Table table, long sourceSnapshot, byte[] wire, String expectedSha256,
            IcebergCompactionDataStage.Limits limits) throws IOException {
        return decodeDeleteAwareInput(table, sourceSnapshot, wire, expectedSha256, limits).tasks();
    }

    record Decoded(List<FileScanTask> tasks, List<IcebergDeleteTaskProof> proofs) {
        Decoded {
            tasks = List.copyOf(tasks);
            proofs = List.copyOf(proofs);
        }
    }

    static Decoded decodeDeleteAwareInput(Table table, long sourceSnapshot, byte[] wire, String expectedSha256,
            IcebergCompactionDataStage.Limits limits) throws IOException {
        return decode(table, sourceSnapshot, wire, expectedSha256, limits, IcebergCompactionOrder.UNSORTED, true);
    }

    private static Decoded decode(Table table, long sourceSnapshot, byte[] wire, String expectedSha256,
            IcebergCompactionDataStage.Limits limits, IcebergCompactionOrder order, boolean deleteAware)
            throws IOException {
        order.requireTable(table);
        if (wire.length <= headerBytes(order) || wire.length > MAX_WIRE_BYTES
                || !Sha256Digests.equalSha256(expectedSha256, Sha256Digests.sha256Hex(wire))) {
            throw new IOException("Iceberg compaction group differs from its original immutable metadata");
        }
        var identity = SourceSchema.from(table);
        try (var in = new DataInputStream(new ByteArrayInputStream(wire))) {
            requireHeader(in, sourceSnapshot, order, deleteAware);
            int count = in.readInt();
            if (count <= 0 || count > limits.maxInputFiles() || count > in.available() / (Integer.BYTES + 1)) {
                throw new IOException("Iceberg compaction group metadata has an invalid file count");
            }
            var tasks = new ArrayList<FileScanTask>(count);
            var proofs = new ArrayList<IcebergDeleteTaskProof>();
            String previous = null;
            for (int i = 0; i < count; i++) {
                var task = readTask(in);
                identity.requireTask(task);
                if (deleteAware) proofs.add(IcebergDeleteTaskProof.decode(in, task));
                String path = task.file().location();
                if (previous != null && Utf8Order.compareUnsigned(previous, path) >= 0) {
                    throw new IOException("Iceberg compaction tasks differ from their original URI order");
                }
                previous = path;
                tasks.add(task);
            }
            if (in.available() != 0) throw new IOException("Iceberg compaction group has extra metadata");
            verifyInput(table, sourceSnapshot, tasks, limits, deleteAware);
            return new Decoded(tasks, proofs);
        }
    }

    private static int version(IcebergCompactionOrder order, boolean deleteAware) {
        if (deleteAware) {
            if (order.sorted()) throw new IllegalArgumentException("Delete-aware sorting is not qualified");
            return org.pangrova.protocol.catalog.IcebergCompactionAdmission.DELETE_AWARE_GROUP_WIRE_VERSION;
        }
        return order.sorted() ? SORTED_WIRE_VERSION : WIRE_VERSION;
    }

    private static void verifyInput(Table table, long sourceSnapshot, List<FileScanTask> tasks,
            IcebergCompactionDataStage.Limits limits, boolean deleteAware) {
        if (deleteAware) {
            IcebergCompactionDeleteInputs.verify(table, sourceSnapshot, tasks, limits);
        } else {
            IcebergCompactionDataStage.verifyPlainInput(table, sourceSnapshot, tasks, limits);
        }
    }

    private static void requireHeader(DataInputStream in, long sourceSnapshot, IcebergCompactionOrder order,
            boolean deleteAware) throws IOException {
        int version = version(order, deleteAware);
        if (in.readInt() != version || in.readLong() != sourceSnapshot) {
            throw new IOException("Iceberg compaction metadata differs from its original snapshot");
        }
        if (order.sorted() && !java.security.MessageDigest.isEqual(in.readNBytes(SHA256_BYTES), order.digest())) {
            throw new IOException("Iceberg compaction group differs from its original sort order");
        }
    }

    private static FileScanTask readTask(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length <= 0 || length > MAX_TASK_BYTES || length > in.available()) {
            throw new IOException("Iceberg compaction SDK task wire exceeds its admitted length");
        }
        var bytes = in.readNBytes(length);
        try {
            var task = ScanTaskParser.fromJson(new String(bytes, StandardCharsets.UTF_8), true);
            return task;
        } catch (RuntimeException failure) {
            throw new IOException("Cannot decode the original Iceberg SDK task metadata", failure);
        }
    }

    /** Number of framed bytes for a task; callers defer objects outside the codec's fixed wire budget. */
    static int framedTaskBytes(FileScanTask task) {
        byte[] wire = orderedTaskWire(task);
        return wire == null ? -1 : Integer.BYTES + wire.length;
    }

    /** Bound one actual SDK metadata descriptor before local ordered spooling. */
    static byte[] orderedTaskWire(FileScanTask task) {
        byte[] wire = ScanTaskParser.toJson(task).getBytes(StandardCharsets.UTF_8);
        return wire.length <= MAX_TASK_BYTES ? wire : null;
    }

    record SourceSchema(String schema, String spec) {
        static SourceSchema from(Table table) {
            return new SourceSchema(SchemaParser.toJson(table.schema()), PartitionSpecParser.toJson(table.spec()));
        }

        boolean matches(FileScanTask task) {
            return schema.equals(SchemaParser.toJson(task.schema()))
                    && spec.equals(PartitionSpecParser.toJson(task.spec()));
        }

        void requireTask(FileScanTask task) throws IOException {
            if (!matches(task)) {
                throw new IOException("Iceberg compaction task differs from its verified source schema or spec");
            }
        }
    }
}
