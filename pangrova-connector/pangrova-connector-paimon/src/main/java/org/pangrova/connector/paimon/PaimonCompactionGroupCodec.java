package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Metadata-only wire of one actual admitted plain Paimon SDK group. The original
 * plan must independently authenticate exact physical membership and source.
 * The official manifest serializer retains the SDK layout and file metadata;
 * this wire never creates a commit message, reserves an output or confers
 * physical permission.
 */
final class PaimonCompactionGroupCodec {
    private static final int WIRE_VERSION = 1;
    private static final int DYNAMIC_HASH_WIRE_VERSION =
            org.pangrova.protocol.catalog.PaimonDynamicHashCompactionReference.WIRE_VERSION;
    private static final int MAX_FILE_BYTES = 1024 * 1024;
    private static final int MAX_WIRE_BYTES = 8 * 1024 * 1024;
    private static final int HEADER_BYTES = 2 * Integer.BYTES + 2 * Long.BYTES;

    private PaimonCompactionGroupCodec() {}

    record Encoded(byte[] bytes, String sha256) {
        Encoded {
            bytes = bytes.clone();
        }

        @Override public byte[] bytes() { return bytes.clone(); }
    }

    record Inputs(BinaryRow partition, int bucket, int totalBuckets, List<DataFileMeta> files) {
        Inputs {
            partition = partition.copy();
            files = List.copyOf(files);
        }

        @Override public BinaryRow partition() { return partition.copy(); }
    }

    static Encoded encode(FileStoreTable table, Snapshot parent, List<PaimonManifestClosure.DataFile> expected,
            BinaryRow partition, List<DataFileMeta> files) throws IOException {
        return encode(table, parent, expected, partition, 0, -1, files);
    }

    static Encoded encode(FileStoreTable table, Snapshot parent, List<PaimonManifestClosure.DataFile> expected,
            BinaryRow partition, int bucket, int totalBuckets, List<DataFileMeta> files) throws IOException {
        PaimonCompactionStageMessage.requireOriginalInputs(table, parent, expected, partition, bucket, totalBuckets,
                files);
        return encodeWire(parent, partition, bucket, totalBuckets, files);
    }

    /** The same V2 bounded SDK wire, derived only from one original complete fixed-key bucket. */
    static Encoded encodeFixedPrimaryKey(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.FixedPrimaryKeySelection original, int bucket, Runnable checkpoint)
            throws IOException {
        original.requireOriginal(table, parent);
        int totalBuckets = table.coreOptions().bucket();
        if (!PaimonFixedPrimaryKeyCompaction.supports(table) || bucket < 0 || bucket >= totalBuckets) {
            throw new IOException("Fixed primary-key group differs from its original stable bucket");
        }
        var input = original.completeBucket(bucket);
        if (input.size() < 2
                || input.size() > PaimonCompactionStageMessage.MAX_FILES) {
            throw new IOException("Fixed primary-key bucket exceeds its original wire bound");
        }
        for (var file : input) {
            checkpoint.run();
            PaimonFixedPrimaryKeyCompaction.descriptor(table, BinaryRow.EMPTY_ROW, bucket, totalBuckets, file);
        }
        var result = encodeWire(parent, BinaryRow.EMPTY_ROW, bucket, totalBuckets, input);
        checkpoint.run();
        return result;
    }

    static Inputs decodeFixedPrimaryKey(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.FixedPrimaryKeySelection original, byte[] wire, String digest, Runnable checkpoint)
            throws IOException {
        var decoded = decodeMetadata(parent, wire, digest);
        var expected = encodeFixedPrimaryKey(table, parent, original, decoded.bucket(), checkpoint);
        if (!Arrays.equals(expected.bytes(), wire)) {
            throw new IOException("Fixed primary-key group differs from its original canonical complete bucket");
        }
        return decoded;
    }

    /** Separate private dynamic wire. Its parent UUID supplements the unchanged ordinary and fixed-key wire. */
    static Encoded encodeDynamicHash(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection original, int bucket, int maxFiles, long maxBytes,
            Runnable checkpoint) throws IOException {
        var group = PaimonDynamicHashBucketGroups.requireGroup(
                table, parent, original, bucket, maxFiles, maxBytes, checkpoint);
        var encoded = encodeDynamicHash(parent, group);
        checkpoint.run();
        return encoded;
    }

    /** For a group already checked against the original indexed inventory. */
    static Encoded encodeDynamicHash(Snapshot parent, PaimonCompactionInputGroup group) throws IOException {
        return encodeWire(parent, group.partition(), group.bucket(), group.totalBuckets(), group.files(), true);
    }

    /** Metadata-only role discriminator. Full canonical decode and authority checks still apply on reopen. */
    static boolean isDynamicHashReference(String reference) {
        return org.pangrova.protocol.catalog.PaimonDynamicHashCompactionReference.recognizes(reference);
    }

    static Inputs decodeDynamicHash(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection original, byte[] wire, String digest,
            int maxFiles, long maxBytes, Runnable checkpoint) throws IOException {
        checkpoint.run();
        var decoded = decodeMetadata(parent, wire, digest, true);
        var expected = encodeDynamicHash(table, parent, original, decoded.bucket(), maxFiles, maxBytes, checkpoint);
        if (!Arrays.equals(expected.bytes(), wire)) {
            throw new IOException("Dynamic Paimon group differs from its original canonical complete bucket");
        }
        return decoded;
    }

    private static Encoded encodeWire(Snapshot parent, BinaryRow partition, int bucket, int totalBuckets,
            List<DataFileMeta> files) throws IOException {
        return encodeWire(parent, partition, bucket, totalBuckets, files, false);
    }

    private static Encoded encodeWire(Snapshot parent, BinaryRow partition, int bucket, int totalBuckets,
            List<DataFileMeta> files, boolean dynamicHash) throws IOException {
        // Preserve the original official planner's order. The SDK starts the
        // rewritten sequence from the first file's minSequenceNumber and
        // consumes the input list in that order; URI ordering belongs only
        // to the separate physical membership inventory.
        var input = List.copyOf(files);
        var serializer = new ManifestEntrySerializer();
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(dynamicHash ? DYNAMIC_HASH_WIRE_VERSION : WIRE_VERSION);
            out.writeLong(parent.id());
            out.writeLong(parent.schemaId());
            if (dynamicHash) out.writeUTF(parent.uuid());
            out.writeInt(input.size());
            for (var file : input) {
                // Validate and bound actual SDK metadata before handing it to
                // this codec. The serializer itself materializes one descriptor.
                byte[] sdk = serializedFile(serializer, partition, bucket, totalBuckets, file);
                if (sdk.length > MAX_WIRE_BYTES - bytes.size() - Integer.BYTES) {
                    throw new IOException("Paimon compaction metadata exceeds its immutable wire budget");
                }
                out.writeInt(sdk.length);
                out.write(sdk);
            }
        }
        byte[] wire = bytes.toByteArray();
        return new Encoded(wire, Sha256Digests.sha256Hex(wire));
    }

    static int fileWireBytes(ManifestEntrySerializer serializer, BinaryRow partition, int bucket, int totalBuckets,
            DataFileMeta file) throws IOException {
        return Integer.BYTES + serializedFile(serializer, partition, bucket, totalBuckets, file).length;
    }

    static long referenceBytes(int fileWireBytes) {
        return 4 * ((HEADER_BYTES + (long) fileWireBytes + 2) / 3);
    }

    private static byte[] serializedFile(ManifestEntrySerializer serializer, BinaryRow partition, int bucket,
            int totalBuckets, DataFileMeta file) throws IOException {
        var sdk = serializer.serializeToBytes(
                ManifestEntry.create(FileKind.ADD, partition, bucket, totalBuckets, file));
        if (sdk.length <= 0 || sdk.length > MAX_FILE_BYTES) {
            throw new IOException("Paimon compaction metadata exceeds its immutable wire budget");
        }
        return sdk;
    }

    static Inputs decode(FileStoreTable table, Snapshot parent, List<PaimonManifestClosure.DataFile> expected,
            byte[] wire, String expectedSha256) throws IOException {
        var decoded = decodeMetadata(parent, wire, expectedSha256);
        PaimonCompactionStageMessage.requireOriginalInputs(
                table, parent, expected, decoded.partition(), decoded.bucket(), decoded.totalBuckets(),
                decoded.files());
        return decoded;
    }

    // Decode the admitted wire once. The caller still establishes original input membership
    // before opening a stage; this method confers no storage or publication authority.
    static Inputs decodeMetadata(Snapshot parent, byte[] wire, String expectedSha256) throws IOException {
        return decodeMetadata(parent, wire, expectedSha256, false);
    }

    private static Inputs decodeMetadata(Snapshot parent, byte[] wire, String expectedSha256,
            boolean dynamicHash) throws IOException {
        if (wire.length <= HEADER_BYTES || wire.length > MAX_WIRE_BYTES
                || !Sha256Digests.equalSha256(expectedSha256, Sha256Digests.sha256Hex(wire))) {
            throw new IOException("Paimon compaction group differs from its original immutable metadata");
        }
        try (var in = new DataInputStream(new ByteArrayInputStream(wire))) {
            int version = dynamicHash ? DYNAMIC_HASH_WIRE_VERSION : WIRE_VERSION;
            if (in.readInt() != version || in.readLong() != parent.id() || in.readLong() != parent.schemaId()
                    || (dynamicHash && !parent.uuid().equals(in.readUTF()))) {
                throw new IOException("Paimon compaction metadata differs from its original snapshot and schema");
            }
            int count = in.readInt();
            if (count <= 0 || count > PaimonCompactionStageMessage.MAX_FILES
                    || count > in.available() / (Integer.BYTES + 1)) {
                throw new IOException("Paimon compaction metadata differs from its original group count");
            }
            var decoded = readInputs(in, count, dynamicHash);
            if (in.available() != 0) throw new IOException("Paimon compaction group has extra metadata");
            return decoded;
        }
    }

    private static Inputs readInputs(DataInputStream in, int count, boolean dynamicHash) throws IOException {
        var serializer = new ManifestEntrySerializer();
        var files = new ArrayList<DataFileMeta>(count);
        BinaryRow partition = null;
        int bucket = 0;
        int totalBuckets = -1;
        for (int i = 0; i < count; i++) {
            var entry = readFile(in, serializer);
            boolean valid = dynamicHash
                    ? entry.bucket() >= 0 && entry.totalBuckets() == -1 && BinaryRow.EMPTY_ROW.equals(entry.partition())
                    : validLayout(entry.bucket(), entry.totalBuckets());
            if (entry.kind() != FileKind.ADD || !valid
                    || (partition != null && (!partition.equals(entry.partition()) || bucket != entry.bucket()
                            || totalBuckets != entry.totalBuckets()))) {
                throw new IOException("Paimon compaction group differs from its original plain layout");
            }
            if (partition == null) {
                partition = entry.partition().copy();
                bucket = entry.bucket();
                totalBuckets = entry.totalBuckets();
            }
            files.add(entry.file());
        }
        return new Inputs(java.util.Objects.requireNonNull(partition), bucket, totalBuckets, files);
    }

    private static boolean validLayout(int bucket, int totalBuckets) {
        return totalBuckets == -1 ? bucket == 0 : totalBuckets > 0 && bucket >= 0 && bucket < totalBuckets;
    }

    private static ManifestEntry readFile(DataInputStream in, ManifestEntrySerializer serializer) throws IOException {
        int length = in.readInt();
        if (length <= 0 || length > MAX_FILE_BYTES || length > in.available()) {
            throw new IOException("Paimon compaction SDK file wire exceeds its admitted length");
        }
        try {
            return serializer.deserializeFromBytes(in.readNBytes(length));
        } catch (RuntimeException failure) {
            throw new IOException("Cannot decode original Paimon SDK file metadata", failure);
        }
    }
}
