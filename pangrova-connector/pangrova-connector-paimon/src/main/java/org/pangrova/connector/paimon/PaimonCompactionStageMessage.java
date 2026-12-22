package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Private ordinary append-only COMPACT Worker-message proof. Matches actual SDK
 * before/after files in one exact original layout, with SDK-aligned sidecars.
 * It neither reserves a physical output nor turns the message into a publication.
 */
final class PaimonCompactionStageMessage {
    private static final int MIN_FILES = 2;
    static final int MAX_FILES = 1024;

    private PaimonCompactionStageMessage() {}

    record Encoded(byte[] wire, String digest, List<PaimonManifestClosure.DataFile> removed,
            List<PaimonManifestClosure.DataFile> produced,
            java.util.Optional<PaimonMowCompactionEffects.Verified> mow) {
        Encoded(byte[] wire, String digest, List<PaimonManifestClosure.DataFile> removed,
                List<PaimonManifestClosure.DataFile> produced) {
            this(wire, digest, removed, produced, java.util.Optional.empty());
        }

        Encoded {
            wire = wire.clone();
            removed = List.copyOf(removed);
            produced = List.copyOf(produced);
            java.util.Objects.requireNonNull(mow);
        }

        @Override public byte[] wire() { return wire.clone(); }

        FileEffect effect() { return new FileEffect(removed, produced); }
    }

    /** Detached original descriptors remain independent of subsequent mutable SDK commit state. */
    record FileEffect(List<PaimonManifestClosure.DataFile> removed,
            List<PaimonManifestClosure.DataFile> produced) {
        FileEffect {
            removed = List.copyOf(removed);
            produced = List.copyOf(produced);
        }
    }

    /** The original canonical wire is checked once; only its measured length and SDK message remain. */
    record Verified(CommitMessage message, int wireBytes, String digest, FileEffect effect,
            java.util.Optional<PaimonMowCompactionEffects.Verified> mow) {
        Verified(CommitMessage message, int wireBytes, String digest, FileEffect effect) {
            this(message, wireBytes, digest, effect, java.util.Optional.empty());
        }
    }

    static Encoded encode(FileStoreTable table, Snapshot parent, List<PaimonManifestClosure.DataFile> expected,
            CommitMessage message) throws IOException {
        var verified = inspect(table, parent, expected, message);
        byte[] wire = PaimonCommitMessageCodec.encode(message);
        return new Encoded(wire, Sha256Digests.sha256Hex(wire), verified.removed(), verified.produced());
    }

    /** Private fixed-key effect: physical inputs/outputs and actual SDK logical merge proof are distinct. */
    static Encoded encodeFixedPrimaryKey(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.FixedPrimaryKeySelection selected, int bucket, CommitMessage message,
            IOManager spill, long maxRowBytes, Runnable checkpoint) throws IOException {
        var verified = PaimonFixedPrimaryKeyCompaction.verify(table, parent, BinaryRow.EMPTY_ROW, bucket,
                selected, message, spill, maxRowBytes, checkpoint);
        var effect = fixedPrimaryKeyEffect(table, bucket, verified.effects(), checkpoint);
        byte[] wire = PaimonCommitMessageCodec.encode(message);
        return new Encoded(wire, Sha256Digests.sha256Hex(wire), effect.removed(), effect.produced());
    }

    /** Private dynamic-hash SDK effect with the complete original bucket and logical row proof. */
    static Encoded encodeDynamicHash(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection selected, PaimonCompactionGroupCodec.Inputs group,
            CommitMessage message, IOManager spill, long maxRowBytes, Runnable checkpoint) throws IOException {
        PaimonDynamicHashCompactionEffects.verify(table, parent, selected, group, message, spill,
                maxRowBytes, checkpoint);
        var effect = dynamicHashEffect(table, group.bucket(), (CommitMessageImpl) message, checkpoint);
        byte[] wire = PaimonCommitMessageCodec.encode(message);
        return new Encoded(wire, Sha256Digests.sha256Hex(wire), effect.removed(), effect.produced());
    }

    static Verified decodeDynamicHash(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection selected, PaimonCompactionGroupCodec.Inputs group, byte[] wire,
            Runnable checkpoint) throws IOException {
        var message = PaimonCommitMessageCodec.decode(wire);
        PaimonDynamicHashCompactionEffects.inspect(table, parent, selected, group, message, checkpoint);
        if (!Arrays.equals(wire, PaimonCommitMessageCodec.encode(message))) {
            throw new IOException("Dynamic Paimon compact receipt differs from its canonical SDK wire");
        }
        return new Verified(message, wire.length, Sha256Digests.sha256Hex(wire),
                dynamicHashEffect(table, group.bucket(), (CommitMessageImpl) message, checkpoint));
    }

    private static FileEffect dynamicHashEffect(FileStoreTable table, int bucket, CommitMessageImpl message,
            Runnable checkpoint) {
        var removed = new ArrayList<PaimonManifestClosure.DataFile>();
        var produced = new ArrayList<PaimonManifestClosure.DataFile>();
        for (var file : message.compactIncrement().compactBefore()) {
            checkpoint.run();
            removed.add(PaimonCompactionMaintenance.buildDataFile(table, BinaryRow.EMPTY_ROW, bucket, -1, file));
        }
        for (var file : message.compactIncrement().compactAfter()) {
            checkpoint.run();
            produced.add(PaimonCompactionMaintenance.buildDataFile(table, BinaryRow.EMPTY_ROW, bucket, -1, file));
        }
        return new FileEffect(removed, produced);
    }

    /** Actual official MOW effects distinguish surviving originals, new data and the independent DV index. */
    static Encoded encodeMow(FileStoreTable table, Snapshot parent, PaimonMowCompactionEffects.Group group,
            CommitMessage message, IOManager spill, long maxRowBytes, Runnable checkpoint) throws IOException {
        var verified = PaimonMowCompactionEffects.verify(table, parent, group, message, spill,
                maxRowBytes, checkpoint);
        var effect = verified.effect();
        int total = table.coreOptions().bucket();
        int bucket = group.bucket();
        var removed = effect.removed().stream().map(file -> PaimonCompactionMaintenance.buildDataFile(
                table, BinaryRow.EMPTY_ROW, bucket, total, file)).toList();
        var reused = effect.reused().stream().map(DataFileMeta::fileName).collect(java.util.stream.Collectors.toSet());
        var produced = effect.added().stream().filter(file -> !reused.contains(file.fileName()))
                .map(file -> PaimonCompactionMaintenance.buildDataFile(table, BinaryRow.EMPTY_ROW, bucket, total, file))
                .toList();
        byte[] wire = PaimonCommitMessageCodec.encode(message);
        return new Encoded(wire, Sha256Digests.sha256Hex(wire), removed, produced,
                java.util.Optional.of(verified));
    }

    /** Original receipt message structure only; the executed stage and exact output receipts remain separate. */
    static Verified decodeFixedPrimaryKey(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.FixedPrimaryKeySelection selected, int bucket, byte[] wire, Runnable checkpoint)
            throws IOException {
        var message = PaimonCommitMessageCodec.decode(wire);
        var inspected = PaimonFixedPrimaryKeyCompaction.inspectEffects(
                table, parent, BinaryRow.EMPTY_ROW, bucket, selected, message, checkpoint);
        if (!Arrays.equals(wire, PaimonCommitMessageCodec.encode(message))) {
            throw new IOException("Fixed primary-key compact message differs from its canonical SDK wire");
        }
        return new Verified(message, wire.length, Sha256Digests.sha256Hex(wire),
                fixedPrimaryKeyEffect(table, bucket, inspected, checkpoint));
    }

    static Verified decodeMow(FileStoreTable table, Snapshot parent, PaimonMowCompactionEffects.Group group,
            PaimonMowStageReceipt.Decoded receipt, Runnable active) throws IOException {
        byte[] wire = receipt.wire();
        var message = PaimonCommitMessageCodec.decode(wire);
        if (!Arrays.equals(wire, PaimonCommitMessageCodec.encode(message))) {
            throw new IOException("MOW compact message differs from its canonical SDK wire");
        }
        var inspected = PaimonMowCompactionEffects.inspect(table, parent, group, message, active);
        int total = table.coreOptions().bucket();
        int bucket = group.bucket();
        var removed = inspected.removed().stream().map(file -> PaimonCompactionMaintenance.buildDataFile(
                table, BinaryRow.EMPTY_ROW, bucket, total, file)).toList();
        var reused = inspected.reused().stream().map(DataFileMeta::fileName)
                .collect(java.util.stream.Collectors.toSet());
        var produced = inspected.added().stream().filter(file -> !reused.contains(file.fileName()))
                .map(file -> PaimonCompactionMaintenance.buildDataFile(table, BinaryRow.EMPTY_ROW, bucket, total, file))
                .toList();
        return new Verified(message, wire.length, Sha256Digests.sha256Hex(wire), new FileEffect(removed, produced),
                java.util.Optional.of(new PaimonMowCompactionEffects.Verified(inspected, receipt.logicalRows())));
    }

    private static FileEffect fixedPrimaryKeyEffect(FileStoreTable table, int bucket,
            PaimonFixedPrimaryKeyCompaction.Effects inspected, Runnable checkpoint) {
        int total = table.coreOptions().bucket();
        var removed = new ArrayList<PaimonManifestClosure.DataFile>();
        var produced = new ArrayList<PaimonManifestClosure.DataFile>();
        for (var file : inspected.before()) {
            checkpoint.run();
            removed.add(PaimonCompactionMaintenance.buildDataFile(table, BinaryRow.EMPTY_ROW, bucket, total, file));
        }
        for (var file : inspected.after()) {
            checkpoint.run();
            produced.add(PaimonCompactionMaintenance.buildDataFile(table, BinaryRow.EMPTY_ROW, bucket, total, file));
        }
        return new FileEffect(removed, produced);
    }

    /** Revalidates the original Worker receipt and returns the same verified SDK message to its owner. */
    static Verified decode(FileStoreTable table, Snapshot parent, List<PaimonManifestClosure.DataFile> expected,
            byte[] wire) throws IOException {
        var decoded = PaimonCommitMessageCodec.decode(wire);
        var verified = inspect(table, parent, expected, decoded);
        if (!Arrays.equals(wire, PaimonCommitMessageCodec.encode(decoded))) {
            throw new IOException("Paimon compact message differs from its canonical SDK wire");
        }
        return new Verified(decoded, wire.length, Sha256Digests.sha256Hex(wire), verified);
    }

    /** Verifies the planned SDK input descriptors before opening any compaction writer. */
    static void requireOriginalInputs(FileStoreTable table, Snapshot parent,
            List<PaimonManifestClosure.DataFile> expected, BinaryRow partition, int bucket, int totalBuckets,
            List<DataFileMeta> files) throws IOException {
        inspectInputs(table, parent, expected, partition, bucket, totalBuckets, files);
    }

    private record Original(List<PaimonManifestClosure.DataFile> files, Set<String> objects,
            long rows, DataFilePathFactory layout) {}

    private static Original inspectInputs(FileStoreTable table, Snapshot parent,
            List<PaimonManifestClosure.DataFile> expected, BinaryRow partition, int bucket, Integer totalBuckets,
            List<DataFileMeta> inputs) throws IOException {
        requirePlainParent(table, parent);
        // SDK AppendCompactTask requires more than one input without deletion vectors.
        if (expected.size() < MIN_FILES || expected.size() > MAX_FILES || inputs.size() != expected.size()) {
            throw new IOException("Unsupported original Paimon compact group size");
        }
        var remaining = originalGroup(table, expected, partition, bucket, totalBuckets);
        var removed = new ArrayList<PaimonManifestClosure.DataFile>();
        var originalObjects = new HashSet<String>();
        long inputRows = 0;
        long inputPathBytes = 0;
        var layout = table.store().pathFactory().createDataFilePathFactory(partition, bucket);
        if (layout.isExternalPath()) throw new IOException("Paimon compaction does not own an external file layout");
        for (var file : inputs) {
            var actual = descriptor(table, parent, partition, bucket, totalBuckets, layout, file);
            if (!actual.equals(remaining.remove(actual.uri()))) {
                throw new IOException("Paimon compact before file differs from its original admitted descriptor");
            }
            inputPathBytes = addObjects(actual, originalObjects, inputPathBytes);
            inputRows = Math.addExact(inputRows, actual.rows());
            removed.add(actual);
        }
        if (!remaining.isEmpty()) {
            throw new IOException("Paimon compaction inputs do not cover their exact original group");
        }
        return new Original(List.copyOf(removed), Set.copyOf(originalObjects), inputRows, layout);
    }

    private static void requirePlainParent(FileStoreTable table, Snapshot parent) throws IOException {
        if (parent.version() != 3 || (parent.commitKind() != Snapshot.CommitKind.APPEND
                && parent.commitKind() != Snapshot.CommitKind.COMPACT)
                || parent.schemaId() != table.schema().id() || !table.primaryKeys().isEmpty()
                || !PaimonManifestClosure.ordinaryStorage(table.coreOptions())
                || !PaimonManifestClosure.ordinarySchema(table.rowType())
                || !PaimonManifestClosure.ordinaryCompaction(table.coreOptions())) {
            throw new IOException("Unsupported original Paimon compact parent");
        }
    }

    private static HashMap<String, PaimonManifestClosure.DataFile> originalGroup(FileStoreTable table,
            List<PaimonManifestClosure.DataFile> expected, BinaryRow partition, int bucket, Integer totalBuckets)
            throws IOException {
        var sample = expected.get(0);
        var selectedPartition = sample.partition();
        if (!ordinaryLayout(table, sample.bucket(), sample.totalBuckets())
                || !partition.equals(selectedPartition) || bucket != sample.bucket()
                || !Objects.equals(totalBuckets, sample.totalBuckets())) {
            throw new IOException("Paimon compact group differs from its original physical layout");
        }
        var remaining = new HashMap<String, PaimonManifestClosure.DataFile>();
        for (var file : expected) {
            if (!file.partition().equals(selectedPartition) || file.bucket() != sample.bucket()
                    || file.totalBuckets() != sample.totalBuckets()
                    || remaining.putIfAbsent(file.uri(), file) != null) {
                throw new IOException("Paimon compact group does not have one exact original layout");
            }
        }
        return remaining;
    }

    static boolean ordinaryLayout(FileStoreTable table, int bucket, int totalBuckets) {
        if (table.bucketMode() == BucketMode.BUCKET_UNAWARE) {
            return bucket == 0 && totalBuckets == -1;
        }
        return table.bucketMode() == BucketMode.HASH_FIXED && totalBuckets > 0
                && totalBuckets == table.coreOptions().bucket() && bucket >= 0 && bucket < totalBuckets;
    }

    private static FileEffect inspect(FileStoreTable table, Snapshot parent,
            List<PaimonManifestClosure.DataFile> expected, CommitMessage message) throws IOException {
        if (!(message instanceof CommitMessageImpl compact) || !compact.newFilesIncrement().isEmpty()
                || (compact.checkFromSnapshot() != null && compact.checkFromSnapshot() != parent.id())) {
            throw new IOException("Unsupported original Paimon compact message");
        }
        var effects = compact.compactIncrement();
        if (effects.compactAfter().isEmpty() || effects.compactAfter().size() > MAX_FILES
                || !effects.changelogFiles().isEmpty() || !effects.newIndexFiles().isEmpty()
                || !effects.deletedIndexFiles().isEmpty()) {
            throw new IOException("Paimon compact message contains unsupported file effects");
        }
        var original = inspectInputs(table, parent, expected, compact.partition(), compact.bucket(),
                compact.totalBuckets(), effects.compactBefore());
        var produced = new ArrayList<PaimonManifestClosure.DataFile>();
        var outputObjects = new HashSet<String>();
        long outputRows = 0;
        long outputPathBytes = 0;
        for (var file : effects.compactAfter()) {
            var actual = descriptor(table, parent, compact.partition(), compact.bucket(), compact.totalBuckets(),
                    original.layout(), file);
            outputPathBytes = addObjects(actual, outputObjects, outputPathBytes);
            outputRows = Math.addExact(outputRows, actual.rows());
            produced.add(actual);
        }
        if (original.rows() != outputRows || !Collections.disjoint(original.objects(), outputObjects)) {
            throw new IOException("Paimon compact message does not conserve its exact original group");
        }
        return new FileEffect(original.files(), produced);
    }

    private static long addObjects(PaimonManifestClosure.DataFile file, Set<String> objects, long pathBytes)
            throws IOException {
        for (var member : file.alignedObjects()) {
            long bytes = member.uri().getBytes(StandardCharsets.UTF_8).length;
            if (bytes > PaimonManifestClosure.Budget.MAX_PATH_BYTES - pathBytes
                    || objects.size() >= PaimonManifestClosure.Budget.MAX_OBJECTS || !objects.add(member.uri())) {
                throw new IOException("Paimon compact message has unbounded or repeated aligned objects");
            }
            pathBytes += bytes;
        }
        return pathBytes;
    }

    private static PaimonManifestClosure.DataFile descriptor(FileStoreTable table, Snapshot parent,
            BinaryRow partition, int bucket, int totalBuckets, DataFilePathFactory path, DataFileMeta file)
            throws IOException {
        requirePlainFile(parent, file);
        var members = file.collectFiles(path);
        if (members.isEmpty() || !members.get(0).equals(path.toPath(file))) {
            throw new IOException("Paimon compact file lacks its aligned primary path");
        }
        var objects = new ArrayList<CatalogObjectMembership.Required>();
        for (int i = 0; i < members.size(); i++) {
            if (!PaimonManifestClosure.localPath(table, members.get(i))) {
                throw new IOException("Paimon compact file differs from its original table root");
            }
            objects.add(new CatalogObjectMembership.Required(members.get(i).toString(),
                    i == 0 ? file.fileSize() : -1));
        }
        var entry = ManifestEntry.create(FileKind.ADD, partition, bucket, totalBuckets, file);
        return new PaimonManifestClosure.DataFile(members.get(0).toString(), file.fileSize(), file.rowCount(),
                file.schemaId(), partition, bucket, totalBuckets,
                PaimonManifestClosure.physicalFingerprint(entry), objects);
    }

    private static void requirePlainFile(Snapshot parent, DataFileMeta file) throws IOException {
        if (!"parquet".equals(file.fileFormat()) || file.fileSize() <= 0 || file.rowCount() <= 0
                || !SimpleStats.EMPTY_STATS.equals(file.keyStats()) || file.schemaId() != parent.schemaId()
                || !localFileLayout(file) || !unchangedRowLayout(file)) {
            throw new IOException("Paimon compact file is outside the plain append cohort");
        }
    }

    private static boolean localFileLayout(DataFileMeta file) {
        return file.externalPath().isEmpty() && PaimonManifestClosure.localName(file.fileName())
                && file.extraFiles().size() < PaimonManifestClosure.Budget.MAX_OBJECTS
                && file.extraFiles().stream().allMatch(PaimonManifestClosure::localName);
    }

    private static boolean unchangedRowLayout(DataFileMeta file) {
        return file.firstRowId() == null && file.deleteRowCount().orElse(0L) == 0
                && (file.writeCols() == null || file.writeCols().isEmpty())
                && (file.writeColsSequences() == null || file.writeColsSequences().length == 0);
    }

}
