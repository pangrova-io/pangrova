package org.pangrova.connector.paimon;

import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Complete SDK-authored fixed append result. Names are substituted only into
 * their own preallocated bucket slots. No object is submitted by this proof.
 */
final class PaimonFixedAppendMessages {
    private PaimonFixedAppendMessages() {}

    record Prepared(int bucket, byte[] sdkMessage, List<PaimonIssuedDraft.CompletedSlot> outputs,
            PaimonFixedWorkerWriteReceipt.PrimaryKeyEffect primaryKeyEffect) {
        Prepared {
            sdkMessage = sdkMessage.clone();
            outputs = List.copyOf(outputs);
        }

        @Override public byte[] sdkMessage() { return sdkMessage.clone(); }
    }

    static List<Prepared> reconcile(FileStoreTable table, PaimonAppendOutputSlots slots,
            List<CommitMessage> sdk, List<PaimonIssuedDraft.CompletedSlot> drafts, Map<Integer, Long> rows)
            throws IOException {
        return reconcile(table, slots, sdk, drafts, rows, Map.of(), 0);
    }

    static List<Prepared> reconcile(FileStoreTable table, PaimonAppendOutputSlots slots,
            List<CommitMessage> sdk, List<PaimonIssuedDraft.CompletedSlot> drafts, Map<Integer, Long> rows,
            Map<Integer, Long> parentSequences, long logicalRowLimit) throws IOException {
        var remaining = new HashMap<Path, PaimonIssuedDraft.CompletedSlot>();
        for (var draft : drafts) {
            if (!slots.requireSlot(draft.target().bucket(), draft.target().ordinal()).equals(draft.target())
                    || remaining.putIfAbsent(draft.sdkPath(), draft) != null) {
                throw new IOException("Paimon SDK draft inventory differs from the original fixed targets");
            }
        }
        var result = new ArrayList<Prepared>();
        var observed = new HashMap<Integer, Long>();
        for (var message : sdk) {
            var prepared = reconcileBucket(table, slots, message, remaining, observed, rows,
                    parentSequences, logicalRowLimit);
            if (prepared != null) result.add(prepared);
        }
        if (!remaining.isEmpty() || (slots.primaryKeyWrite()
                ? !observed.keySet().equals(rows.keySet()) : !observed.equals(rows))) {
            throw new IOException("Paimon SDK append did not conserve the original per-bucket row/draft inventory");
        }
        return List.copyOf(result);
    }

    private static Prepared reconcileBucket(FileStoreTable table, PaimonAppendOutputSlots slots,
            CommitMessage message, Map<Path, PaimonIssuedDraft.CompletedSlot> remaining, Map<Integer, Long> observed,
            Map<Integer, Long> rows, Map<Integer, Long> parentSequences, long logicalRowLimit) throws IOException {
        var original = ordinaryMessage(slots, message);
        var increment = original.newFilesIncrement();
        if (increment.newFiles().isEmpty()) return null;
        var path = table.store().pathFactory().createDataFilePathFactory(original.partition(), original.bucket());
        var renamed = new ArrayList<DataFileMeta>();
        var outputs = new ArrayList<PaimonIssuedDraft.CompletedSlot>();
        for (var file : increment.newFiles()) {
            var draft = remaining.remove(path.toPath(file));
            if (draft == null || draft.target().bucket() != original.bucket()
                    || !file.fileName().equals(draft.draft().sdkName()) || file.fileSize() != draft.draft().bytes()) {
                throw new IOException("Paimon fixed SDK message differs from the authored bucket draft");
            }
            PaimonIssuedMessage.requireFile(file, slots.identity().root().schemaId(), slots.mode());
            observed.merge(original.bucket(), file.rowCount(), Math::addExact);
            renamed.add(file.rename(new Path(draft.target().uri()).getName()));
            outputs.add(draft);
        }
        CommitMessageImpl relocated = withFiles(original, renamed);
        var restored = new ArrayList<DataFileMeta>();
        for (int i = 0; i < renamed.size(); i++) {
            restored.add(renamed.get(i).rename(increment.newFiles().get(i).fileName()));
        }
        if (!Arrays.equals(PaimonCommitMessageCodec.encode(original),
                PaimonCommitMessageCodec.encode(withFiles(relocated, restored)))) {
            throw new IOException("Paimon fixed SDK relocation changed original non-name metadata");
        }
        var effect = slots.primaryKeyWrite() ? PaimonFixedPrimaryKeyWriteEffect.inspect(table, original,
                Math.max(0, slots.identity().baseSnapshot()), parentSequences.getOrDefault(original.bucket(), -1L),
                rows.getOrDefault(original.bucket(), 0L), logicalRowLimit, slots.mode()) : null;
        return new Prepared(original.bucket(), PaimonCommitMessageCodec.encode(relocated), outputs, effect);
    }

    private static CommitMessageImpl ordinaryMessage(PaimonAppendOutputSlots slots, CommitMessage message)
            throws IOException {
        if (!(message instanceof CommitMessageImpl original) || original.partition().getFieldCount() != 0
                || original.bucket() < 0 || original.bucket() >= slots.bucketCount()
                || !Integer.valueOf(slots.bucketCount()).equals(original.totalBuckets())
                || !original.compactIncrement().isEmpty()
                || (original.checkFromSnapshot() != null
                        && original.checkFromSnapshot() != Math.max(0, slots.identity().baseSnapshot()))) {
            throw new IOException("Paimon SDK message differs from the original ordinary fixed append bucket");
        }
        var increment = original.newFilesIncrement();
        if (!increment.deletedFiles().isEmpty() || !increment.changelogFiles().isEmpty()
                || !increment.newIndexFiles().isEmpty() || !increment.deletedIndexFiles().isEmpty()) {
            throw new IOException("Paimon fixed SDK append includes non-append effects");
        }
        return original;
    }

    static CommitMessage decode(PaimonFixedWorkerWriteReceipt.Bucket bucket, int expectedBuckets,
            long schema, long parentSnapshot, String tableRoot) throws IOException {
        return decode(bucket, expectedBuckets, schema, parentSnapshot, tableRoot,
                org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs.Mode.APPEND);
    }

    static CommitMessage decode(PaimonFixedWorkerWriteReceipt.Bucket bucket, int expectedBuckets,
            long schema, long parentSnapshot, String tableRoot,
            org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs.Mode mode) throws IOException {
        byte[] wire = bucket.sdkMessage();
        var decoded = PaimonCommitMessageCodec.decode(wire);
        var message = requireFixedReceiptMessage(decoded, bucket, expectedBuckets, parentSnapshot);
        var increment = message.newFilesIncrement();
        var byUri = new HashMap<String, org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>();
        for (var output : bucket.outputs()) byUri.put(output.object().uri(), output.object());
        for (var file : increment.newFiles()) {
            PaimonIssuedMessage.requireFile(file, schema, mode);
            var uri = tableRoot + "/bucket-" + message.bucket() + "/" + file.fileName();
            var exact = byUri.remove(uri);
            if (exact == null || exact.revision().sizeBytes() != file.fileSize()) {
                throw new IOException("Paimon fixed receipt differs from authored SDK output");
            }
        }
        if (!byUri.isEmpty() || !Arrays.equals(wire, PaimonCommitMessageCodec.encode(message))) {
            throw new IOException("Paimon fixed receipt is not its complete canonical SDK message");
        }
        return message;
    }

    private static CommitMessageImpl requireFixedReceiptMessage(CommitMessage decoded,
            PaimonFixedWorkerWriteReceipt.Bucket bucket, int expectedBuckets, long parentSnapshot)
            throws IOException {
        if (!(decoded instanceof CommitMessageImpl message) || message.bucket() != bucket.bucket()
                || message.partition().getFieldCount() != 0
                || !Integer.valueOf(expectedBuckets).equals(message.totalBuckets())
                || !message.compactIncrement().isEmpty()
                || (message.checkFromSnapshot() != null && message.checkFromSnapshot() != parentSnapshot)) {
            throw new IOException("Paimon fixed receipt message differs from original SDK bucket");
        }
        var increment = message.newFilesIncrement();
        if (!increment.deletedFiles().isEmpty() || !increment.changelogFiles().isEmpty()
                || !increment.newIndexFiles().isEmpty() || !increment.deletedIndexFiles().isEmpty()
                || increment.newFiles().size() != bucket.outputs().size()) {
            throw new IOException("Paimon fixed receipt message differs from original append effects");
        }
        return message;
    }

    private static CommitMessageImpl withFiles(CommitMessageImpl original, List<DataFileMeta> files) {
        return new CommitMessageImpl(original.partition(), original.bucket(), original.totalBuckets(),
                new DataIncrement(files, List.of(), List.of()), original.compactIncrement(),
                original.checkFromSnapshot());
    }
}
