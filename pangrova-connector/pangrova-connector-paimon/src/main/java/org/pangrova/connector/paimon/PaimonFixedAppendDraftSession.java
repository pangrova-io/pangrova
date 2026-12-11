package org.pangrova.connector.paimon;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.operation.FileSystemWriteRestore;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.types.RowKind;
import org.pangrova.protocol.catalog.PaimonInitialSchema;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.io.IOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/** Actual bounded SDK fixed append drafting, with no provider submit or catalog commit authority. */
final class PaimonFixedAppendDraftSession {
    private final FileStoreTable table;
    private final PaimonAppendOutputSlots targets;
    private final PaimonIssuedDraft drafts;
    private final Map<Integer, Long> observed = new HashMap<>();
    private final Map<Integer, Long> parentSequences;
    private final long logicalRowLimit;
    private final MutationOrder mutationOrder;

    private PaimonFixedAppendDraftSession(FileStoreTable table, PaimonAppendOutputSlots targets,
            PaimonIssuedDraft drafts, Map<Integer, Long> parentSequences, long logicalRowLimit) {
        this.table = table;
        this.targets = targets;
        this.drafts = drafts;
        this.parentSequences = Map.copyOf(parentSequences);
        this.logicalRowLimit = logicalRowLimit;
        this.mutationOrder = targets.primaryKeyMerge() ? new MutationOrder(table) : null;
    }

    /** This writer is shared by the page sink and the original SDK draft qualification below. */
    BatchTableWrite writer() {
        var writerTable = table.copy(Map.of("write-only", "true"));
        var writer = writerTable.newWrite(targets.identity().generation());
        if (targets.primaryKeyWrite() && targets.identity().baseSnapshot() >= 0) {
            // The SDK's default restore searches filesystem snapshots. The accepted
            // catalog exposes precisely one immutable original snapshot, not a latest pointer.
            writer.withWriteRestore(new FileSystemWriteRestore(writerTable.coreOptions(),
                    writerTable.snapshotManager(), writerTable.store().newScan(),
                    writerTable.store().newIndexFileHandler(), targets.identity().baseSnapshot()));
        }
        return writer;
    }

    void write(BatchTableWrite writer, InternalRow row) throws Exception {
        var kind = row.getRowKind();
        var expected = targets.primaryKeyDelete() ? RowKind.DELETE : RowKind.INSERT;
        if (targets.primaryKeyMerge() ? !List.of(RowKind.INSERT, RowKind.UPDATE_AFTER, RowKind.DELETE).contains(kind)
                : kind != expected) {
            throw new IOException("Paimon fixed draft differs from its original operation rows");
        }
        if (mutationOrder != null) mutationOrder.require(row);
        int bucket = writer.getBucket(row);
        targets.requireSlot(bucket, 0);
        writer.write(row, bucket);
        observed.merge(bucket, 1L, Math::addExact);
    }

    /** Uses the official SDK's key comparator and retains one detached key across borrowed batches. */
    private static final class MutationOrder {
        private final org.apache.paimon.utils.KeyProjectedRow keys;
        private final org.apache.paimon.data.serializer.InternalRowSerializer serializer;
        private final java.util.Comparator<InternalRow> comparator;
        private int phase = -1;
        private org.apache.paimon.data.BinaryRow previous;

        MutationOrder(FileStoreTable table) {
            keys = new org.apache.paimon.utils.KeyProjectedRow(table.rowType().getFieldIndices(
                    table.schema().primaryKeys()));
            serializer = new org.apache.paimon.data.serializer.InternalRowSerializer(
                    table.schema().logicalPrimaryKeysType());
            if (!(table.store() instanceof org.apache.paimon.KeyValueFileStore keyStore)) {
                throw new IllegalArgumentException("Original Paimon MERGE requires its exact key store");
            }
            comparator = keyStore.newKeyComparator();
        }

        void require(InternalRow row) throws IOException {
            int current = row.getRowKind() == RowKind.DELETE ? 0 : 1;
            var projected = keys.replaceRow(row);
            for (int field = 0; field < projected.getFieldCount(); field++) {
                if (projected.isNullAt(field)) throw new IOException("Original MERGE key cannot be null");
            }
            var key = serializer.toBinaryRow(projected).copy();
            if (current < phase || (current == phase && comparator.compare(previous, key) >= 0)) {
                throw new IOException("Original MERGE action keys are duplicated"
                        + " or not in exact ascending phase order");
            }
            phase = current;
            previous = key;
        }
    }

    List<PaimonFixedAppendMessages.Prepared> reconcile(List<CommitMessage> messages) throws IOException {
        return PaimonFixedAppendMessages.reconcile(table, targets, messages, drafts.completedSlots(), observed,
                parentSequences, logicalRowLimit);
    }

    static List<PaimonFixedAppendMessages.Prepared> stage(PaimonAppendOutputSlots targets, PaimonInitialSchema seed,
            PaimonIssuedDraft drafts, PaimonOriginalAppendParent parent, Iterator<InternalRow> rows,
            Runnable checkpoint) throws Exception {
        checkpoint.run();
        var session = open(targets, seed, drafts, parent);
        List<CommitMessage> messages;
        try (var writer = session.writer()) {
            while (rows.hasNext()) {
                checkpoint.run();
                session.write(writer, rows.next());
            }
            checkpoint.run();
            messages = writer.prepareCommit();
        }
        checkpoint.run();
        return session.reconcile(messages);
    }

    static PaimonFixedAppendDraftSession open(PaimonAppendOutputSlots targets, PaimonInitialSchema seed,
            PaimonIssuedDraft drafts, PaimonOriginalAppendParent parent) throws IOException {
        var schema = TableSchema.fromJson(seed.json());
        var original = targets.identity();
        if (!targets.matchesSeed(seed) || !seed.fingerprint().equals(original.root().schemaFingerprint())
                || !targets.fingerprint().equals(drafts.targetFingerprint())) {
            throw new IllegalArgumentException("Paimon fixed draft session differs from original preallocated slots");
        }
        // Decode the SDK schema from the original seed, not from current table options.
        parent.requirePlan(new PaimonStagedObject.Plan(original.root(), original.parentRevision(),
                Math.max(0, original.baseSnapshot()), targets.fingerprint()));
        var table = FileStoreTableFactory.create(drafts, new Path(original.scope().tableRoot()), schema,
                PaimonCatalogAppendSession.environment(parent, null));
        if (table.bucketMode() != BucketMode.HASH_FIXED || table.coreOptions().bucket() != targets.bucketCount()) {
            throw new IllegalArgumentException("Paimon SDK table differs from the original fixed bucket layout");
        }
        var prior = targets.primaryKeyWrite()
                ? PaimonFixedPrimaryKeyWriteEffect.parentSequences(table, parent.load(), drafts, () -> {})
                : Map.<Integer, Long>of();
        return new PaimonFixedAppendDraftSession(table, targets, drafts, prior, drafts.logicalRowLimit());
    }
}
