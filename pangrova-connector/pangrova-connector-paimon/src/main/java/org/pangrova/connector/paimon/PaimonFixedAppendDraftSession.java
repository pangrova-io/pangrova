package org.pangrova.connector.paimon;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTableFactory;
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
    private PaimonFixedAppendDraftSession() {}

    static List<PaimonFixedAppendMessages.Prepared> stage(PaimonAppendOutputSlots targets, PaimonInitialSchema seed,
            PaimonIssuedDraft drafts, PaimonOriginalAppendParent parent, Iterator<InternalRow> rows,
            Runnable checkpoint) throws Exception {
        checkpoint.run();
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
        var observed = new HashMap<Integer, Long>();
        List<CommitMessage> messages;
        // Append tasks may write new files only; all compaction belongs to its independent stage.
        var append = table.copy(Map.of("write-only", "true"));
        try (var writer = append.newWrite(original.generation())) {
            while (rows.hasNext()) {
                checkpoint.run();
                var row = rows.next();
                if (row.getRowKind() != RowKind.INSERT) {
                    throw new IOException("Paimon fixed append requires ordinary INSERT rows");
                }
                int bucket = writer.getBucket(row);
                targets.requireSlot(bucket, 0);
                writer.write(row, bucket);
                observed.merge(bucket, 1L, Math::addExact);
            }
            checkpoint.run();
            messages = writer.prepareCommit();
        }
        // SDK writer closes before any completed draft may be submitted by a future durable host.
        checkpoint.run();
        return PaimonFixedAppendMessages.reconcile(table, targets, messages, drafts.completedSlots(), observed);
    }
}
